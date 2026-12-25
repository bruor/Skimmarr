package main

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

func getIPOnly(addr string) string {
	ip := addr
	if idx := strings.LastIndex(addr, ":"); idx != -1 {
		if bracketIdx := strings.LastIndex(addr, "]"); bracketIdx != -1 {
			if idx > bracketIdx {
				ip = addr[:idx]
			}
		} else if !strings.Contains(addr, "]") && strings.Count(addr, ":") == 1 {
			ip = addr[:idx]
		}
	}
	return strings.Trim(ip, "[]")
}

func isGenericUA(ua string) bool {
	uaLower := strings.ToLower(ua)
	generics := []string{"ffmpeg", "lavf", "vlc", "mpv", "curl", "wget", "libcurl", "stagefright", "unknown", "internal"}
	for _, g := range generics {
		if strings.Contains(uaLower, g) {
			return true
		}
	}
	return false
}

func userAgentsMatch(ua1, ua2 string) bool {
	if ua1 == ua2 {
		return true
	}
	return isGenericUA(ua1) && isGenericUA(ua2)
}

func parseRangeStart(rangeHeader string) int64 {
	if rangeHeader == "" {
		return 0
	}
	prefix := "bytes="
	if !strings.HasPrefix(rangeHeader, prefix) {
		return 0
	}
	s := rangeHeader[len(prefix):]
	if idx := strings.Index(s, "-"); idx != -1 {
		s = s[:idx]
	}
	s = strings.TrimSpace(s)
	var val int64
	_, err := fmt.Sscanf(s, "%d", &val)
	if err != nil {
		return 0
	}
	return val
}

func (r *CacheRegistry) SetKeyTailMetaOffset(key string, offset int64) {
	if r == nil || key == "" || offset <= 0 {
		return
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	for _, conn := range r.Connections {
		if conn != nil && conn.Key == key && conn.TailMetaOffset <= 0 {
			conn.TailMetaOffset = offset
		}
	}
	for _, sess := range r.Sessions {
		if sess != nil && sess.Key == key && sess.TailMetaOffset <= 0 {
			sess.TailMetaOffset = offset
		}
	}
}

func (r *CacheRegistry) recomputeSessionActiveConnsLocked(session *ClientSession) (int, int64) {
	if session == nil {
		return 0, -1
	}
	var oldestNonProbeOffset int64 = -1
	var oldestNonProbeTime time.Time
	var oldestNonProbeConn *ClientConnection
	nonProbeCount := 0
	for id, info := range session.Conns {
		cc, ok := r.Connections[id]
		if !ok {
			continue
		}
		ccOffset := atomic.LoadInt64(&cc.Offset)
		if cc.PendingProbe || isTailProbeConnFor(r.runtimeConfig(), cc, session, ccOffset) {
			continue
		}
		nonProbeCount++
		if oldestNonProbeTime.IsZero() || info.Opened.Before(oldestNonProbeTime) {
			oldestNonProbeTime = info.Opened
			oldestNonProbeOffset = ccOffset
			oldestNonProbeConn = cc
		}
	}
	session.ActiveConns = nonProbeCount
	if oldestNonProbeConn != nil && oldestNonProbeConn.UserAgent != "" {
		session.UserAgent = oldestNonProbeConn.UserAgent
	}
	return nonProbeCount, oldestNonProbeOffset
}

type sessionTelemetryRef struct {
	ua       string
	username string
}

type sessionReconnectTelemetry struct {
	ua       string
	username string
	gap      time.Duration
}

type lateReconnectTelemetry struct {
	key        string
	remoteAddr string
	ua         string
	username   string
	openedAt   time.Time
}

type playbackEndEvent struct {
	key           string
	url           string
	tier          string
	size          int64
	servedBytes   int64
	completionPct float64
	isHit         bool
	hasReuseGap   bool
	reuseGapSecs  int64
}

type expiredSessionRecord struct {
	graceExpired bool
	key          string
	remoteAddr   string
	userAgent    string
	username     string
	idleSince    time.Time
	playbackEnd  *playbackEndEvent
}

func computeSessionCompletionPct(session *ClientSession, completed bool) float64 {
	if session == nil {
		return 0
	}
	if completed {
		return 100
	}
	if session.TotalSize <= 0 || session.MaxOffset <= 0 {
		return 0
	}
	pct := (float64(session.MaxOffset) / float64(session.TotalSize)) * 100
	if pct > 100 {
		pct = 100
	}
	if pct < 0 {
		pct = 0
	}
	return pct
}

func recordPlaybackEndEvent(pe *playbackEndEvent) {
	recordPlaybackEndEventFor(nil, pe)
}

func recordPlaybackEndEventFor(app *App, pe *playbackEndEvent) {
	if pe == nil || pe.key == "" {
		return
	}
	var metaHint VODMetadata
	if vm := app.runtimeVODMetadata(); vm != nil {
		if m, ok := vm.LookupByKeyOrURL(pe.key, pe.url); ok {
			metaHint = m
		}
	}
	if idx := app.runtimeCacheIndex(); idx != nil {
		idx.RecordPlaybackCompletion(pe.key, pe.completionPct)
	}
	if ca := app.runtimeCacheAnalytics(); ca != nil {
		reuseSecs := int64(0)
		if pe.hasReuseGap && pe.reuseGapSecs > 0 {
			reuseSecs = pe.reuseGapSecs
		}
		ca.RecordPlaybackEndWithReuse(pe.key, pe.tier, pe.size, pe.servedBytes, pe.completionPct, metaHint, pe.isHit, reuseSecs)
	}
}

func effectiveSessionIdleTTLFor(cfg *Config) time.Duration {
	sessionIdleTTL := 120 * time.Second
	if cfg != nil {
		if g := cfg.GetLiveSessionGrace(); g > 0 {
			sessionIdleTTL = g
		}
	}
	return sessionIdleTTL
}

func (r *CacheRegistry) sweepExpiredSessionsLocked(now time.Time) []expiredSessionRecord {
	if r == nil || r.Sessions == nil {
		return nil
	}
	sessionIdleTTL := effectiveSessionIdleTTLFor(r.runtimeConfig())
	var expired []expiredSessionRecord
	for id, session := range r.Sessions {
		if len(session.Conns) != 0 {
			continue
		}
		completed := isSessionCompleted(session.Offset, session.TotalSize, session.TailMetaOffset)
		idleExpired := !session.LastActive.IsZero() && now.Sub(session.LastActive) > sessionIdleTTL
		if session.PendingProbe || completed || idleExpired {
			if !session.PendingProbe {
				isGraceExpired := !completed && idleExpired && !session.IdleSince.IsZero()
				rec := expiredSessionRecord{
					graceExpired: isGraceExpired,
					key:          session.Key,
					remoteAddr:   session.RemoteAddr,
					userAgent:    session.UserAgent,
					username:     session.Username,
					idleSince:    session.IdleSince,
					playbackEnd: &playbackEndEvent{
						key:           session.Key,
						url:           session.URL,
						tier:          session.CacheSource,
						size:          session.TotalSize,
						servedBytes:   session.BytesServed,
						completionPct: computeSessionCompletionPct(session, completed),
						isHit:         session.InCache,
						hasReuseGap:   session.HasReuseGap,
						reuseGapSecs:  session.ReuseGapSecs,
					},
				}
				expired = append(expired, rec)
			}
			delete(r.Sessions, id)
		}
	}
	return expired
}

func recordExpiredSessionTelemetryFor(app *App, records []expiredSessionRecord) {
	if len(records) == 0 {
		return
	}
	gt := app.runtimeGraceTelemetry()
	for _, rec := range records {
		if rec.graceExpired && gt != nil {
			gt.RecordSessionExpired(rec.key, rec.remoteAddr, rec.userAgent, rec.username, rec.idleSince)
		}
		if rec.playbackEnd != nil {
			recordPlaybackEndEventFor(app, rec.playbackEnd)
		}
	}
}

// SweepExpiredSessions prunes idle sessions past LIVE_SESSION_GRACE and records expiry telemetry.
func (r *CacheRegistry) SweepExpiredSessions() {
	if r == nil {
		return
	}
	r.Lock.Lock()
	expired := r.sweepExpiredSessionsLocked(time.Now())
	r.Lock.Unlock()
	recordExpiredSessionTelemetryFor(r.runtimeApp(), expired)
}

func (r *CacheRegistry) purgeIdleSessionsForKeyLocked(key string) []*playbackEndEvent {
	if r == nil || r.Sessions == nil || key == "" {
		return nil
	}
	var ended []*playbackEndEvent
	for id, session := range r.Sessions {
		if session == nil || session.Key != key || len(session.Conns) != 0 {
			continue
		}
		if !session.PendingProbe {
			completed := isSessionCompleted(session.Offset, session.TotalSize, session.TailMetaOffset)
			ended = append(ended, &playbackEndEvent{
				key:           session.Key,
				url:           session.URL,
				tier:          session.CacheSource,
				size:          session.TotalSize,
				servedBytes:   session.BytesServed,
				completionPct: computeSessionCompletionPct(session, completed),
				isHit:         session.InCache,
				hasReuseGap:   session.HasReuseGap,
				reuseGapSecs:  session.ReuseGapSecs,
			})
		}
		delete(r.Sessions, id)
	}
	return ended
}

// PurgeIdleSessionsForKey removes idle grace-held sessions for key without recording a grace timeout.
func (r *CacheRegistry) PurgeIdleSessionsForKey(key string) int {
	if r == nil || key == "" {
		return 0
	}
	r.Lock.Lock()
	ended := r.purgeIdleSessionsForKeyLocked(key)
	r.Lock.Unlock()
	app := r.runtimeApp()
	for _, pe := range ended {
		recordPlaybackEndEventFor(app, pe)
	}
	return len(ended)
}

type graduatedPlaybackEvent struct {
	sessionID  string
	key        string
	url        string
	size       int64
	tier       string
	viewerHash string
	isHit      bool
}

func (r *CacheRegistry) recordGraduatedPlayback(ev *graduatedPlaybackEvent) {
	if ev == nil || ev.key == "" {
		return
	}
	app := r.runtimeApp()
	var metaHint VODMetadata
	if vm := app.runtimeVODMetadata(); vm != nil {
		if m, ok := vm.LookupByKeyOrURL(ev.key, ev.url); ok {
			metaHint = m
		}
	}

	var fs *FileCacheState
	if r != nil {
		r.Lock.RLock()
		fs = r.Files[ev.key]
		r.Lock.RUnlock()
	}
	if fs != nil && fs.GetTargetTier() == TierTmp {
		return
	}

	if !ev.isHit {
		if fs == nil || fs.remissChecked.CompareAndSwap(false, true) {
			if ca := app.runtimeCacheAnalytics(); ca != nil {
				if ca.CheckAndRecordRemiss(ev.key, metaHint.Title, metaHint.MediaType, ev.size) {
					if idx := app.runtimeCacheIndex(); idx != nil {
						idx.RecordGhostReentry(ev.key)
					}
				}
			}
		}
	}

	if idx := app.runtimeCacheIndex(); idx != nil {
		res := idx.RecordPlaybackSessionDetailed(ev.key, ev.url, ev.size, ev.tier, ev.viewerHash, metaHint, ev.isHit)
		if res.Recorded {
			if ev.isHit && res.ReuseGapSecs >= 0 {
				if ca := app.runtimeCacheAnalytics(); ca != nil {
					ca.RecordHitReuse(res.ResolvedTier, res.OriginSource, res.MediaType, res.Size, res.ReuseGapSecs)
				}
				if r != nil && ev.sessionID != "" {
					r.Lock.Lock()
					if sess, ok := r.Sessions[ev.sessionID]; ok && sess != nil {
						sess.HasReuseGap = true
						sess.ReuseGapSecs = res.ReuseGapSecs
					}
					r.Lock.Unlock()
				}
			}
			return
		}
	}

	if fs != nil {
		fs.Lock.Lock()
		fs.PendingPlaybackCount++
		if ev.viewerHash != "" {
			seen := false
			for _, vh := range fs.PendingViewers {
				if vh == ev.viewerHash {
					seen = true
					break
				}
			}
			if !seen && len(fs.PendingViewers) < maxDistinctViewersPerItem {
				fs.PendingViewers = append(fs.PendingViewers, ev.viewerHash)
			}
		}
		if HasAnyMetadata(metaHint) {
			fs.MetaHint = MergeVODMetadata(fs.MetaHint, metaHint)
		}
		fs.Lock.Unlock()
	}
}

func (r *CacheRegistry) RegisterConnection(connID string, conn *ClientConnection) {
	now := time.Now()
	var expired []expiredSessionRecord
	var reconnectEvent *sessionReconnectTelemetry
	var lateCheck *lateReconnectTelemetry
	var gradEvent *graduatedPlaybackEvent

	r.Lock.Lock()
	if r.Connections == nil {
		r.Connections = make(map[string]*ClientConnection)
	}
	r.Connections[connID] = conn

	expired = r.sweepExpiredSessionsLocked(now)

	// Find a matching session
	var matchedSession *ClientSession
	if r.Sessions != nil {
		var bestSession *ClientSession
		var bestDiff int64 = -1

		for _, session := range r.Sessions {
			if session.Key != conn.Key {
				continue
			}
			if getIPOnly(session.RemoteAddr) != getIPOnly(conn.RemoteAddr) {
				continue
			}
			if !userAgentsMatch(session.UserAgent, conn.UserAgent) {
				continue
			}
			if session.Username != "" && conn.Username != "" && !strings.EqualFold(session.Username, conn.Username) {
				continue
			}

			// If the session is idle (0 active conns), it is a match candidate for player resume/seek
			if session.ActiveConns == 0 {
				bestSession = session
				break
			}

			// Check if connection is an initial startup probe (within 5s of session start, or tail probe before main stream)
			tailMeta := effectiveConnTailMeta(conn, session)
			isNearEOF := isInTailZone(conn.Offset, conn.TotalSize, tailMeta)
			isStartupProbe := (now.Unix()-session.StartTime <= 5) || (isNearEOF && !isInTailZone(session.MaxOffset, conn.TotalSize, tailMeta))

			diff := conn.Offset - session.Offset
			if diff < 0 {
				diff = -diff
			}

			// Match to this session if it is an initial startup probe OR playback offset is close (within 15MB)
			if isStartupProbe || diff <= 15*1024*1024 {
				if bestDiff == -1 || diff < bestDiff {
					bestDiff = diff
					bestSession = session
				}
			}
		}
		matchedSession = bestSession
	}

	if matchedSession != nil {
		if matchedSession.Conns == nil {
			matchedSession.Conns = make(map[string]*SessionConnInfo)
		}
		isProbe := isTailProbeConnFor(r.runtimeConfig(), conn, matchedSession, conn.Offset)
		isImmediateGraduated := !conn.PendingProbe && !isProbe
		wasIdle := !matchedSession.IdleSince.IsZero()
		var idleGap time.Duration
		if wasIdle {
			idleGap = now.Sub(matchedSession.IdleSince)
			if idleGap < 0 {
				idleGap = 0
			}
		}
		matchedSession.Conns[connID] = &SessionConnInfo{
			Opened:            now,
			PendingIdleGap:    idleGap,
			HasPendingIdleGap: wasIdle && !isImmediateGraduated && !isProbe,
		}
		if conn.TailMetaOffset > 0 && matchedSession.TailMetaOffset <= 0 {
			matchedSession.TailMetaOffset = conn.TailMetaOffset
		}

		if isImmediateGraduated {
			matchedSession.PendingProbe = false
			matchedSession.LastActive = now
			if conn.Username != "" {
				matchedSession.Username = conn.Username
			}
			if conn.ReadSource != "" {
				matchedSession.ReadSource = conn.ReadSource
			}
			matchedSession.Offset = conn.Offset
			if conn.Offset > matchedSession.MaxOffset {
				matchedSession.MaxOffset = conn.Offset
			}
			// Keep InCache = false if ANY connection in this session required CDN download
			if !conn.InCache {
				matchedSession.InCache = false
			}
			if conn.CacheSource != "" {
				matchedSession.CacheSource = conn.CacheSource
			}
			matchedSession.StarvingOffset = conn.StarvingOffset
			matchedSession.StarvingSince = conn.StarvingSince
			if wasIdle {
				matchedSession.IdleSince = time.Time{}
				reconnectEvent = &sessionReconnectTelemetry{
					ua:       matchedSession.UserAgent,
					username: matchedSession.Username,
					gap:      idleGap,
				}
			}
			if !matchedSession.PlaybackRecorded {
				matchedSession.PlaybackRecorded = true
				gradEvent = &graduatedPlaybackEvent{
					sessionID:  matchedSession.ID,
					key:        matchedSession.Key,
					url:        matchedSession.URL,
					size:       matchedSession.TotalSize,
					tier:       matchedSession.CacheSource,
					viewerHash: ComputeViewerHash(matchedSession.Username, matchedSession.RemoteAddr),
					isHit:      matchedSession.InCache,
				}
			}
		}
		r.recomputeSessionActiveConnsLocked(matchedSession)
	} else {
		if r.Sessions == nil {
			r.Sessions = make(map[string]*ClientSession)
		}
		isProbe := isTailProbeConnFor(r.runtimeConfig(), conn, nil, conn.Offset)
		isPending := conn.PendingProbe || isProbe

		var initialMaxOffset int64
		if !isProbe {
			initialMaxOffset = conn.Offset
		}
		activeConns := 0
		if !isPending {
			activeConns = 1
			lateCheck = &lateReconnectTelemetry{
				key:        conn.Key,
				remoteAddr: conn.RemoteAddr,
				ua:         conn.UserAgent,
				username:   conn.Username,
				openedAt:   now,
			}
		}

		newSession := &ClientSession{
			ID:               connID,
			Key:              conn.Key,
			URL:              conn.URL,
			RemoteAddr:       conn.RemoteAddr,
			UserAgent:        conn.UserAgent,
			Username:         conn.Username,
			Offset:           conn.Offset,
			MaxOffset:        initialMaxOffset,
			TotalSize:        conn.TotalSize,
			StartTime:        now.Unix(),
			LastActive:       now,
			InCache:          conn.InCache,
			CacheSource:      conn.CacheSource,
			ReadSource:       conn.ReadSource,
			StarvingOffset:   conn.StarvingOffset,
			StarvingSince:    conn.StarvingSince,
			ActiveConns:      activeConns,
			PendingProbe:     isPending,
			TailMetaOffset:   conn.TailMetaOffset,
			PlaybackRecorded: !isPending,
			Conns: map[string]*SessionConnInfo{
				connID: {
					Opened:             now,
					CheckLateReconnect: isPending && !isProbe,
				},
			},
		}
		r.Sessions[connID] = newSession
		if !isPending {
			gradEvent = &graduatedPlaybackEvent{
				sessionID:  newSession.ID,
				key:        newSession.Key,
				url:        newSession.URL,
				size:       newSession.TotalSize,
				tier:       newSession.CacheSource,
				viewerHash: ComputeViewerHash(newSession.Username, newSession.RemoteAddr),
				isHit:      newSession.InCache,
			}
		}
	}
	r.Lock.Unlock()

	app := r.runtimeApp()
	recordExpiredSessionTelemetryFor(app, expired)
	if gt := app.runtimeGraceTelemetry(); gt != nil {
		if reconnectEvent != nil {
			gt.RecordSessionReconnect(reconnectEvent.ua, reconnectEvent.username, reconnectEvent.gap)
		}
		if lateCheck != nil {
			gt.CheckAndRecordLateReconnect(lateCheck.key, lateCheck.remoteAddr, lateCheck.ua, lateCheck.username, lateCheck.openedAt)
		}
	}
	if gradEvent != nil {
		r.recordGraduatedPlayback(gradEvent)
	}
}

// MarkConnectionGraduated promotes a connection and its parent session out of
// pending-probe status once cumulative client reads cross probe thresholds.
func (r *CacheRegistry) MarkConnectionGraduated(connID string) {
	if r == nil || connID == "" {
		return
	}
	changed := false
	var reconnectEvent *sessionReconnectTelemetry
	var lateCheck *lateReconnectTelemetry
	var gradEvent *graduatedPlaybackEvent

	r.Lock.Lock()
	var cc *ClientConnection
	if r.Connections != nil {
		if c, ok := r.Connections[connID]; ok {
			cc = c
			if c.PendingProbe {
				c.PendingProbe = false
				changed = true
			}
		}
	}
	if r.Sessions != nil {
		now := time.Now()
		for _, session := range r.Sessions {
			if info, exists := session.Conns[connID]; exists {
				if session.PendingProbe {
					session.PendingProbe = false
					changed = true
				}
				session.LastActive = now
				if cc != nil {
					if cc.TailMetaOffset > 0 && session.TailMetaOffset <= 0 {
						session.TailMetaOffset = cc.TailMetaOffset
					}
					if cc.Username != "" {
						session.Username = cc.Username
					}
					if cc.ReadSource != "" {
						session.ReadSource = cc.ReadSource
					}
					if cc.CacheSource != "" {
						session.CacheSource = cc.CacheSource
					}
					if !cc.InCache {
						session.InCache = false
					}
					session.StarvingOffset = cc.StarvingOffset
					session.StarvingSince = cc.StarvingSince
					ccOffset := atomic.LoadInt64(&cc.Offset)
					if !isTailProbeConnFor(r.runtimeConfig(), cc, session, ccOffset) {
						session.Offset = ccOffset
						if ccOffset > session.MaxOffset {
							session.MaxOffset = ccOffset
						}
					}
				}
				if info != nil && info.HasPendingIdleGap && !session.IdleSince.IsZero() {
					session.IdleSince = time.Time{}
					info.HasPendingIdleGap = false
					info.CheckLateReconnect = false
					reconnectEvent = &sessionReconnectTelemetry{
						ua:       session.UserAgent,
						username: session.Username,
						gap:      info.PendingIdleGap,
					}
				} else if info != nil && info.CheckLateReconnect {
					info.CheckLateReconnect = false
					lateCheck = &lateReconnectTelemetry{
						key:        session.Key,
						remoteAddr: session.RemoteAddr,
						ua:         session.UserAgent,
						username:   session.Username,
						openedAt:   info.Opened,
					}
				}
				r.recomputeSessionActiveConnsLocked(session)
				if !session.PendingProbe && !session.PlaybackRecorded {
					session.PlaybackRecorded = true
					gradEvent = &graduatedPlaybackEvent{
						sessionID:  session.ID,
						key:        session.Key,
						url:        session.URL,
						size:       session.TotalSize,
						tier:       session.CacheSource,
						viewerHash: ComputeViewerHash(session.Username, session.RemoteAddr),
						isHit:      session.InCache,
					}
				}
				break
			}
		}
	}
	r.Lock.Unlock()

	app := r.runtimeApp()
	if gt := app.runtimeGraceTelemetry(); gt != nil {
		if reconnectEvent != nil {
			gt.RecordSessionReconnect(reconnectEvent.ua, reconnectEvent.username, reconnectEvent.gap)
		}
		if lateCheck != nil {
			gt.CheckAndRecordLateReconnect(lateCheck.key, lateCheck.remoteAddr, lateCheck.ua, lateCheck.username, lateCheck.openedAt)
		}
	}
	if gradEvent != nil {
		r.recordGraduatedPlayback(gradEvent)
	}
	if changed {
		app.notifyStateUpdate()
	}
}

func (r *CacheRegistry) UnregisterConnection(connID string) {
	r.UnregisterConnectionWithProbe(connID, false)
}

func (r *CacheRegistry) UnregisterConnectionWithProbe(connID string, isProbe bool) {
	r.UnregisterConnectionWithOptions(connID, isProbe, false)
}

func (r *CacheRegistry) UnregisterConnectionWithOptions(connID string, isProbe bool, dropIdleSession bool) {
	purgedCompleted := false
	var holdEvent *sessionTelemetryRef
	var completedEvent *sessionTelemetryRef
	var playbackEnd *playbackEndEvent
	now := time.Now()

	r.Lock.Lock()
	var cc *ClientConnection
	var finalOffset int64 = -1
	var connTotalSize int64
	if r.Connections != nil {
		if c, ok := r.Connections[connID]; ok {
			cc = c
			finalOffset = atomic.LoadInt64(&c.Offset)
			connTotalSize = c.TotalSize
		}
		delete(r.Connections, connID)
	}
	if r.Sessions != nil {
		for sessID, session := range r.Sessions {
			if _, exists := session.Conns[connID]; exists {
				if cc != nil {
					session.BytesServed += atomic.LoadInt64(&cc.BytesServed)
				}
				delete(session.Conns, connID)
				r.recomputeSessionActiveConnsLocked(session)
				tailMeta := effectiveConnTailMeta(cc, session)
				effectiveProbe := isProbe || (cc != nil && isTailProbeConnFor(r.runtimeConfig(), cc, session, finalOffset))
				if effectiveProbe {
					completed := isSessionCompleted(session.Offset, session.TotalSize, tailMeta)
					if len(session.Conns) == 0 && (session.PendingProbe || dropIdleSession || completed) {
						if !session.PendingProbe {
							purgedCompleted = true
							if completed && session.IdleSince.IsZero() {
								completedEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
							}
							playbackEnd = &playbackEndEvent{
								key:           session.Key,
								url:           session.URL,
								tier:          session.CacheSource,
								size:          session.TotalSize,
								servedBytes:   session.BytesServed,
								completionPct: computeSessionCompletionPct(session, completed),
								isHit:         session.InCache,
								hasReuseGap:   session.HasReuseGap,
								reuseGapSecs:  session.ReuseGapSecs,
							}
						}
						delete(r.Sessions, sessID)
					}
					break
				}
				if finalOffset >= 0 {
					isNearEOF := isInTailZone(finalOffset, connTotalSize, tailMeta)
					sessionIsNearEOF := isInTailZone(session.Offset, session.TotalSize, tailMeta)
					if len(session.Conns) == 0 || !isNearEOF || sessionIsNearEOF {
						session.Offset = finalOffset
						if (!isNearEOF || sessionIsNearEOF) && finalOffset > session.MaxOffset {
							session.MaxOffset = finalOffset
						}
					}
				}
				completed := isSessionCompleted(session.Offset, session.TotalSize, tailMeta)
				if len(session.Conns) == 0 && (completed || dropIdleSession) {
					if !session.PendingProbe {
						if completed && session.IdleSince.IsZero() {
							completedEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
						}
						playbackEnd = &playbackEndEvent{
							key:           session.Key,
							url:           session.URL,
							tier:          session.CacheSource,
							size:          session.TotalSize,
							servedBytes:   session.BytesServed,
							completionPct: computeSessionCompletionPct(session, completed),
							isHit:         session.InCache,
							hasReuseGap:   session.HasReuseGap,
							reuseGapSecs:  session.ReuseGapSecs,
						}
					}
					delete(r.Sessions, sessID)
					purgedCompleted = true
				} else {
					session.LastActive = now
					if session.ActiveConns == 0 && !session.PendingProbe && session.MaxOffset > 0 && session.IdleSince.IsZero() {
						session.IdleSince = now
						holdEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
					}
				}
				break
			}
		}
	}
	r.Lock.Unlock()

	app := r.runtimeApp()
	if gt := app.runtimeGraceTelemetry(); gt != nil {
		if completedEvent != nil {
			gt.RecordSessionCompletedImmediately(completedEvent.ua, completedEvent.username)
		}
		if holdEvent != nil {
			gt.RecordSessionHoldStarted(holdEvent.ua, holdEvent.username)
		}
	}
	if playbackEnd != nil {
		recordPlaybackEndEventFor(app, playbackEnd)
	}
	if purgedCompleted {
		app.notifyStateUpdate()
	}
}

func (r *CacheRegistry) UpdateConnectionOffset(connID string, offset int64) {
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			atomic.StoreInt64(&conn.Offset, offset)
		}
	}
	r.Lock.RUnlock()
}

func (r *CacheRegistry) AddConnectionBytesServed(connID string, delta int64) {
	if r == nil || connID == "" || delta <= 0 {
		return
	}
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok && conn != nil {
			atomic.AddInt64(&conn.BytesServed, delta)
		}
	}
	r.Lock.RUnlock()
}

func (r *CacheRegistry) SetConnectionInCache(connID string, inCache bool) {
	var fs *FileCacheState
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok && conn.InCache == inCache {
			r.Lock.RUnlock()
			return
		} else if ok && inCache && conn.CacheSource == "" {
			fs = r.Files[conn.Key]
		}
	}
	r.Lock.RUnlock()

	resolvedSource := ""
	if inCache {
		if fs != nil {
			resolvedSource = string(fs.GetTargetTier())
		} else if st := r.runtimeApp().runtimeStorage(); st != nil && st.Type() != "" && st.Type() != "hybrid" {
			resolvedSource = st.Type()
		} else {
			resolvedSource = string(TierDisk)
		}
	}

	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.InCache = inCache
			if inCache && conn.CacheSource == "" {
				conn.CacheSource = resolvedSource
			}
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConnFor(r.runtimeConfig(), conn, session, atomic.LoadInt64(&conn.Offset)) {
							if !inCache {
								session.InCache = false
							}
							if conn.CacheSource != "" {
								session.CacheSource = conn.CacheSource
							}
							session.LastActive = time.Now()
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) UpdateConnectionStarvation(connID string, starvingOffset int64) {
	now := time.Now()
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.StarvingOffset = starvingOffset
			if starvingOffset >= 0 {
				if conn.StarvingSince.IsZero() {
					conn.StarvingSince = now
				}
			} else {
				conn.StarvingSince = time.Time{}
			}
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConnFor(r.runtimeConfig(), conn, session, atomic.LoadInt64(&conn.Offset)) {
							session.StarvingOffset = starvingOffset
							session.StarvingSince = conn.StarvingSince
							session.LastActive = now
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) UpdateConnectionReadSource(connID, source string) {
	if r == nil || connID == "" || source == "" {
		return
	}
	r.Lock.RLock()
	if r.Connections == nil {
		r.Lock.RUnlock()
		return
	}
	conn, ok := r.Connections[connID]
	if !ok || conn.ReadSource == source {
		r.Lock.RUnlock()
		return
	}
	r.Lock.RUnlock()

	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.ReadSource = source
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConnFor(r.runtimeConfig(), conn, session, atomic.LoadInt64(&conn.Offset)) {
							session.ReadSource = source
							session.LastActive = time.Now()
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) GetActiveSessions() []ClientSession {
	r.Lock.Lock()

	now := time.Now()
	sessionIdleTTL := effectiveSessionIdleTTLFor(r.runtimeConfig())
	var expired []expiredSessionRecord

	if r.Sessions != nil {
		for _, session := range r.Sessions {
			if len(session.Conns) > 1 {
				var oldestID string
				var oldestTime time.Time
				for id, info := range session.Conns {
					if oldestTime.IsZero() || info.Opened.Before(oldestTime) {
						oldestTime = info.Opened
						oldestID = id
					}
				}

				for id, info := range session.Conns {
					if id == oldestID {
						continue
					}
					if now.Sub(info.Opened) > 2*time.Second {
						if cc, ok := r.Connections[id]; ok {
							ccOffset := atomic.LoadInt64(&cc.Offset)
							isProbe := isTailProbeConnFor(r.runtimeConfig(), cc, nil, ccOffset)
							isPending := cc.PendingProbe || isProbe
							var initialMaxOffset int64
							if !isProbe {
								initialMaxOffset = ccOffset
							}
							activeConns := 0
							if !isPending {
								activeConns = 1
							}
							if info != nil {
								info.HasPendingIdleGap = false
							}

							newSession := &ClientSession{
								ID:             cc.ID,
								Key:            cc.Key,
								URL:            cc.URL,
								RemoteAddr:     cc.RemoteAddr,
								UserAgent:      cc.UserAgent,
								Username:       cc.Username,
								Offset:         ccOffset,
								MaxOffset:      initialMaxOffset,
								TotalSize:      cc.TotalSize,
								StartTime:      cc.StartTime,
								LastActive:     now,
								InCache:        cc.InCache,
								CacheSource:    cc.CacheSource,
								ReadSource:     cc.ReadSource,
								StarvingOffset: cc.StarvingOffset,
								StarvingSince:  cc.StarvingSince,
								ActiveConns:    activeConns,
								PendingProbe:   isPending,
								TailMetaOffset: cc.TailMetaOffset,
								Conns: map[string]*SessionConnInfo{
									id: info,
								},
							}
							r.Sessions[id] = newSession
							delete(session.Conns, id)
						}
					}
				}
			}
		}

		// Calculate non-probe active connections count and set session offset/active conns
		for _, session := range r.Sessions {
			nonProbeCount, oldestNonProbeOffset := r.recomputeSessionActiveConnsLocked(session)
			if oldestNonProbeOffset != -1 {
				session.Offset = oldestNonProbeOffset
				if oldestNonProbeOffset > session.MaxOffset {
					session.MaxOffset = oldestNonProbeOffset
				}
			}
			if nonProbeCount > 0 && session.PendingProbe {
				session.PendingProbe = false
			}
		}

		expired = r.sweepExpiredSessionsLocked(now)
	}

	var list []ClientSession
	if r.Sessions != nil {
		for _, session := range r.Sessions {
			if !session.PendingProbe && (session.ActiveConns > 0 || (!isSessionCompleted(session.Offset, session.TotalSize, session.TailMetaOffset) && now.Sub(session.LastActive) < sessionIdleTTL && session.MaxOffset > 0)) {
				sessCopy := *session
				fileStalled := false
				if r.Files != nil {
					if fs := r.Files[sessCopy.Key]; fs != nil {
						fileStalled = fs.upstreamStalled.Load()
					}
				}
				if !isDisplayStarving(sessCopy.StarvingOffset, sessCopy.StarvingSince, fileStalled, now) {
					sessCopy.StarvingOffset = -1
				}
				list = append(list, sessCopy)
			}
		}
	}
	r.Lock.Unlock()

	recordExpiredSessionTelemetryFor(r.runtimeApp(), expired)
	return list
}
