package main

import (
	"context"
	"log"
	"time"
)

// MetadataBackfillReport summarizes one cache metadata hydration + Dispatcharr enrichment pass.
type MetadataBackfillReport struct {
	URLsHydrated        int    `json:"urls_hydrated"`
	MediaTypesInferred  int    `json:"media_types_inferred"`
	Enriched            int    `json:"enriched"`
	RemainingUnenriched int    `json:"remaining_unenriched"`
	DispatcharrURL      string `json:"dispatcharr_url,omitempty"`
}

func (idx *CacheIndex) hydrateMissingURLs(ctx context.Context, storage StorageBackend, limit int) int {
	if idx == nil || storage == nil || limit <= 0 {
		return 0
	}
	idx.mu.Lock()
	type targetKey struct {
		key  string
		tier string
	}
	var missing []targetKey
	for _, e := range idx.entries {
		if e == nil || e.PendingRecompose || e.URL != "" {
			continue
		}
		missing = append(missing, targetKey{key: e.Key, tier: e.Tier})
		if len(missing) >= limit {
			break
		}
	}
	idx.mu.Unlock()
	if len(missing) == 0 {
		return 0
	}

	app := idx.runtimeApp()
	recovered := make(map[string]FileMeta)
	for _, tk := range missing {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if tk.tier == IndexTierS3 && !app.isS3Healthy() {
			continue
		}
		if tk.tier == IndexTierDisk && !app.isNASHealthy() {
			continue
		}
		opCtx := ctx
		if opCtx == nil {
			opCtx = context.Background()
		}
		meta, exists, err := storage.Stat(opCtx, tk.key)
		if err != nil || !exists || meta == nil || meta.URL == "" {
			continue
		}
		recovered[tk.key] = *meta
	}
	if len(recovered) == 0 {
		return 0
	}

	hydrated := 0
	idx.mu.Lock()
	for key, meta := range recovered {
		e, ok := idx.entries[key]
		if !ok || e == nil || e.URL != "" {
			continue
		}
		e.URL = meta.URL
		if e.ContentType == "" && meta.ContentType != "" {
			e.ContentType = meta.ContentType
		}
		if e.ETag == "" && meta.ETag != "" {
			e.ETag = meta.ETag
		}
		if e.LastModified == "" && meta.LastModified != "" {
			e.LastModified = meta.LastModified
		}
		if e.MediaType == "" {
			if mt := inferFallbackMediaType(meta.URL); mt != "" {
				e.MediaType = mt
			}
		}
		idx.dirty = true
		hydrated++
	}
	idx.mu.Unlock()
	if hydrated > 0 {
		_ = idx.Flush()
	}
	return hydrated
}

// BackfillMetadata hydrates missing URLs from storage, infers fallback media types,
// and resolves Dispatcharr catalog metadata across up to 10 batches (500 items).
func (idx *CacheIndex) BackfillMetadata(ctx context.Context, storage StorageBackend, forceIncomplete bool) MetadataBackfillReport {
	return idx.backfillMetadataWithCache(ctx, storage, idx.runtimeApp().runtimeVODMetadata(), forceIncomplete)
}

func (idx *CacheIndex) backfillMetadataWithCache(ctx context.Context, storage StorageBackend, vm *VODMetadataCache, forceIncomplete bool) MetadataBackfillReport {
	var rep MetadataBackfillReport
	if idx == nil {
		return rep
	}
	if ctx != nil && ctx.Err() != nil {
		return rep
	}

	if storage != nil {
		rep.URLsHydrated = idx.hydrateMissingURLs(ctx, storage, 100)
	}

	// Infer fallback MediaType and ReleaseYear on legacy/existing entries when missing.
	inferredYears := 0
	idx.mu.Lock()
	for _, e := range idx.entries {
		if e == nil {
			continue
		}
		if e.URL != "" && e.MediaType == "" {
			if mt := inferFallbackMediaType(e.URL); mt != "" {
				e.MediaType = mt
				idx.dirty = true
				rep.MediaTypesInferred++
			}
		}
		if e.ReleaseYear == 0 {
			if y := inferYearFromMetadata(vodMetadataFromEntry(e)); y > 0 {
				e.ReleaseYear = y
				idx.dirty = true
				inferredYears++
			}
		}
	}
	idx.mu.Unlock()
	if rep.MediaTypesInferred > 0 || inferredYears > 0 {
		_ = idx.Flush()
	}

	if vm == nil {
		return rep
	}

	entries := idx.SnapshotEntries()
	if len(entries) == 0 {
		return rep
	}

	itemToKeys := make(map[string][]string)
	var itemOrder []string
	var sampleURLs []string
	const maxPerPassItems = vodMetadataBatchMaxItems * 10 // 500 items per pass
	for _, e := range entries {
		needsLookup := !e.MetadataEnriched || (forceIncomplete && e.ReleaseYear == 0 && e.DurationSecs == 0)
		if !needsLookup {
			continue
		}
		if e.URL == "" {
			rep.RemainingUnenriched++
			continue
		}
		_, _, itemKey, ok := parseLookupVODItem(e.URL)
		if !ok {
			if !e.MetadataEnriched {
				rep.RemainingUnenriched++
			}
			continue
		}
		if _, exists := itemToKeys[itemKey]; !exists {
			if len(itemOrder) >= maxPerPassItems {
				if !e.MetadataEnriched {
					rep.RemainingUnenriched++
				}
				continue
			}
			itemOrder = append(itemOrder, itemKey)
		}
		itemToKeys[itemKey] = append(itemToKeys[itemKey], e.Key)
		sampleURLs = append(sampleURLs, e.URL)
	}

	if len(itemOrder) == 0 {
		return rep
	}

	baseURL := vm.resolveBaseURL(sampleURLs)
	rep.DispatcharrURL = baseURL
	if baseURL == "" {
		rep.RemainingUnenriched += len(itemOrder)
		log.Printf("[VODMetadata] Backfill skipped: %d eligible cached entries found, but DISPATCHARR_URL is not configured/discovered yet", len(itemOrder))
		return rep
	}

	for start := 0; start < len(itemOrder); start += vodMetadataBatchMaxItems {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if vm.EndpointBackedOff() {
			break
		}
		end := start + vodMetadataBatchMaxItems
		if end > len(itemOrder) {
			end = len(itemOrder)
		}
		chunkMap := make(map[string][]string, end-start)
		for _, k := range itemOrder[start:end] {
			chunkMap[k] = itemToKeys[k]
		}
		rep.Enriched += vm.FetchAndApplyBatch(baseURL, chunkMap, idx)
		if end < len(itemOrder) {
			time.Sleep(50 * time.Millisecond)
		}
	}

	remaining := 0
	for _, e := range idx.SnapshotEntries() {
		if !e.MetadataEnriched {
			remaining++
		}
	}
	rep.RemainingUnenriched = remaining

	if rep.URLsHydrated > 0 || rep.MediaTypesInferred > 0 || rep.Enriched > 0 || len(itemOrder) > 0 {
		log.Printf("[VODMetadata] Backfill pass complete: hydrated_urls=%d inferred_types=%d enriched=%d remaining=%d via %s",
			rep.URLsHydrated, rep.MediaTypesInferred, rep.Enriched, rep.RemainingUnenriched, baseURL)
	}
	return rep
}

// BackfillMetadataBatch resolves Dispatcharr metadata for un-enriched resident entries
// without blocking playback or holding idx.mu.
func (idx *CacheIndex) BackfillMetadataBatch(ctx context.Context) int {
	return idx.BackfillMetadata(ctx, idx.runtimeApp().runtimeStorage(), false).Enriched
}


// Reconcile synchronizes the unified index against local disk, S3, or tiered storage.
func (idx *CacheIndex) Reconcile(ctx context.Context, storage StorageBackend) error {
	return idx.ReconcileWithRegistry(ctx, storage, nil)
}

// ReconcileWithRegistry synchronizes the unified index against storage and, when registry is non-nil,
// reconciles committed local disk bytes into registry.TotalCacheSize if no concurrent mutation occurred.
func (idx *CacheIndex) ReconcileWithRegistry(ctx context.Context, storage StorageBackend, registry *CacheRegistry) error {
	if idx == nil || storage == nil {
		return nil
	}

	app := idx.runtimeApp()
	if app == nil && registry != nil {
		app = registry.runtimeApp()
	}

	nowUnix := idx.now().Unix()
	type observedEntry struct {
		size      int64
		modTime   time.Time
		tier      string
		localMeta *FileMeta
	}
	live := make(map[string]*observedEntry)

	switch b := storage.(type) {
	case *TieredStorageBackend:
		if b.Local() != nil && !app.isNASHealthy() {
			return ErrStorageCircuitOpen
		}
		if b.S3() != nil && !app.isS3Healthy() {
			return ErrStorageCircuitOpen
		}
		var localObjs, s3Objs []StorageObjectInfo
		var err error
		if b.Local() != nil {
			var genBefore uint64
			if registry != nil {
				genBefore = registry.DiskMutationGen()
			}
			localObjs, err = b.Local().List(ctx)
			if err != nil {
				app.recordNASFailure(err)
				return err
			}
			app.recordNASSuccess()
			if registry != nil {
				var committedLocalBytes int64
				committedKeys := make(map[string]bool, len(localObjs))
				for _, obj := range localObjs {
					committedLocalBytes += obj.Size
					committedKeys[obj.Key] = true
				}
				registry.ReconcileCommittedDiskSizeIfUnchanged(genBefore, committedLocalBytes, committedKeys)
			}
		}
		if b.S3() != nil {
			s3Objs, err = b.S3().List(ctx)
			if err != nil {
				app.recordS3Failure(err)
				return err
			}
			app.recordS3Success()
		}
		for _, obj := range localObjs {
			var lm *FileMeta
			if m, _, ok, serr := b.Local().StatWithTier(ctx, obj.Key); serr == nil && ok {
				lm = m
			}
			live[obj.Key] = &observedEntry{
				size:      obj.Size,
				modTime:   obj.LastModified,
				tier:      IndexTierDisk,
				localMeta: lm,
			}
		}
		for _, obj := range s3Objs {
			if existing, ok := live[obj.Key]; ok {
				existing.tier = IndexTierBoth
				if existing.size <= 0 {
					existing.size = obj.Size
				}
			} else {
				live[obj.Key] = &observedEntry{
					size:    obj.Size,
					modTime: obj.LastModified,
					tier:    IndexTierS3,
				}
			}
		}

	case *LocalStorageBackend:
		if !app.isNASHealthy() {
			return ErrStorageCircuitOpen
		}
		var genBefore uint64
		if registry != nil {
			genBefore = registry.DiskMutationGen()
		}
		objs, err := b.List(ctx)
		if err != nil {
			app.recordNASFailure(err)
			return err
		}
		app.recordNASSuccess()
		if registry != nil {
			var committedLocalBytes int64
			committedKeys := make(map[string]bool, len(objs))
			for _, obj := range objs {
				committedLocalBytes += obj.Size
				committedKeys[obj.Key] = true
			}
			registry.ReconcileCommittedDiskSizeIfUnchanged(genBefore, committedLocalBytes, committedKeys)
		}
		for _, obj := range objs {
			var lm *FileMeta
			if m, _, ok, serr := b.StatWithTier(ctx, obj.Key); serr == nil && ok {
				lm = m
			}
			live[obj.Key] = &observedEntry{
				size:      obj.Size,
				modTime:   obj.LastModified,
				tier:      IndexTierDisk,
				localMeta: lm,
			}
		}

	default:
		if !app.isS3Healthy() {
			return ErrStorageCircuitOpen
		}
		objs, err := storage.List(ctx)
		if err != nil {
			app.recordS3Failure(err)
			return err
		}
		app.recordS3Success()
		for _, obj := range objs {
			live[obj.Key] = &observedEntry{
				size:    obj.Size,
				modTime: obj.LastModified,
				tier:    IndexTierS3,
			}
		}
	}

	idx.mu.Lock()
	added, removed, updated := 0, 0, 0
	for key, obs := range live {
		modUnix := nowUnix
		if !obs.modTime.IsZero() {
			modUnix = obs.modTime.Unix()
		}
		e, ok := idx.entries[key]
		if !ok {
			var fallbackMeta VODMetadata
			if obs.localMeta != nil && obs.localMeta.URL != "" {
				if vm := idx.runtimeApp().runtimeVODMetadata(); vm != nil {
					if cached, found := vm.LookupByKeyOrURL(key, obs.localMeta.URL); found {
						fallbackMeta = cached
					}
				}
				if fallbackMeta.MediaType == "" {
					fallbackMeta.MediaType = inferFallbackMediaType(obs.localMeta.URL)
				}
			}
			entry := &CacheIndexEntry{
				Key:           key,
				Size:          obs.size,
				Tier:          obs.tier,
				OriginSource:  "live",
				CreatedAt:     modUnix,
				LastValidated: modUnix,
				LastAccessed:  modUnix,
			}
			if obs.localMeta != nil {
				if obs.localMeta.URL != "" {
					entry.URL = obs.localMeta.URL
				}
				if obs.localMeta.ContentType != "" {
					entry.ContentType = obs.localMeta.ContentType
				}
				if obs.localMeta.ETag != "" {
					entry.ETag = obs.localMeta.ETag
				}
				if obs.localMeta.LastModified != "" {
					entry.LastModified = obs.localMeta.LastModified
				}
				if obs.localMeta.LastValidated > 0 {
					entry.LastValidated = obs.localMeta.LastValidated
					entry.LastAccessed = obs.localMeta.LastValidated
				}
			}
			applyVODMetaToEntryLocked(entry, fallbackMeta, HasRichMetadata(fallbackMeta))
			idx.entries[key] = entry
			added++
		} else {
			if obs.size > 0 && e.Size != obs.size {
				e.Size = obs.size
				updated++
			}
			if obs.tier != "" && e.Tier != obs.tier {
				e.Tier = obs.tier
				updated++
			}
			if e.PendingRecompose && (obs.tier == IndexTierS3 || obs.tier == IndexTierBoth) {
				e.PendingRecompose = false
				e.ChunkSize = 0
				e.TotalParts = 0
				e.RecomposeAttempts = 0
				e.LastRecomposeAttempt = 0
				updated++
			}
			if obs.localMeta != nil {
				if e.URL == "" && obs.localMeta.URL != "" {
					e.URL = obs.localMeta.URL
					updated++
				}
				if e.ContentType == "" && obs.localMeta.ContentType != "" {
					e.ContentType = obs.localMeta.ContentType
					updated++
				}
				if e.ETag == "" && obs.localMeta.ETag != "" {
					e.ETag = obs.localMeta.ETag
					updated++
				}
				if e.LastModified == "" && obs.localMeta.LastModified != "" {
					e.LastModified = obs.localMeta.LastModified
					updated++
				}
			}
			if e.MediaType == "" && e.URL != "" {
				if mt := inferFallbackMediaType(e.URL); mt != "" {
					e.MediaType = mt
					updated++
				}
			}
		}
	}

	for key, e := range idx.entries {
		if _, ok := live[key]; !ok {
			if e != nil && e.PendingRecompose {
				continue
			}
			delete(idx.entries, key)
			removed++
		}
	}

	if added > 0 || removed > 0 || updated > 0 {
		idx.dirty = true
	}
	totalCount := len(idx.entries)
	idx.mu.Unlock()

	if added > 0 || removed > 0 || updated > 0 {
		_ = idx.Flush()
		log.Printf("[CacheIndex] Reconciled (%s): tracked=%d (added=%d, pruned=%d, updated=%d)",
			storage.Type(), totalCount, added, removed, updated)
	}
	return nil
}

