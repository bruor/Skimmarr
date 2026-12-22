        const escapeHtmlStr = (str) => String(str || '').replace(/[&<>"']/g, ch => ({
            '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
        }[ch]));

        const cssEsc = (str) => (window.CSS && typeof window.CSS.escape === 'function')
            ? window.CSS.escape(String(str))
            : String(str).replace(/(["\\])/g, '\\$1');

        function setTextIfChanged(el, text) {
            if (el && el.textContent !== text) el.textContent = text;
        }

        function setClassIfChanged(el, cls) {
            if (el && el.className !== cls) el.className = cls;
        }

        function setHtmlIfChanged(el, html) {
            if (el && el._lastHtml !== html) {
                el._lastHtml = html;
                el.innerHTML = html;
            }
        }

        function layoutBarLabels(trackEl, specs, gap = 6) {
            if (!trackEl) return;
            for (const s of specs) {
                if (s.el) s.el.style.display = s.visible ? '' : 'none';
            }
            const active = specs.filter(s => s.visible && s.el);
            if (active.length === 0) return;

            trackEl.classList.remove('stacked-fallback');
            const trackW = trackEl.clientWidth || 0;
            let sumW = 0;
            for (const s of active) {
                s.w = s.el.offsetWidth || 0;
                sumW += s.w;
            }
            if (trackW <= 0 || sumW > trackW) {
                trackEl.classList.add('stacked-fallback');
                for (const s of active) s.el.style.left = '';
                return;
            }

            const effGap = active.length <= 1
                ? 0
                : Math.min(gap, Math.max(2, Math.floor((trackW - sumW) / (active.length - 1))));
            if (sumW + effGap * (active.length - 1) > trackW) {
                trackEl.classList.add('stacked-fallback');
                for (const s of active) s.el.style.left = '';
                return;
            }

            const xs = active.map(s => {
                let raw;
                if (s.align === 'right') raw = (s.anchorPct / 100) * trackW - s.w;
                else if (s.align === 'left') raw = (s.anchorPct / 100) * trackW;
                else raw = (s.anchorPct / 100) * trackW - s.w / 2;
                return Math.max(0, Math.min(trackW - s.w, raw));
            });

            for (let i = 1; i < xs.length; i++) {
                const minX = xs[i - 1] + active[i - 1].w + effGap;
                if (xs[i] < minX) xs[i] = minX;
            }
            const last = xs.length - 1;
            if (xs[last] > trackW - active[last].w) {
                xs[last] = trackW - active[last].w;
            }
            for (let i = last - 1; i >= 0; i--) {
                const maxX = xs[i + 1] - effGap - active[i].w;
                if (xs[i] > maxX) xs[i] = maxX;
            }
            if (xs[0] < 0) xs[0] = 0;

            for (let i = 0; i < active.length; i++) {
                active[i].el.style.left = `${xs[i].toFixed(1)}px`;
            }
        }

        function formatBytes(bytes) {
            if (!bytes || bytes <= 0) return '0 B';
            const k = 1024;
            const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
            let i = Math.max(0, Math.min(sizes.length - 1, Math.floor(Math.log(bytes) / Math.log(k))));
            let val = bytes / Math.pow(k, i);
            if (i > 0 && val >= 1023.5 && i < sizes.length - 1) {
                i += 1;
                val = bytes / Math.pow(k, i);
            }
            if (i === 0) return `${Math.round(val)} B`;
            if (val >= 99.95) return `${Math.round(val)} ${sizes[i]}`;
            return `${val.toFixed(1)} ${sizes[i]}`;
        }

        function pickUnit(bytes) {
            const units = ['B', 'KB', 'MB', 'GB', 'TB'];
            if (!bytes || bytes <= 0) return { unit: 'B', div: 1 };
            const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
            return { unit: units[i], div: Math.pow(1024, i) };
        }

        function formatDenom(bytes, div) {
            return String(Number((Math.max(0, bytes || 0) / div).toFixed(1)));
        }

        function formatCleanBytes(bytes, unitOverride) {
            const u = unitOverride || pickUnit(bytes || 0);
            return `${formatDenom(bytes, u.div)} ${u.unit}`;
        }

        function formatFractionSameUnit(used, limit) {
            if (limit > 0) {
                const u = pickUnit(limit);
                return { text: `${formatDenom(used, u.div)} / ${formatDenom(limit, u.div)} ${u.unit}`, unit: u.unit, div: u.div };
            }
            const u = pickUnit(used || 0);
            return { text: `${formatDenom(used, u.div)} ${u.unit} / ∞`, unit: u.unit, div: u.div };
        }

        function formatWholeBytes(bytes) {
            if (!bytes || bytes <= 0) return '0 B';
            const units = ['B', 'KB', 'MB', 'GB', 'TB'];
            let i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
            let val = Math.round(bytes / Math.pow(1024, i));
            if (val >= 1024 && i < units.length - 1) {
                i += 1;
                val = Math.round(bytes / Math.pow(1024, i));
            }
            return `${val} ${units[i]}`;
        }

        function formatWholeFractionSameUnit(used, limit) {
            const units = ['B', 'KB', 'MB', 'GB', 'TB'];
            if (limit > 0) {
                let i = Math.min(units.length - 1, Math.floor(Math.log(limit) / Math.log(1024)));
                let div = Math.pow(1024, i);
                if (Math.round(limit / div) >= 1024 && i < units.length - 1) {
                    i += 1;
                    div = Math.pow(1024, i);
                }
                const uUsed = Math.round(Math.max(0, used || 0) / div);
                const uLimit = Math.round(limit / div);
                const denomDigits = Math.max(1, String(uLimit).length);
                const maxNumDigits = Math.max(denomDigits, String(uUsed).length);
                const maxChars = maxNumDigits + 3 + denomDigits + 1 + units[i].length;
                return { text: `${uUsed} / ${uLimit} ${units[i]}`, maxChars, unit: units[i], div };
            }
            const uStr = formatWholeBytes(used || 0);
            const text = `${uStr} / ∞`;
            return { text, maxChars: Math.max(9, text.length), unit: pickUnit(used || 0).unit, div: pickUnit(used || 0).div };
        }

        function formatCompactBuf(bytes) {
            if (!bytes || bytes <= 0) return '0M';
            if (bytes < 1000 * 1024) return `${Math.max(1, Math.round(bytes / 1024))}K`;
            const mb = bytes / (1024 * 1024);
            if (mb >= 999.5) {
                const gb = mb / 1024;
                return gb >= 99.95 ? `${Math.round(gb)}G` : `${gb.toFixed(1)}G`;
            }
            if (mb < 9.95) return `${mb.toFixed(1)}M`;
            return `${Math.round(mb)}M`;
        }

        function formatDurationCompact(secs) {
            if (!secs || secs <= 0) return '0s';
            const total = Math.max(0, Math.floor(secs));
            const h = Math.floor(total / 3600);
            const m = Math.floor((total % 3600) / 60);
            const s = total % 60;
            if (h > 0) return `${h}h ${m}m`;
            return m > 0 ? `${m}m ${s}s` : `${s}s`;
        }

        function formatElapsedShort(startTime) {
            if (!startTime) return '0s';
            const secs = Math.max(0, Math.floor(Date.now() / 1000) - startTime);
            const h = Math.floor(secs / 3600);
            const m = Math.floor((secs % 3600) / 60);
            if (h > 0) return `${h}h${m}m`;
            if (m > 0) return `${m}m`;
            return `${secs}s`;
        }

        function formatTTLShort(secs) {
            if (!secs || secs <= 0) return '';
            if (secs >= 86400) return `${Math.round(secs / 86400)}d TTL`;
            if (secs >= 3600) return `${Math.round(secs / 3600)}h TTL`;
            return `${Math.max(1, Math.round(secs / 60))}m TTL`;
        }

        function formatFileCount(n) {
            const c = n || 0;
            return `${c} ${c === 1 ? 'file' : 'files'}`;
        }

        function parseClientApp(ua) {
            if (!ua || ua === 'Unknown') return 'Direct Play';
            const s = ua.toLowerCase();
            if (s.includes('infuse')) return 'Infuse';
            if (s.includes('embyweb') || (s.includes('emby') && s.includes('mozilla'))) return 'Emby Web';
            if (s.includes('emby') && s.includes('android')) return 'Emby Android';
            if (s.includes('emby')) return 'Emby';
            if (s.includes('plex')) return 'Plex';
            if (s.includes('jellyfin')) return 'Jellyfin';
            if (s.includes('vlc') || s.includes('libvlc')) return 'VLC';
            if (s.includes('kodi')) return 'Kodi';
            if (s.includes('mpv')) return 'mpv';
            if (s.includes('lavf') || s.includes('ffmpeg')) return 'FFmpeg';
            if (s.includes('exoplayer')) return 'ExoPlayer';
            if (s.includes('applecoremedia') || s.includes('avfoundation')) return 'Apple AV';
            if (s.includes('edg/')) return 'Edge';
            if (s.includes('chrome/') && !s.includes('edg/')) return 'Chrome';
            if (s.includes('firefox/')) return 'Firefox';
            if (s.includes('safari/') && !s.includes('chrome/')) return 'Safari';
            const first = ua.split(/[\s/]+/)[0] || 'Player';
            return first.length > 18 ? first.slice(0, 16) + '…' : first;
        }

        function formatMediaIdentity(item) {
            const rawUrl = item.url || '';
            const key = item.key || '';
            let badge = '';
            if (item.media_type === 'movie') badge = 'MOVIE';
            else if (item.media_type === 'series') badge = 'SERIES';
            else {
                const lower = rawUrl.toLowerCase();
                if (lower.includes('/proxy/vod/episode/') || lower.includes('/series/') || lower.includes('/episode/')) badge = 'SERIES';
                else if (lower.includes('/proxy/vod/movie/') || lower.includes('/movie/') || lower.includes('/movies/')) badge = 'MOVIE';
            }

            if (item.title && item.title.trim()) {
                return { badge, label: item.title.trim(), shortKey: key ? key.slice(0, 8) : '' };
            }

            let label = '';
            if (rawUrl) {
                try {
                    let u;
                    try {
                        u = new URL(rawUrl);
                    } catch (_) {
                        const baseOrigin = (window.location.origin && window.location.origin !== 'null') ? window.location.origin : 'http://localhost';
                        u = new URL(rawUrl, baseOrigin);
                    }
                    const pathStr = u.pathname || '';
                    const dpMatch = pathStr.match(/\/proxy\/vod\/(movie|episode)\/([^/?#]+)/i);
                    if (dpMatch) {
                        if (!badge) badge = dpMatch[1].toLowerCase() === 'episode' ? 'SERIES' : 'MOVIE';
                        let idPart = dpMatch[2].replace(/\.[a-z0-9]{2,5}$/i, '');
                        label = idPart.length > 14 ? idPart.slice(0, 8) : idPart;
                    } else {
                        const xcMatch = pathStr.match(/\/(movie|series)\/[^/]+\/[^/]+\/([^/?#]+)/i);
                        if (xcMatch) {
                            if (!badge) badge = xcMatch[1].toLowerCase() === 'series' ? 'SERIES' : 'MOVIE';
                            try { label = decodeURIComponent(xcMatch[2]); } catch (_) { label = xcMatch[2]; }
                        } else {
                            const segs = pathStr.split('/').filter(Boolean);
                            const last = segs[segs.length - 1] || '';
                            let dec = last;
                            try { dec = decodeURIComponent(last); } catch (_) {}
                            if (dec && dec.toLowerCase() !== 'stream' && dec.toLowerCase() !== 'play') {
                                label = dec;
                            }
                        }
                    }
                } catch (_) {}
            }
            if (!label) {
                const extMatch = key.match(/\.[a-z0-9]+$/i);
                const ext = extMatch ? extMatch[0] : '';
                label = key ? (key.length > 12 ? key.slice(0, 8) + ext : key) : 'Unknown';
            }
            return { badge, label, shortKey: key ? key.slice(0, 8) : '' };
        }

        function formatHydrationStatus(fileData) {
            const downloaded = fileData.downloaded_bytes || 0;
            const total = fileData.total_size || 1;
            const fmtPct = (ratioVal) => `${Math.min(100, Math.max(0, ratioVal)).toFixed(1)}%`;
            const pctStr = fmtPct((downloaded / total) * 100);
            const rawStatus = fileData.upstream_status || 'Downloading';
            const transferKind = fileData.transfer_kind || '';

            if (rawStatus === 'Committing' || transferKind === 'demote' || transferKind === 'backup') {
                const cp = fileData.commit_progress;
                if (transferKind === 'demote' || transferKind === 'backup') {
                    const verb = transferKind === 'backup' ? 'S3 Backup' : 'S3 Demote';
                    if (cp && cp.stage === 'finalizing') {
                        return { text: `${verb} Finalizing`, label: `${verb} Finalizing`, pct: '', pillClass: 'pill-s3-dark', isDarkS3: true };
                    }
                    if (cp && cp.total > 0) {
                        const phasePct = fmtPct(((cp.completed || 0) / cp.total) * 100);
                        return { text: `${verb} ${phasePct}`, label: verb, pct: phasePct, pillClass: 'pill-s3-dark', isDarkS3: true };
                    }
                    return { text: `${verb} 0.0%`, label: verb, pct: '0.0%', pillClass: 'pill-s3-dark', isDarkS3: true };
                }
                if (cp && cp.stage) {
                    const phaseTotal = cp.total || 0;
                    const phaseDone = cp.completed || 0;
                    const phasePct = phaseTotal > 0 ? fmtPct((phaseDone / phaseTotal) * 100) : '0.0%';
                    const isNAS = fileData.staging_target === 'nas';
                    if (cp.stage === 'staging') return { text: `NAS Stage ${phasePct}`, label: 'NAS Stage', pct: phasePct, pillClass: 'pill-green', isDarkS3: false };
                    if (cp.stage === 'uploading') return { text: `S3 Upload ${phasePct}`, label: 'S3 Upload', pct: phasePct, pillClass: 'pill-s3', isDarkS3: false };
                    if (cp.stage === 'recomposing') return { text: `S3 Recompose ${phasePct}`, label: 'S3 Recompose', pct: phasePct, pillClass: 'pill-s3-dark', isDarkS3: true };
                    if (cp.stage === 'finalizing') {
                        if (isNAS) return { text: 'NAS Finalizing', label: 'NAS Finalizing', pct: '', pillClass: 'pill-green', isDarkS3: false };
                        if (phaseDone > 0 && phaseTotal > 1) {
                            return { text: `S3 Finalize ${phasePct}`, label: 'S3 Finalize', pct: phasePct, pillClass: 'pill-s3-dark', isDarkS3: true };
                        }
                        return { text: 'S3 Finalizing', label: 'S3 Finalizing', pct: '', pillClass: 'pill-s3-dark', isDarkS3: true };
                    }
                }
                return { text: `Committing ${pctStr}`, label: 'Committing', pct: pctStr, pillClass: 'pill-s3-dark', isDarkS3: true };
            }

            if (rawStatus === 'Pending Recompose') {
                return { text: 'Pending Recompose', label: 'Pending Recompose', pct: '', pillClass: 'pill-amber', isDarkS3: false };
            }
            if (fileData.is_yielding || rawStatus === 'Yielding') {
                return { text: `Yielding ${pctStr}`, label: 'Yielding', pct: pctStr, pillClass: 'pill-red', isDarkS3: false };
            }
            if (fileData.is_prehydrating || rawStatus === 'Prehydrating') {
                return { text: `Prehydrating ${pctStr}`, label: 'Prehydrating', pct: pctStr, pillClass: 'pill-cyan', isDarkS3: false };
            }
            return { text: `Hydrating ${pctStr}`, label: 'Hydrating', pct: pctStr, pillClass: 'pill-green', isDarkS3: false };
        }

        function renderStatusPillInnerHtml(st) {
            if (st && st.pct) {
                return `<span class="pill-lbl">${escapeHtmlStr(st.label)}</span><span class="pill-pct">${escapeHtmlStr(st.pct)}</span>`;
            }
            return escapeHtmlStr((st && st.text) || '');
        }

        function renderStatusPillHtml(st, extraClass = '') {
            const liveCls = st && st.pct ? ' pill-live-pct' : '';
            const cls = `pill ${st.pillClass}${liveCls}${extraClass ? ' ' + extraClass : ''}`;
            return `<span class="${cls}">${renderStatusPillInnerHtml(st)}</span>`;
        }

        function workerColor(status) {
            if (status === 'stalled') return '#f87171';
            if (status === 'paused') return '#38bdf8';
            if (status === 'connecting' || status === 'retrying') return '#f59e0b';
            return '#6ee7b7';
        }

        function workerColorTransparent(status) {
            if (status === 'stalled') return 'rgba(248, 113, 113, 0)';
            if (status === 'paused') return 'rgba(56, 189, 248, 0)';
            if (status === 'connecting' || status === 'retrying') return 'rgba(245, 158, 11, 0)';
            return 'rgba(110, 231, 183, 0)';
        }

        function resolveStreamCacheState(file, sessions, defaultBackend) {
            if (file) {
                const completed = file.total_size > 0 &&
                    file.downloaded_bytes >= file.total_size &&
                    file.upstream_status !== 'Committing' &&
                    file.upstream_status !== 'Pending Recompose' &&
                    !file.transfer_kind;
                let tier = (file.target_tier || 'disk').toLowerCase();
                if (tier === 'hybrid') tier = 'disk';
                const isCached = completed && (tier === 'disk' || tier === 's3');
                return { isCompletedCached: isCached, cacheTier: tier, hasPersistentCache: isCached };
            }
            const list = Array.isArray(sessions) ? sessions : [];
            let explicitSource = '';
            let anyInCache = false;
            for (let i = 0; i < list.length; i++) {
                const s = list[i];
                if (!s) continue;
                const src = (s.cache_source || '').toLowerCase();
                if (!explicitSource && (src === 'disk' || src === 's3')) {
                    explicitSource = src;
                }
                if (s.in_cache) anyInCache = true;
            }
            if (explicitSource) {
                return { isCompletedCached: true, cacheTier: explicitSource, hasPersistentCache: true };
            }
            if (anyInCache) {
                const rawFallback = (defaultBackend || 'disk').toLowerCase();
                const fallback = rawFallback === 's3' ? 's3' : 'disk';
                return { isCompletedCached: true, cacheTier: fallback, hasPersistentCache: true };
            }
            return { isCompletedCached: false, cacheTier: '', hasPersistentCache: false };
        }

        // Render sleek single-track progress bar with leading-edge worker fade & 2-tone S3
        function renderStreamBar(canvas, opts) {
            if (!canvas || !opts) return;
            const { file, sessions, cacheTier, trackHeight = 8, dotRadius = 4.5, totalSize = 1 } = opts;
            const ctx = canvas.getContext('2d');
            const dpr = window.devicePixelRatio || 1;
            const rect = canvas.getBoundingClientRect();
            const displayWidth = Math.max(40, rect.width || canvas.clientWidth || 300);
            const displayHeight = Math.max(trackHeight + 6, rect.height || canvas.clientHeight || 14);
            const trackY = (displayHeight - trackHeight) / 2;
            const total = Math.max(1, (file && file.total_size) || totalSize || 1);

            if (canvas.width !== Math.floor(displayWidth * dpr) || canvas.height !== Math.floor(displayHeight * dpr)) {
                canvas.width = Math.floor(displayWidth * dpr);
                canvas.height = Math.floor(displayHeight * dpr);
            }

            ctx.save();
            ctx.scale(dpr, dpr);
            ctx.clearRect(0, 0, displayWidth, displayHeight);

            ctx.save();
            const rad = trackHeight / 2;
            ctx.beginPath();
            if (ctx.roundRect) {
                ctx.roundRect(0, trackY, displayWidth, trackHeight, rad);
            } else {
                ctx.rect(0, trackY, displayWidth, trackHeight);
            }
            ctx.fillStyle = 'rgba(255, 255, 255, 0.08)';
            ctx.fill();
            ctx.clip();

            const cacheInfo = resolveStreamCacheState(file, sessions, cacheTier || '');
            const isCompletedCached = cacheInfo.isCompletedCached;

            if (isCompletedCached) {
                const tier = (cacheTier || cacheInfo.cacheTier || (file && file.target_tier) || 'disk').toLowerCase();
                if (tier === 's3') {
                    const grad = ctx.createLinearGradient(0, 0, displayWidth, 0);
                    grad.addColorStop(0, 'rgba(107, 33, 168, 0.85)');
                    grad.addColorStop(1, 'rgba(147, 51, 234, 0.72)');
                    ctx.fillStyle = grad;
                } else {
                    ctx.fillStyle = 'rgba(52, 211, 153, 0.52)';
                }
                ctx.fillRect(0, trackY, displayWidth, trackHeight);
            } else if (file) {
                const isTransfer = file.transfer_kind === 'demote' || file.transfer_kind === 'backup';
                let baseColor = '#34d399';
                if (isTransfer) {
                    baseColor = 'rgba(52, 211, 153, 0.42)';
                } else if (file.staging_target === 's3' || file.staging_target === 'nas' || file.target_tier === 'tmp') {
                    baseColor = '#38bdf8';
                }

                // 1. Local downloaded ranges
                if (file.ranges && file.ranges.length > 0) {
                    ctx.fillStyle = baseColor;
                    for (let i = 0; i < file.ranges.length; i++) {
                        const r = file.ranges[i];
                        const sx = (r[0] / total) * displayWidth;
                        const ex = (r[1] / total) * displayWidth;
                        const w = Math.max(1.5, ex - sx);
                        ctx.fillRect(sx, trackY, w, trackHeight);
                    }
                }

                // 2. Staged chunks (S3 Upload = lighter lavender #d8b4fe, NAS = emerald #34d399)
                if (!isTransfer && file.staged_ranges && file.staged_ranges.length > 0) {
                    ctx.fillStyle = file.staging_target === 's3' ? '#d8b4fe' : '#34d399';
                    for (let i = 0; i < file.staged_ranges.length; i++) {
                        const sr = file.staged_ranges[i];
                        const sx = (sr[0] / total) * displayWidth;
                        const ex = (sr[1] / total) * displayWidth;
                        ctx.fillRect(sx, trackY, Math.max(1.5, ex - sx), trackHeight);
                    }
                }

                // 2b. Tracked stalled/quarantined/zero-fill gaps awaiting backfill
                if (!isTransfer && file.gaps && file.gaps.length > 0) {
                    for (let i = 0; i < file.gaps.length; i++) {
                        const g = file.gaps[i];
                        const sx = Math.max(0, (g.start / total) * displayWidth);
                        const ex = Math.min(displayWidth, (g.end / total) * displayWidth);
                        const gw = Math.max(2.5, ex - sx);
                        const drawX = Math.min(Math.max(0, displayWidth - gw), sx);
                        const isDead = g.status === 'dead';

                        ctx.fillStyle = isDead ? 'rgba(248, 113, 113, 0.88)' : 'rgba(245, 158, 11, 0.80)';
                        ctx.fillRect(drawX, trackY, gw, trackHeight);

                        ctx.save();
                        ctx.beginPath();
                        ctx.rect(drawX, trackY, gw, trackHeight);
                        ctx.clip();
                        ctx.strokeStyle = 'rgba(9, 12, 18, 0.45)';
                        ctx.lineWidth = 1;
                        for (let hx = drawX - trackHeight; hx < drawX + gw + trackHeight; hx += 4) {
                            ctx.beginPath();
                            ctx.moveTo(hx, trackY + trackHeight);
                            ctx.lineTo(hx + trackHeight, trackY);
                            ctx.stroke();
                        }
                        ctx.restore();
                    }
                }

                // 3. Leading-edge worker status fade (replaces protruding triangles)
                if (!isTransfer && file.upstream_status !== 'Committing' && file.workers && file.workers.length > 0) {
                    const workers = file.workers;
                    const ranges = file.ranges || [];
                    for (let i = 0; i < workers.length; i++) {
                        const wk = workers[i];
                        const wx = Math.max(0, Math.min(displayWidth, (wk.current_offset / total) * displayWidth));
                        const wCol = workerColor(wk.status);
                        let matchedRange = null;
                        for (let j = 0; j < ranges.length; j++) {
                            const r = ranges[j];
                            if (wk.current_offset >= r[0] && wk.current_offset <= r[1] + Math.max(512 * 1024, total * 0.02)) {
                                matchedRange = r;
                                break;
                            }
                        }
                        if (matchedRange) {
                            const rStart = (matchedRange[0] / total) * displayWidth;
                            const rEnd = Math.max(wx, (matchedRange[1] / total) * displayWidth);
                            const tipSpan = Math.min(20, Math.max(6, rEnd - rStart));
                            const tipStart = Math.max(rStart, rEnd - tipSpan);
                            if (rEnd > tipStart) {
                                const grad = ctx.createLinearGradient(tipStart, 0, rEnd, 0);
                                grad.addColorStop(0, workerColorTransparent(wk.status));
                                grad.addColorStop(1, wCol);
                                ctx.fillStyle = grad;
                                ctx.fillRect(tipStart, trackY, rEnd - tipStart, trackHeight);
                            }
                        } else {
                            // Worker just claimed an uncached gap; subtle glowing frontier tip
                            const tipW = 6;
                            const tipX = Math.max(0, Math.min(displayWidth - tipW, wx));
                            ctx.fillStyle = wCol;
                            ctx.fillRect(tipX, trackY, tipW, trackHeight);
                        }
                    }
                }

                // 4. Commit / S3 Recompose / L1->S3 Demote sweep (Dark purple over light lavender!)
                if (file.upstream_status === 'Committing' && file.commit_progress && file.commit_progress.total > 0) {
                    const cp = file.commit_progress;
                    const hasMultipart = (file.total_chunks || 0) > 1 || (file.staged_chunks || 0) > 0;
                    let ratio = Math.min(1, Math.max(0, (cp.completed || 0) / cp.total));
                    let isDarkS3 = false;
                    let fillStyle = '#d8b4fe';

                    if (isTransfer) {
                        isDarkS3 = true;
                        if (cp.stage === 'finalizing') ratio = 1;
                    } else if (cp.stage === 'recomposing') {
                        isDarkS3 = true;
                    } else if (cp.stage === 'finalizing' && file.staging_target === 's3') {
                        isDarkS3 = true;
                        if (hasMultipart) ratio = 1;
                    } else if (cp.stage === 'uploading') {
                        fillStyle = '#d8b4fe';
                    } else if (cp.stage === 'staging' || (cp.stage === 'finalizing' && file.staging_target === 'nas')) {
                        fillStyle = '#34d399';
                        if (cp.stage === 'finalizing' && hasMultipart) ratio = 1;
                    }

                    if (ratio > 0) {
                        const sweepW = ratio * displayWidth;
                        if (isDarkS3) {
                            const grad = ctx.createLinearGradient(0, 0, Math.max(8, sweepW), 0);
                            grad.addColorStop(0, '#6b21a8');
                            grad.addColorStop(1, '#9333ea');
                            ctx.fillStyle = grad;
                        } else {
                            ctx.fillStyle = fillStyle;
                        }
                        ctx.fillRect(0, trackY, sweepW, trackHeight);
                    }
                }
            }
            ctx.restore();

            // 5. Crisp circular playback head dots (NO RAM glow on the bar)
            if (sessions && sessions.length > 0 && total > 0) {
                for (let i = 0; i < sessions.length; i++) {
                    const s = sessions[i];
                    const off = Math.max(0, Math.min(total, s.offset || 0));
                    const px = Math.max(dotRadius + 1, Math.min(displayWidth - dotRadius - 1, (off / total) * displayWidth));
                    const cy = displayHeight / 2;
                    const isStarving = s.starving_offset !== -1 && s.starving_offset !== undefined;
                    const isIdle = !isStarving && s.active_conns === 0;
                    const dotColor = isStarving ? '#f87171' : (isIdle ? '#f59e0b' : '#38bdf8');

                    ctx.save();
                    ctx.shadowColor = isStarving ? 'rgba(248, 113, 113, 0.85)' : (isIdle ? 'rgba(245, 158, 11, 0.55)' : 'rgba(56, 189, 248, 0.75)');
                    ctx.shadowBlur = 5;
                    ctx.beginPath();
                    ctx.arc(px, cy, dotRadius + 1.5, 0, Math.PI * 2);
                    ctx.fillStyle = '#090c12';
                    ctx.fill();

                    ctx.beginPath();
                    ctx.arc(px, cy, dotRadius - 0.5, 0, Math.PI * 2);
                    ctx.fillStyle = dotColor;
                    ctx.fill();
                    ctx.restore();
                }
            }

            ctx.restore();
        }

        // Global UI state
