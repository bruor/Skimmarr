        const RATIO_ANALYTICS_TTL_MS = 10000;
        const SIM_WEIGHT_FIELDS = [
            { key: 'hot_window_hours', label: 'Hot Window (h)', step: '0.25' },
            { key: 'recency_half_life_hours', label: 'Half-Life (h)', step: '0.5' },
            { key: 'unwatched_prehydrate_grace_hours', label: 'Prehydrate Grace (h)', step: '1' },
            { key: 'trailing_ahead_bonus', label: 'Trailing Ahead +', step: '1' },
            { key: 'behind_frontier_penalty', label: 'Behind Frontier −', step: '1' },
            { key: 'abandon_penalty', label: 'Abandoned −', step: '1' },
            { key: 'play_equivalents_weight', label: 'Play Equiv Weight', step: '1' },
            { key: 'spaced_hits_weight', label: 'Spaced Hits Weight', step: '1' },
            { key: 'reentry_weight', label: 'Ghost Re-entry +', step: '1' },
            { key: 'size_penalty_weight', label: 'Size Penalty', step: '0.25' },
            { key: 'l1_size_share_penalty_weight', label: 'L1 Size Share −', step: '0.5' },
            { key: 'l1_movie_admission_penalty', label: 'L1 Movie Admit −', step: '1' },
            { key: 'l1_admission_margin', label: 'L1 Admit Margin', step: '1' },
        ];
        const ratioModalState = {
            tab: 'overview',
            compTier: 'all',
            queueLimit: 50,
            queueView: 'evict',
            queueSearch: '',
            cache: {},
            loading: {},
            error: {},
            sim: {
                loading: false,
                error: '',
                data: null,
                tier: '',
                l1GB: '',
                s3GB: '',
                idleHours: null,
                weights: null,
                weightsOpen: false,
                preset: 'defaults',
            },
            sweep: {
                loading: false,
                error: '',
                data: null,
            },
        };

        function analyticsCacheKey(tier, limit) {
            return `${tier || 'all'}|${limit || ratioModalState.queueLimit || 50}`;
        }

        function getLatestAnalyticsData(preferredTier) {
            const lim = ratioModalState.queueLimit || 50;
            if (preferredTier) {
                const exact = ratioModalState.cache[analyticsCacheKey(preferredTier, lim)];
                if (exact && exact.data) return exact.data;
            }
            const compEntry = ratioModalState.cache[analyticsCacheKey(ratioModalState.compTier, lim)];
            if (compEntry && compEntry.data) return compEntry.data;
            const allEntry = ratioModalState.cache[analyticsCacheKey('all', lim)];
            if (allEntry && allEntry.data) return allEntry.data;
            const keys = Object.keys(ratioModalState.cache);
            for (let i = keys.length - 1; i >= 0; i--) {
                if (ratioModalState.cache[keys[i]] && ratioModalState.cache[keys[i]].data) {
                    return ratioModalState.cache[keys[i]].data;
                }
            }
            return null;
        }

        function getActivePolicyName(d) {
            if (d && d.runtime_config && d.runtime_config.eviction_policy) return d.runtime_config.eviction_policy.toLowerCase();
            if (d && d.eviction_queues && d.eviction_queues.live_policy) return d.eviction_queues.live_policy.toLowerCase();
            if (latestServerState && latestServerState.storage && latestServerState.storage.eviction_policy) {
                return latestServerState.storage.eviction_policy.toLowerCase();
            }
            return 'scored';
        }

        function getActiveBackendName(d) {
            if (d && d.runtime_config && d.runtime_config.effective_backend) return d.runtime_config.effective_backend.toLowerCase();
            if (latestServerState && latestServerState.storage && latestServerState.storage.effective_backend) {
                return latestServerState.storage.effective_backend.toLowerCase();
            }
            if (latestServerState && latestServerState.storage_backend) return latestServerState.storage_backend.toLowerCase();
            return 'disk';
        }

        function getSimDefaultWeights(d, simTier) {
            const rc = (d && d.runtime_config) || {};
            const useS3 = simTier === 's3' || simTier === 'hybrid';
            const src = useS3 ? rc.s3_weights : rc.l1_weights;
            if (src && typeof src === 'object') {
                const out = Object.assign({}, src);
                if (simTier === 'hybrid') {
                    const l1 = (rc.l1_weights && typeof rc.l1_weights === 'object') ? rc.l1_weights : {};
                    out.l1_size_share_penalty_weight = l1.l1_size_share_penalty_weight != null ? l1.l1_size_share_penalty_weight : 7;
                    out.l1_movie_admission_penalty = l1.l1_movie_admission_penalty != null ? l1.l1_movie_admission_penalty : 14;
                    out.l1_admission_margin = l1.l1_admission_margin != null ? l1.l1_admission_margin : 5;
                }
                return out;
            }
            return useS3 ? {
                hot_window_hours: 2, recency_half_life_hours: 48, unwatched_prehydrate_grace_hours: 72,
                trailing_ahead_bonus: 26, behind_frontier_penalty: 6, abandon_penalty: 16,
                play_equivalents_weight: 26, spaced_hits_weight: 24, reentry_weight: 20, size_penalty_weight: 2,
                l1_size_share_penalty_weight: 7, l1_movie_admission_penalty: 14, l1_admission_margin: 5,
            } : {
                hot_window_hours: 1.5, recency_half_life_hours: 3, unwatched_prehydrate_grace_hours: 6,
                trailing_ahead_bonus: 26, behind_frontier_penalty: 18, abandon_penalty: 18,
                play_equivalents_weight: 26, spaced_hits_weight: 24, reentry_weight: 20, size_penalty_weight: 2.5,
                l1_size_share_penalty_weight: 7, l1_movie_admission_penalty: 14, l1_admission_margin: 5,
            };
        }

        function formatSimIdleHint(val) {
            const h = parseFloat(val);
            if (!Number.isFinite(h) || h <= 0) return '· No TTL';
            const label = (formatTTLShort(h * 3600) || `${h}h`).replace(/\s*TTL$/i, '');
            return `· ${label}`;
        }

        function ensureSimDefaults(d) {
            const st = (latestServerState && latestServerState.storage) || {};
            const backend = getActiveBackendName(d);
            if (!ratioModalState.sim.tier) {
                ratioModalState.sim.tier = (backend === 'hybrid' || backend === 's3' || backend === 'disk') ? backend : (st.s3_enabled ? 'hybrid' : 'disk');
            }
            if (ratioModalState.sim.l1GB === '') {
                const l1Bytes = st.cache_max_bytes || ((d && d.runtime_config && d.runtime_config.l1_configured_cap_bytes) || 0);
                ratioModalState.sim.l1GB = l1Bytes > 0 ? String(Math.max(1, Math.round(l1Bytes / (1024 * 1024 * 1024)))) : (st.cache_enabled ? '30' : '');
            }
            if (ratioModalState.sim.s3GB === '') {
                const s3Bytes = st.s3_max_bytes || ((d && d.runtime_config && d.runtime_config.s3_configured_cap_bytes) || 0);
                ratioModalState.sim.s3GB = s3Bytes > 0 ? String(Math.max(1, Math.round(s3Bytes / (1024 * 1024 * 1024)))) : (st.s3_enabled ? '1024' : '');
            }
            if (ratioModalState.sim.idleHours === null) {
                const liveIdleSecs = (d && d.runtime_config && typeof d.runtime_config.max_idle_age_seconds === 'number')
                    ? d.runtime_config.max_idle_age_seconds
                    : ((st && typeof st.cache_max_idle_age_seconds === 'number') ? st.cache_max_idle_age_seconds : -1);
                if (liveIdleSecs > 0) {
                    ratioModalState.sim.idleHours = String(Math.round((liveIdleSecs / 3600) * 100) / 100);
                } else if (liveIdleSecs === 0) {
                    ratioModalState.sim.idleHours = '0';
                }
            }
            if (!ratioModalState.sim.weights) {
                ratioModalState.sim.weights = getSimDefaultWeights(d, ratioModalState.sim.tier);
            }
        }

        function fmtRatioVal(ratio, dl, sv) {
            if (dl > 0) return `${(ratio || (sv / dl)).toFixed(2)}×`;
            if (sv > 0) return '∞×';
            return '--';
        }

        function fmtTimeAgo(unixTs) {
            if (!unixTs || unixTs <= 0) return '--';
            const delta = Math.max(0, Math.floor(Date.now() / 1000 - unixTs));
            if (delta < 60) return `${delta}s ago`;
            if (delta < 3600) return `${Math.floor(delta / 60)}m ago`;
            if (delta < 86400) return `${(delta / 3600).toFixed(1)}h ago`;
            return `${(delta / 86400).toFixed(1)}d ago`;
        }

        function fmtSignedPct(val, digits = 2) {
            const n = Number(val || 0);
            if (Math.abs(n) < 0.005) return `0.${'0'.repeat(digits)}%`;
            return `${n > 0 ? '+' : ''}${n.toFixed(digits)}%`;
        }

        function fmtSignedInt(val) {
            const n = Math.round(Number(val || 0));
            return `${n > 0 ? '+' : ''}${n}`;
        }

        function fmtSignedBytes(bytes) {
            const n = Number(bytes || 0);
            if (n === 0) return '0 B';
            return `${n > 0 ? '+' : '−'}${formatBytes(Math.abs(n))}`;
        }

        function renderDistBars(entries, totalBytes, colorVar = 'var(--cyan)', orderKeys = null) {
            const map = entries || {};
            const keys = orderKeys ? orderKeys.filter(k => map[k] && map[k].count > 0) : Object.keys(map).sort((a, b) => (map[b].bytes || 0) - (map[a].bytes || 0));
            if (keys.length === 0) {
                return '<div style="font-size:0.72rem;color:var(--dim);font-family:var(--mono);">No tracked items in filter</div>';
            }
            const denom = totalBytes > 0 ? totalBytes : keys.reduce((acc, k) => acc + (map[k].bytes || 0), 0);
            return '<div class="dist-list">' + keys.map(k => {
                const b = map[k];
                const pct = denom > 0 ? Math.min(100, ((b.bytes || 0) / denom) * 100) : 0;
                const hitSuffix = b.avg_hits > 0 ? ` · ${Number(b.avg_hits).toFixed(1)} hits/item` : '';
                return `
                    <div class="dist-row">
                        <span style="color:var(--text);">${escapeHtmlStr(k)}</span>
                        <div class="dist-bar-track"><div class="dist-bar-fill" style="width:${pct.toFixed(1)}%;background:${colorVar};"></div></div>
                        <span class="dist-val">${b.count} (${pct.toFixed(0)}%)${escapeHtmlStr(hitSuffix)}</span>
                    </div>
                `;
            }).join('') + '</div>';
        }

        async function adminFetch(url, options = {}) {
            const buildInit = (token) => {
                const headers = new Headers(options.headers || {});
                if (token) {
                    headers.set('X-Admin-Token', token);
                }
                return Object.assign({}, options, { headers });
            };
            let token = '';
            try { token = sessionStorage.getItem('skimmarr_admin_token') || ''; } catch (_) {}
            let resp = await fetch(url, buildInit(token));
            if (resp.status === 401) {
                const entered = window.prompt('Skimmarr ADMIN_TOKEN required:');
                if (entered && entered.trim()) {
                    const clean = entered.trim();
                    try { sessionStorage.setItem('skimmarr_admin_token', clean); } catch (_) {}
                    resp = await fetch(url, buildInit(clean));
                    if (resp.status === 401) {
                        try { sessionStorage.removeItem('skimmarr_admin_token'); } catch (_) {}
                    }
                }
            }
            return resp;
        }

        function getViewerTimezone() {
            try {
                const tz = Intl.DateTimeFormat().resolvedOptions().timeZone;
                return typeof tz === 'string' ? tz.trim() : '';
            } catch (_) {
                return '';
            }
        }

        function formatLocalISODate(isoStr) {
            const dt = new Date(isoStr);
            if (!Number.isFinite(dt.getTime())) {
                return String(isoStr || '').slice(0, 10);
            }
            const y = dt.getFullYear();
            const m = String(dt.getMonth() + 1).padStart(2, '0');
            const d = String(dt.getDate()).padStart(2, '0');
            return `${y}-${m}-${d}`;
        }

        async function fetchCacheAnalytics(tier, force = false) {
            const t = tier || ratioModalState.compTier || 'all';
            const lim = ratioModalState.queueLimit || 50;
            const tz = getViewerTimezone();
            const ck = analyticsCacheKey(t, lim);
            const cached = ratioModalState.cache[ck];
            if (!force && cached && (Date.now() - cached.fetchedAt) < RATIO_ANALYTICS_TTL_MS) {
                return cached.data;
            }
            if (ratioModalState.loading[ck]) return null;
            ratioModalState.loading[ck] = true;
            ratioModalState.error[ck] = '';
            updateRatioAnalyticsStatus();
            try {
                const tzQuery = tz ? `&tz=${encodeURIComponent(tz)}` : '';
                const resp = await adminFetch(`/api/cache/analytics?tier=${encodeURIComponent(t)}&queue_limit=${encodeURIComponent(lim)}${tzQuery}`);
                if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                const data = await resp.json();
                ratioModalState.cache[ck] = { fetchedAt: Date.now(), data };
                ratioModalState.error[ck] = '';
                return data;
            } catch (err) {
                ratioModalState.error[ck] = String(err && err.message ? err.message : err);
                return null;
            } finally {
                ratioModalState.loading[ck] = false;
                if (activeModal && activeModal.type === 'ratio') {
                    renderRatioAnalyticsPanels();
                }
            }
        }

        async function runCacheSimulation(useCustomWeights = false) {
            if (ratioModalState.sim.loading) return;
            const d = getLatestAnalyticsData();
            ensureSimDefaults(d);
            const sim = ratioModalState.sim;
            sim.loading = true;
            sim.error = '';
            renderRatioPolicyVerdict(d);
            renderRatioSimulatorTab(d);
            try {
                const body = { policy: 'scored', tier: sim.tier || 'hybrid' };
                const l1GB = parseFloat(sim.l1GB);
                const s3GB = parseFloat(sim.s3GB);
                if (body.tier === 's3') {
                    if (s3GB > 0) body.capacity_bytes = Math.round(s3GB * 1024 * 1024 * 1024);
                } else {
                    if (l1GB > 0) body.capacity_bytes = Math.round(l1GB * 1024 * 1024 * 1024);
                    if (body.tier === 'hybrid' && s3GB > 0) body.s3_capacity_bytes = Math.round(s3GB * 1024 * 1024 * 1024);
                }
                const idleH = parseFloat(sim.idleHours);
                if (Number.isFinite(idleH) && idleH > 0) {
                    body.max_idle_hours = idleH;
                }
                if (useCustomWeights && sim.weights) {
                    body.weights = Object.assign({}, sim.weights);
                }
                const resp = await adminFetch('/api/cache/simulate', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(body),
                });
                if (!resp.ok) throw new Error(`HTTP ${resp.status}: ${await resp.text()}`);
                sim.data = await resp.json();
                sim.error = '';
            } catch (err) {
                sim.error = String(err && err.message ? err.message : err);
            } finally {
                sim.loading = false;
                if (activeModal && activeModal.type === 'ratio') {
                    const curD = getLatestAnalyticsData();
                    renderRatioPolicyVerdict(curD);
                    renderRatioAdvisor(curD);
                    renderRatioSimulatorTab(curD);
                }
            }
        }

        async function runCapacitySweep() {
            if (ratioModalState.sweep.loading) return;
            const d = getLatestAnalyticsData();
            ensureSimDefaults(d);
            const sim = ratioModalState.sim;
            const sw = ratioModalState.sweep;
            sw.loading = true;
            sw.error = '';
            renderRatioSimulatorTab(d);
            try {
                const body = { tier: sim.tier || 'hybrid' };
                const l1GB = parseFloat(sim.l1GB);
                const s3GB = parseFloat(sim.s3GB);
                if (l1GB > 0 && body.tier !== 's3') body.l1_base_bytes = Math.round(l1GB * 1024 * 1024 * 1024);
                if (s3GB > 0 && body.tier !== 'disk') body.s3_base_bytes = Math.round(s3GB * 1024 * 1024 * 1024);
                const idleH = parseFloat(sim.idleHours);
                if (Number.isFinite(idleH) && idleH > 0) {
                    body.max_idle_hours = idleH;
                }
                if (sim.preset !== 'defaults' && sim.weights) {
                    body.weights = Object.assign({}, sim.weights);
                }
                const resp = await adminFetch('/api/cache/simulate/sweep', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(body),
                });
                if (!resp.ok) throw new Error(`HTTP ${resp.status}: ${await resp.text()}`);
                sw.data = await resp.json();
                sw.error = '';
            } catch (err) {
                sw.error = String(err && err.message ? err.message : err);
            } finally {
                sw.loading = false;
                if (activeModal && activeModal.type === 'ratio') {
                    const curD = getLatestAnalyticsData();
                    renderRatioAdvisor(curD);
                    renderRatioSimulatorTab(curD);
                }
            }
        }

        function updateRatioPolicyHeader(d) {
            const polPill = document.getElementById('ratio-policy-pill');
            const topoPill = document.getElementById('ratio-topo-pill');
            const pol = getActivePolicyName(d);
            const backend = getActiveBackendName(d);
            if (polPill) {
                setTextIfChanged(polPill, pol === 'lru' ? 'Policy: LRU' : 'Policy: SCORED v2');
                setClassIfChanged(polPill, pol === 'lru' ? 'pill pill-amber' : 'pill pill-green');
            }
            if (topoPill) {
                const label = backend === 'hybrid' ? 'Hybrid · L1 → S3' : (backend === 's3' ? 'L2 S3 Only' : 'L1 Disk');
                const cls = backend === 'hybrid' ? 'pill pill-s3' : (backend === 's3' ? 'pill pill-s3-dark' : 'pill pill-cyan');
                setTextIfChanged(topoPill, label);
                setClassIfChanged(topoPill, cls);
            }
        }

        function updateRatioAnalyticsStatus() {
            const statusEl = document.getElementById('ratio-analytics-status');
            if (!statusEl) return;
            const ck = analyticsCacheKey(ratioModalState.compTier, ratioModalState.queueLimit);
            const cur = getLatestAnalyticsData(ratioModalState.compTier);
            if (ratioModalState.loading[ck]) {
                setTextIfChanged(statusEl, 'Loading lifecycle analytics…');
            } else if (ratioModalState.error[ck]) {
                setTextIfChanged(statusEl, `Analytics error: ${ratioModalState.error[ck]}`);
            } else if (cur && cur.tracking_since) {
                setTextIfChanged(statusEl, `Since ${formatLocalISODate(cur.tracking_since)}`);
            } else {
                setTextIfChanged(statusEl, 'No data yet');
            }
        }

        function switchRatioTab(tabName, moveFocus = false) {
            ratioModalState.tab = tabName;
            const tabs = document.querySelectorAll('#ratio-modal-shell [role="tab"]');
            tabs.forEach(tab => {
                const selected = tab.dataset.ratioTab === tabName;
                tab.setAttribute('aria-selected', selected ? 'true' : 'false');
                tab.setAttribute('tabindex', selected ? '0' : '-1');
                if (selected) {
                    tab.scrollIntoView({ block: 'nearest', inline: 'nearest' });
                    if (moveFocus) tab.focus();
                }
            });
            ['overview', 'queues', 'composition', 'simulator'].forEach(name => {
                const panel = document.getElementById(`ratio-panel-${name}`);
                if (!panel) return;
                if (name === tabName) {
                    panel.removeAttribute('hidden');
                    panel.setAttribute('tabindex', '0');
                } else {
                    panel.setAttribute('hidden', '');
                    panel.removeAttribute('tabindex');
                }
            });
            if (tabName === 'overview' && latestServerState) {
                updateRatioLivePanels(latestServerState.storage || {});
            }
            if (tabName === 'simulator') {
                renderRatioSimulatorTab(getLatestAnalyticsData());
            }
        }

        function updateRatioLivePanels(st) {
            const rs = computeRatioStats(st);
            const ratio = rs.dl > 0 ? (rs.sv / rs.dl) : (st.cache_ratio || 0);
            const ratioStr = fmtRatioVal(ratio, rs.dl, rs.sv);
            const diskSrcLabel = st.cache_is_remote ? 'NAS Cache (L1)' : 'Local Disk (L1)';
            setTextIfChanged(dialogTitle, `Cache Ratio · ${ratioStr}`);
            updateRatioPolicyHeader(getLatestAnalyticsData());

            const svTop = document.getElementById('ratio-live-sv-top');
            const dlTop = document.getElementById('ratio-live-dl-top');
            if (svTop) setTextIfChanged(svTop, `Served Out · ${formatBytes(rs.sv)}`);
            if (dlTop) setTextIfChanged(dlTop, `Origin In · ${formatBytes(rs.dl)}`);

            const bDisk = document.getElementById('modal-ratio-bar-disk');
            const bS3 = document.getElementById('modal-ratio-bar-s3');
            const bOrig = document.getElementById('modal-ratio-bar-origin');
            if (bDisk) { bDisk.style.width = `${rs.diskW.toFixed(1)}%`; bDisk.title = `Served from Disk · ${formatBytes(rs.sDisk)} (${rs.dP}%)`; }
            if (bS3) { bS3.style.width = `${rs.s3W.toFixed(1)}%`; bS3.title = `Served from S3 · ${formatBytes(rs.sS3)} (${rs.sP}%)`; }
            if (bOrig) { bOrig.style.width = `${rs.origW.toFixed(1)}%`; bOrig.title = `Fetched from Origin · ${formatBytes(rs.dl)} (${rs.oP}%)`; }

            const mLblDisk = document.getElementById('modal-ratio-lbl-disk');
            const mLblS3 = document.getElementById('modal-ratio-lbl-s3');
            const mLblOrig = document.getElementById('modal-ratio-lbl-orig');
            if (mLblDisk) setTextIfChanged(mLblDisk, `Disk ${rs.dP}%`);
            if (mLblS3) setTextIfChanged(mLblS3, `S3 ${rs.sP}%`);
            if (mLblOrig) setTextIfChanged(mLblOrig, `Orig ${rs.oP}%`);

            const svVal = document.getElementById('ratio-live-sv');
            const hitPctEl = document.getElementById('ratio-live-hit-pct');
            const dlVal = document.getElementById('ratio-live-dl');
            const multVal = document.getElementById('ratio-live-mult');
            if (svVal) setTextIfChanged(svVal, formatBytes(rs.sv));
            if (hitPctEl) setTextIfChanged(hitPctEl, `Hit ratio ${(st.cache_hit_ratio_pct || 0).toFixed(1)}%`);
            if (dlVal) setTextIfChanged(dlVal, formatBytes(rs.dl));
            if (multVal) setTextIfChanged(multVal, ratioStr);

            const diskLblEl = document.getElementById('ratio-live-disk-lbl');
            const diskRow = document.getElementById('ratio-live-disk-row');
            const s3Row = document.getElementById('ratio-live-s3-row');
            const origRow = document.getElementById('ratio-live-orig-row');
            if (diskLblEl) setTextIfChanged(diskLblEl, `Served from ${diskSrcLabel}`);
            if (diskRow) setHtmlIfChanged(diskRow, `${formatBytes(rs.sDisk)} <span class="num-slot num-paren-pct">(${rs.dP}%)</span>`);
            if (s3Row) setHtmlIfChanged(s3Row, `${formatBytes(rs.sS3)} <span class="num-slot num-paren-pct">(${rs.sP}%)</span>`);
            if (origRow) setHtmlIfChanged(origRow, `${formatBytes(rs.dl)} <span class="num-slot num-paren-pct">(${rs.oP}%)</span>`);

            const demRow = document.getElementById('ratio-live-demote');
            const evCapRow = document.getElementById('ratio-live-evict-cap');
            const evTtlRow = document.getElementById('ratio-live-evict-ttl');
            if (demRow) setTextIfChanged(demRow, `${st.demoted_disk_to_s3 || 0} objects (${formatBytes(st.demoted_disk_to_s3_bytes || 0)})`);
            if (evCapRow) setTextIfChanged(evCapRow, `${st.evicted_capacity || 0} objects (${formatBytes(st.evicted_capacity_bytes || 0)})`);
            if (evTtlRow) setTextIfChanged(evTtlRow, `${st.evicted_ttl || 0} objects (${formatBytes(st.evicted_ttl_bytes || 0)})`);

            const modalRatioLabels = document.getElementById('modal-ratio-labels');
            const ratioSpecs = [];
            if (st.cache_enabled && mLblDisk) { mLblDisk.style.display = ''; ratioSpecs.push({ el: mLblDisk, visible: true }); }
            else if (mLblDisk) mLblDisk.style.display = 'none';
            if (st.s3_enabled && mLblS3) { mLblS3.style.display = ''; ratioSpecs.push({ el: mLblS3, visible: true }); }
            else if (mLblS3) mLblS3.style.display = 'none';
            if (mLblOrig) ratioSpecs.push({ el: mLblOrig, visible: true });

            if (ratioSpecs.length === 1) {
                ratioSpecs[0].anchorPct = 100;
                ratioSpecs[0].align = 'right';
            } else if (ratioSpecs.length === 2) {
                ratioSpecs[0].anchorPct = 0;
                ratioSpecs[0].align = 'left';
                ratioSpecs[1].anchorPct = 100;
                ratioSpecs[1].align = 'right';
            } else if (ratioSpecs.length >= 3) {
                ratioSpecs[0].anchorPct = 0;
                ratioSpecs[0].align = 'left';
                ratioSpecs[1].anchorPct = rs.totalShare > 0 ? (rs.diskW + rs.s3W / 2) : 50;
                ratioSpecs[1].align = 'center';
                ratioSpecs[2].anchorPct = 100;
                ratioSpecs[2].align = 'right';
            }
            if (modalRatioLabels && ratioSpecs.length > 0 && ratioModalState.tab === 'overview') {
                layoutBarLabels(modalRatioLabels, ratioSpecs, 8);
            }
        }

        function renderDailyTrendHtml(series) {
            const rows = Array.isArray(series) ? series.filter(r => r && r.date) : [];
            if (rows.length < 2) {
                return `<div class="sub-box" style="font-family:var(--mono);font-size:0.7rem;color:var(--dim);">Daily ratio trend builds after 2+ days of tracking (${rows.length} day recorded).</div>`;
            }
            const ratios = rows.map(r => (r.bytes_downloaded > 0 ? ((r.bytes_served_disk || 0) + (r.bytes_served_s3 || 0)) / r.bytes_downloaded : 0));
            const maxVal = Math.max(1.25, ...ratios);
            const refBottomPct = Math.min(92, Math.max(8, (1.0 / maxVal) * 100));
            const bars = rows.map((r, i) => {
                const ratio = ratios[i];
                const hPct = maxVal > 0 ? Math.min(100, Math.max(2, (ratio / maxVal) * 100)) : 2;
                const col = ratio >= 1.0 ? 'var(--emerald)' : (ratio >= 0.75 ? 'var(--cyan)' : 'var(--amber)');
                const sv = (r.bytes_served_disk || 0) + (r.bytes_served_s3 || 0);
                const tip = `${r.date} · ${ratio.toFixed(2)}× · ${formatBytes(sv)} served / ${formatBytes(r.bytes_downloaded)} origin · ${r.commits || 0} commits · ${r.remisses || 0} re-misses`;
                return `<div class="daily-bar-col" title="${escapeHtmlStr(tip)}"><div class="daily-bar-fill" style="height:${hPct.toFixed(1)}%;background:${col};"></div></div>`;
            }).join('');
            return `
                <div class="sub-box" style="gap:6px;">
                    <div class="sec-lbl" style="margin-bottom:0;"><span>Daily Ratio Trend (${rows.length}d)</span><span>Green &ge; 1.0×</span></div>
                    <div class="daily-trend-wrap">
                        <div class="daily-trend-chart">
                            <div class="daily-ref-line" style="bottom:${refBottomPct.toFixed(1)}%;"><span class="daily-ref-label">1.0×</span></div>
                            ${bars}
                        </div>
                        <div class="daily-trend-axis">
                            <span>${escapeHtmlStr(rows[0].date)}</span>
                            <span>Peak ${Math.max(...ratios).toFixed(2)}×</span>
                            <span>${escapeHtmlStr(rows[rows.length - 1].date)}</span>
                        </div>
                    </div>
                </div>
            `;
        }

        function renderRatioPolicyVerdict(d) {
            const host = document.getElementById('ratio-policy-verdict');
            if (!host) return;
            const pol = getActivePolicyName(d);
            const isScored = pol !== 'lru';
            const altName = isScored ? 'LRU Baseline' : 'Scored v2';
            const sim = ratioModalState.sim;
            let bodyHtml = '';
            if (sim.loading) {
                bodyHtml = `<div style="font-family:var(--mono);font-size:0.72rem;color:var(--muted);">Replaying cache_events.jsonl (${escapeHtmlStr(sim.tier || 'hybrid')})…</div>`;
            } else if (sim.error) {
                bodyHtml = `<div style="font-family:var(--mono);font-size:0.72rem;color:var(--red);">Simulation failed: ${escapeHtmlStr(sim.error)}</div>`;
            } else if (sim.data) {
                const res = sim.data;
                const dl = res.delta || {};
                const lru = res.baseline_lru || {};
                const sc = res.simulated || {};
                const l1HitDelta = (sc.l1_cache_hits || 0) - (lru.l1_cache_hits || 0);
                const l1BytesDelta = (sc.l1_bytes_served || 0) - (lru.l1_bytes_served || 0);
                const bhrClass = (dl.byte_hit_ratio_pct_delta || 0) > 0.01 ? 'delta-pos' : ((dl.byte_hit_ratio_pct_delta || 0) < -0.01 ? 'delta-neg' : 'delta-flat');
                const origClass = (dl.origin_bytes_saved_delta || 0) > 0 ? 'delta-pos' : ((dl.origin_bytes_saved_delta || 0) < 0 ? 'delta-neg' : 'delta-flat');
                const l1Class = l1HitDelta > 0 ? 'delta-pos' : (l1HitDelta < 0 ? 'delta-neg' : 'delta-flat');
                const evClass = (dl.evictions_delta || 0) < 0 ? 'delta-pos' : ((dl.evictions_delta || 0) > 0 ? 'delta-neg' : 'delta-flat');
                bodyHtml = `
                    <div class="window-grid">
                        <div class="stat-box"><span class="stat-k">Byte Hit Delta</span><span class="stat-v ${bhrClass}">${fmtSignedPct(dl.byte_hit_ratio_pct_delta)}</span><span class="stat-s">${(sc.byte_hit_ratio_pct || 0).toFixed(2)}% vs ${(lru.byte_hit_ratio_pct || 0).toFixed(2)}%</span></div>
                        <div class="stat-box"><span class="stat-k">Origin Saved</span><span class="stat-v ${origClass}">${fmtSignedBytes(dl.origin_bytes_saved_delta)}</span><span class="stat-s">${res.events_scanned || 0} events · ${(res.trace_span_hours || 0).toFixed(1)}h</span></div>
                        <div class="stat-box"><span class="stat-k">L1 Hit Shift</span><span class="stat-v ${l1Class}">${res.tier === 'hybrid' ? `${fmtSignedInt(l1HitDelta)} hits` : `${fmtSignedInt((sc.cache_hits || 0) - (lru.cache_hits || 0))} hits`}</span><span class="stat-s">${res.tier === 'hybrid' ? `${fmtSignedBytes(l1BytesDelta)} off S3` : escapeHtmlStr(res.tier.toUpperCase())}</span></div>
                        <div class="stat-box"><span class="stat-k">Evicts / Regrets</span><span class="stat-v ${evClass}">${fmtSignedInt(dl.evictions_delta)} / ${fmtSignedInt(dl.remisses_delta)}</span><span class="stat-s">Scored v2 vs LRU</span></div>
                    </div>
                    ${res.low_data_warning ? `<div style="font-size:0.68rem;color:var(--amber);font-family:var(--mono);">${escapeHtmlStr(res.low_data_warning)}</div>` : ''}
                `;
            } else {
                bodyHtml = `<div style="font-size:0.72rem;color:var(--muted);">Run an on-demand trace replay against <span style="font-family:var(--mono);color:var(--text);">cache_events.jsonl</span> to measure ${isScored ? 'how much Scored v2 outperforms' : 'how Scored v2 compares to'} ${altName} on your real workload.</div>`;
            }
            host.innerHTML = `
                <div class="sub-box" style="gap:8px;">
                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
                        <div style="display:flex;align-items:center;gap:7px;">
                            <span class="sec-lbl" style="margin-bottom:0;">Active Policy vs. ${altName}</span>
                            <span class="pill ${isScored ? 'pill-green' : 'pill-amber'}">${isScored ? 'SCORED v2 LIVE' : 'LRU LIVE'}</span>
                        </div>
                        <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
                            <button type="button" class="btn-action primary" style="padding:4px 9px;font-size:0.68rem;" data-sim-action="run-compare" ${sim.loading ? 'disabled' : ''}>${sim.data ? 'Re-run Compare' : `Compare vs. ${altName}`}</button>
                            <button type="button" class="btn-action" style="padding:4px 9px;font-size:0.68rem;" data-ratio-jump="simulator">Open Simulator →</button>
                        </div>
                    </div>
                    ${bodyHtml}
                </div>
            `;
        }

        function buildAdvisorInsights(d) {
            const insights = [];
            const lc = (d && d.lifecycle) || {};
            const rem = (d && d.remiss) || {};
            const age = lc.age_at_eviction || {};
            const l1Dem = lc.l1_demotion || {};
            const pre = lc.prehydration_roi || {};
            const comp = (d && d.live_composition) || {};
            const cov = comp.metadata_coverage || {};
            const pol = getActivePolicyName(d);
            const backend = getActiveBackendName(d);

            // 1. Policy mode
            if (pol === 'lru') {
                const simNote = ratioModalState.sim.data
                    ? ` On your trace, Scored v2 changed Byte Hit Ratio by ${fmtSignedPct(ratioModalState.sim.data.delta?.byte_hit_ratio_pct_delta)}.`
                    : ' Run the simulator to quantify expected gains on your workload.';
                insights.push({
                    level: 'warn',
                    title: 'Running legacy LRU policy',
                    desc: `Live eviction is set to LRU instead of Unified v2 scoring.${simNote}`,
                    action: 'Open Simulator →',
                    jump: 'simulator',
                });
            } else if (ratioModalState.sim.data) {
                const dl = ratioModalState.sim.data.delta || {};
                const l1Gain = (ratioModalState.sim.data.simulated?.l1_cache_hits || 0) - (ratioModalState.sim.data.baseline_lru?.l1_cache_hits || 0);
                insights.push({
                    level: 'good',
                    title: 'Scored v2 verified on trace',
                    desc: `Delta vs LRU: ${fmtSignedPct(dl.byte_hit_ratio_pct_delta)} byte hit ratio, ${fmtSignedBytes(dl.origin_bytes_saved_delta)} origin saved${ratioModalState.sim.data.tier === 'hybrid' ? `, ${fmtSignedInt(l1Gain)} L1 hits` : ''}.`,
                    action: 'Tune Weights →',
                    jump: 'simulator',
                });
            }

            // 2. S3 capacity pressure & regret
            const rem7d = rem.count_7d || 0;
            const p50h = age.p50_hours || 0;
            const s3Sweep = ratioModalState.sweep.data && Array.isArray(ratioModalState.sweep.data.s3_sweep) ? ratioModalState.sweep.data.s3_sweep : [];
            if (rem7d > 0 || (p50h > 0 && p50h < 168 && backend !== 'disk')) {
                let sweepHint = '';
                const curIdx = s3Sweep.findIndex(p => p.is_current);
                if (curIdx >= 0 && curIdx + 1 < s3Sweep.length) {
                    const curP = s3Sweep[curIdx];
                    const nextP = s3Sweep[curIdx + 1];
                    const regDelta = (curP.scored?.remisses || 0) - (nextP.scored?.remisses || 0);
                    const origSaved = (curP.scored?.bytes_downloaded || 0) - (nextP.scored?.bytes_downloaded || 0);
                    sweepHint = ` Sweep: ${nextP.label} avoids ${Math.max(0, regDelta)} re-miss(es) (${formatBytes(Math.max(0, origSaved))} origin saved).`;
                }
                insights.push({
                    level: rem7d >= 10 ? 'warn' : 'tip',
                    title: `S3 churn & regret (${rem7d} re-misses in 7d)`,
                    desc: `Median eviction age is ${p50h.toFixed(1)}h (${(p50h / 24).toFixed(1)}d).${sweepHint || ' Run a capacity sweep to see what the next S3 size tier saves.'}`,
                    action: s3Sweep.length > 0 ? 'View Sweep →' : 'Test S3 Upgrade →',
                    simAction: s3Sweep.length > 0 ? '' : 'run-sweep-jump',
                    jump: s3Sweep.length > 0 ? 'simulator' : '',
                });
            }

            // 3. L1 demotion usefulness
            const l1Total = (l1Dem.with_hit?.count || 0) + (l1Dem.without_hit?.count || 0);
            if (l1Total >= 10) {
                const hr = l1Dem.hit_rate_pct || 0;
                const preHR = l1Dem.by_origin?.prehydrate?.hit_rate_pct;
                const preNote = preHR !== undefined ? ` (prehydrates ${preHR.toFixed(1)}%)` : '';
                insights.push({
                    level: hr >= 50 ? 'good' : 'tip',
                    title: `L1 demotion hit rate: ${hr.toFixed(1)}%${preNote}`,
                    desc: hr >= 50
                        ? `${l1Dem.with_hit?.count || 0}/${l1Total} demoted items served at least one hit from L1 before spilling to S3.`
                        : `Over half of demoted items passed through L1 without a hit (${l1Dem.without_hit?.count || 0}/${l1Total}). Test a larger L1 cap in the sweep.`,
                    action: hr >= 50 ? '' : 'Test L1 Scaling →',
                    simAction: hr >= 50 ? '' : 'run-sweep-jump',
                });
            }

            // 4. Prehydration ROI
            const preEvTotal = (pre.evicted_watched_count || 0) + (pre.evicted_unwatched_count || 0);
            if (preEvTotal >= 5) {
                const wr = pre.watched_rate_pct || 0;
                insights.push({
                    level: wr >= 80 ? 'good' : (wr >= 60 ? 'tip' : 'warn'),
                    title: `Prehydration ROI: ${wr.toFixed(1)}% watched`,
                    desc: `${pre.evicted_watched_count || 0} watched (${formatBytes(pre.evicted_watched_bytes)}) vs ${pre.evicted_unwatched_count || 0} unwatched (${formatBytes(pre.evicted_unwatched_bytes)}) evicted.`,
                });
            }

            // 5. Metadata coverage
            if ((cov.total || 0) > 0 && (cov.coverage_pct || 0) < 90) {
                insights.push({
                    level: 'tip',
                    title: `Metadata coverage at ${(cov.coverage_pct || 0).toFixed(1)}%`,
                    desc: `${cov.missing || 0} raw and ${cov.inferred || 0} inferred items score neutrally without full catalog metadata.`,
                    action: 'Enrich Metadata',
                    simAction: 'enrich',
                });
            }

            if (insights.length === 0) {
                insights.push({
                    level: 'good',
                    title: 'Collecting baseline telemetry',
                    desc: 'Continue normal playback to unlock capacity upgrade projections and L1/L2 churn insights.',
                });
            }
            return insights;
        }

        function renderRatioAdvisor(d) {
            const host = document.getElementById('ratio-advisor-host');
            if (!host) return;
            const items = buildAdvisorInsights(d);
            host.innerHTML = `
                <div>
                    <div class="sec-lbl">Tuning &amp; Upgrade Insights</div>
                    <div class="advisor-list">
                        ${items.map(it => `
                            <div class="advisor-item ${it.level}">
                                <div class="advisor-copy">
                                    <span class="advisor-title">${escapeHtmlStr(it.title)}</span>
                                    <span class="advisor-desc">${escapeHtmlStr(it.desc)}</span>
                                </div>
                                ${it.action ? `<button type="button" class="btn-action" style="padding:4px 9px;font-size:0.68rem;" ${it.simAction ? `data-sim-action="${it.simAction}"` : `data-ratio-jump="${it.jump}"`}>${escapeHtmlStr(it.action)}</button>` : ''}
                            </div>
                        `).join('')}
                    </div>
                </div>
            `;
        }

        function tagChipClass(tag) {
            const t = String(tag || '').toLowerCase();
            if (t.includes('band 1a') || t.includes('band 1b') || t.includes('band 1c') || t.includes('active')) return 'hot';
            if (t.includes('multi-watch') || t.includes('ghost') || t.includes('trailing') || t.includes('momentum') || t.includes('fresh')) return 'keep';
            if (t.includes('abandoned')) return 'bad';
            if (t.includes('behind') || t.includes('on s3') || t.includes('paused') || t.includes('grace')) return 'warn';
            return '';
        }

        function renderQueueSectionHtml(tierKey, titleLabel, qBlock, livePolicy, queueView, searchQuery) {
            if (!qBlock) {
                return `<div class="sub-box" style="font-size:0.74rem;color:var(--dim);font-family:var(--mono);">${escapeHtmlStr(titleLabel)}: not populated.</div>`;
            }
            const bc = qBlock.band_counts || {};
            const isScoredLive = (livePolicy || 'scored').toLowerCase() === 'scored';
            const rows = queueView === 'protected'
                ? (Array.isArray(qBlock.most_protected) ? qBlock.most_protected : [])
                : (isScoredLive
                    ? (Array.isArray(qBlock.scored_evict_first) ? qBlock.scored_evict_first : [])
                    : (Array.isArray(qBlock.lru_queue) ? qBlock.lru_queue : []));
            const qLower = (searchQuery || '').trim().toLowerCase();
            const ctxLabel = qBlock.context === 'l1_demote' ? 'L1 → S3 Demote Order' : (qBlock.context === 's3_evict' ? 'L2 S3 Eviction Order' : 'L1 Eviction Order');
            const viewLabel = queueView === 'protected' ? 'Most Protected Keepers' : (isScoredLive ? 'Next Out (Scored v2)' : 'Next Out (LRU)');
            const headers = isScoredLive || queueView === 'protected'
                ? '<th class="num-col">Scored #</th><th class="num-col">LRU #</th><th class="num-col">Δ</th><th>Item</th><th>Signals</th><th class="num-col">Size</th><th class="num-col">Comp</th><th class="num-col">Plays</th><th class="num-col">Idle</th><th class="num-col">Score</th>'
                : '<th class="num-col">LRU #</th><th class="num-col">Scored #</th><th class="num-col">Δ</th><th>Item</th><th>Signals</th><th class="num-col">Size</th><th class="num-col">Comp</th><th class="num-col">Plays</th><th class="num-col">Idle</th><th class="num-col">Score</th>';

            let visibleCount = 0;
            const bodyRows = rows.length === 0
                ? '<tr><td colspan="10" style="color:var(--dim);">No resident items in this tier</td></tr>'
                : rows.map(it => {
                    const tags = Array.isArray(it.reason_tags) ? it.reason_tags : [];
                    const searchText = `${it.title || ''} ${it.key || ''} ${tags.join(' ')}`.toLowerCase();
                    const hidden = qLower && !searchText.includes(qLower);
                    if (!hidden) visibleCount++;
                    const delta = (it.scored_rank || 0) - (it.lru_rank || 0);
                    const deltaStr = delta === 0 ? '0' : (delta > 0 ? `+${delta}` : `${delta}`);
                    const deltaCls = delta >= 3 ? 'delta-pos' : (delta <= -3 ? 'delta-neg' : 'delta-flat');
                    const rankColor = delta >= 3 ? 'var(--emerald)' : (delta <= -3 ? 'var(--amber)' : 'var(--muted)');
                    const rankCells = isScoredLive || queueView === 'protected'
                        ? `<td data-label="Scored #" class="num-col" style="color:${rankColor};">#${it.scored_rank}</td><td data-label="LRU #" class="num-col">#${it.lru_rank}</td>`
                        : `<td data-label="LRU #" class="num-col">#${it.lru_rank}</td><td data-label="Scored #" class="num-col" style="color:${rankColor};">#${it.scored_rank}</td>`;
                    const compStr = (it.max_completion_pct || 0) > 0 ? `${it.max_completion_pct.toFixed(0)}%` : '0%';
                    const playEqStr = (it.play_equivalents || 0) > 0 ? `${Number(it.play_equivalents).toFixed(1)}×` : `${it.access_count || 0}`;
                    const chipsHtml = tags.map(t => `<span class="tag-chip ${tagChipClass(t)}">${escapeHtmlStr(t)}</span>`).join('');
                    return `
                        <tr data-queue-row="${tierKey}" data-search="${escapeHtmlStr(searchText)}"${hidden ? ' hidden' : ''}>
                            ${rankCells}
                            <td data-label="Δ" class="num-col ${deltaCls}">${deltaStr}</td>
                            <td data-label="Item" title="${escapeHtmlStr(it.key)}">${escapeHtmlStr(it.title || it.key)}</td>
                            <td data-label="Signals"><div class="tag-chips">${chipsHtml}</div></td>
                            <td data-label="Size" class="num-col">${formatBytes(it.size)}</td>
                            <td data-label="Comp" class="num-col">${compStr}</td>
                            <td data-label="Plays" class="num-col" title="${it.access_count || 0} hits · ${it.distinct_viewers || 0} viewer(s) · ${it.spaced_hits || 0} spaced">${playEqStr}</td>
                            <td data-label="Idle" class="num-col">${(it.idle_hours || 0).toFixed(1)}h</td>
                            <td data-label="Score" class="num-col">${Number(it.score || 0).toFixed(1)}</td>
                        </tr>
                    `;
                }).join('');

            return `
                <div style="display:flex;flex-direction:column;gap:7px;">
                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
                        <div class="sec-lbl" style="margin-bottom:0;"><span>${escapeHtmlStr(titleLabel)} · ${escapeHtmlStr(ctxLabel)} · ${escapeHtmlStr(viewLabel)}</span></div>
                        <div class="band-pills">
                            <span class="pill pill-neutral" id="queue-count-${tierKey}">Showing ${qLower ? visibleCount : rows.length} / ${qBlock.total_pool || 0}</span>
                            ${bc.band_1a > 0 ? `<span class="pill pill-green">1A Active: ${bc.band_1a}</span>` : ''}
                            ${bc.band_1b > 0 ? `<span class="pill pill-cyan">1B Prehydrate: ${bc.band_1b}</span>` : ''}
                            ${bc.band_1c > 0 ? `<span class="pill pill-s3">1C Hot: ${bc.band_1c}</span>` : ''}
                            <span class="pill pill-amber">Cooling: ${bc.cooling || 0}</span>
                        </div>
                    </div>
                    <div class="table-wrapper" tabindex="0" role="region" aria-label="${escapeHtmlStr(titleLabel)} eviction queue">
                        <table class="analytics-table">
                            <thead><tr>${headers}</tr></thead>
                            <tbody>${bodyRows}</tbody>
                        </table>
                    </div>
                </div>
            `;
        }

        function applyQueueSearchFilter() {
            const q = (ratioModalState.queueSearch || '').trim().toLowerCase();
            ['disk', 's3'].forEach(tierKey => {
                const rows = document.querySelectorAll(`#ratio-panel-queues tr[data-queue-row="${tierKey}"]`);
                let visible = 0;
                rows.forEach(tr => {
                    const match = !q || (tr.dataset.search || '').includes(q);
                    tr.hidden = !match;
                    if (match) visible++;
                });
                const badge = document.getElementById(`queue-count-${tierKey}`);
                if (badge) {
                    const parts = badge.textContent.split('/');
                    const total = parts.length > 1 ? parts[1].trim() : rows.length;
                    setTextIfChanged(badge, `Showing ${visible} / ${total}`);
                }
            });
        }

        function renderSweepTableHtml(titleLabel, points, isS3Axis) {
            if (!Array.isArray(points) || points.length === 0) return '';
            const cur = points.find(p => p.is_current) || points[0];
            const curOrigin = (cur && cur.scored && cur.scored.bytes_downloaded) || 0;
            const curRem = (cur && cur.scored && cur.scored.remisses) || 0;
            const rows = points.map(p => {
                const sc = p.scored || {};
                const lru = p.lru || {};
                const savedVsCur = curOrigin - (sc.bytes_downloaded || 0);
                const remDelta = (sc.remisses || 0) - curRem;
                const savedCls = savedVsCur > 0 ? 'delta-pos' : (savedVsCur < 0 ? 'delta-neg' : 'delta-flat');
                const remCls = remDelta < 0 ? 'delta-pos' : (remDelta > 0 ? 'delta-neg' : 'delta-flat');
                return `
                    <tr class="${p.is_current ? 'sweep-cur-row' : ''}">
                        <td data-label="Capacity">${escapeHtmlStr(p.label)}${p.is_current ? ' <span class="tag-chip hot">CURRENT</span>' : ''}</td>
                        <td data-label="Scored BHR" class="num-col">${(sc.byte_hit_ratio_pct || 0).toFixed(2)}%</td>
                        <td data-label="LRU BHR" class="num-col">${(lru.byte_hit_ratio_pct || 0).toFixed(2)}%</td>
                        <td data-label="Origin DL" class="num-col">${formatBytes(sc.bytes_downloaded || 0)}</td>
                        <td data-label="vs. Current" class="num-col ${savedCls}">${p.is_current ? '—' : fmtSignedBytes(savedVsCur)}</td>
                        ${isS3Axis ? '' : `<td data-label="L1 Hits" class="num-col">${sc.l1_cache_hits ?? sc.cache_hits ?? 0}</td><td data-label="L1 Served" class="num-col">${formatBytes(sc.l1_bytes_served ?? sc.bytes_served_cache ?? 0)}</td>`}
                        <td data-label="Re-Misses" class="num-col ${remCls}">${sc.remisses || 0}${!p.is_current && remDelta !== 0 ? ` (${fmtSignedInt(remDelta)})` : ''}</td>
                        <td data-label="Evictions" class="num-col">${sc.evictions || 0}</td>
                    </tr>
                `;
            }).join('');
            return `
                <div style="display:flex;flex-direction:column;gap:6px;">
                    <div class="sec-lbl" style="margin-bottom:0;">${escapeHtmlStr(titleLabel)}</div>
                    <div class="table-wrapper" tabindex="0" role="region" aria-label="${escapeHtmlStr(titleLabel)}">
                        <table class="analytics-table">
                            <thead>
                                <tr>
                                    <th>Capacity</th>
                                    <th class="num-col">Scored BHR</th>
                                    <th class="num-col">LRU BHR</th>
                                    <th class="num-col">Origin DL</th>
                                    <th class="num-col">Origin Saved</th>
                                    ${isS3Axis ? '' : '<th class="num-col">L1 Hits</th><th class="num-col">L1 Served</th>'}
                                    <th class="num-col">Re-Misses</th>
                                    <th class="num-col">Evictions</th>
                                </tr>
                            </thead>
                            <tbody>${rows}</tbody>
                        </table>
                    </div>
                </div>
            `;
        }

        function renderRatioSimulatorTab(d) {
            const host = document.getElementById('ratio-simulator-body');
            if (!host) return;
            ensureSimDefaults(d);
            const sim = ratioModalState.sim;
            const sw = ratioModalState.sweep;
            const livePol = getActivePolicyName(d);
            const tier = sim.tier || 'hybrid';
            const showL1 = tier !== 's3';
            const showS3 = tier !== 'disk';

            let compareHtml = '';
            if (sim.loading) {
                compareHtml = `<div class="sub-box" style="color:var(--muted);font-family:var(--mono);font-size:0.74rem;">Running trace replay against cache_events.jsonl…</div>`;
            } else if (sim.error) {
                compareHtml = `<div class="sub-box" style="color:var(--red);font-family:var(--mono);font-size:0.74rem;">Simulation error: ${escapeHtmlStr(sim.error)}</div>`;
            } else if (sim.data) {
                const res = sim.data;
                const lru = res.baseline_lru || {};
                const sc = res.simulated || {};
                const dl = res.delta || {};
                const isHybrid = res.tier === 'hybrid';
                compareHtml = `
                    <div style="display:flex;flex-direction:column;gap:8px;">
                        <div class="sec-lbl" style="margin-bottom:0;"><span>Policy Comparison Matrix · ${escapeHtmlStr(res.tier.toUpperCase())}</span><span>${res.events_scanned || 0} events · ${(res.trace_span_hours || 0).toFixed(1)}h trace · ${res.max_idle_hours > 0 ? formatTTLShort(res.max_idle_hours * 3600) : 'No TTL'}</span></div>
                        ${res.low_data_warning ? `<div class="sub-box" style="color:var(--amber);font-family:var(--mono);font-size:0.72rem;">${escapeHtmlStr(res.low_data_warning)}</div>` : ''}
                        <div class="table-wrapper" tabindex="0" role="region" aria-label="Simulation policy comparison">
                            <table class="analytics-table">
                                <thead><tr><th>Metric</th><th class="num-col">Baseline LRU${livePol === 'lru' ? ' (Live)' : ''}</th><th class="num-col">Scored v2${livePol !== 'lru' ? ' (Live)' : ''}</th><th class="num-col">Delta (Scored − LRU)</th></tr></thead>
                                <tbody>
                                    <tr><td>Hit Rate</td><td class="num-col">${(lru.hit_rate_pct || 0).toFixed(2)}%</td><td class="num-col">${(sc.hit_rate_pct || 0).toFixed(2)}%</td><td class="num-col ${(dl.hit_rate_pct_delta || 0) > 0 ? 'delta-pos' : ((dl.hit_rate_pct_delta || 0) < 0 ? 'delta-neg' : 'delta-flat')}">${fmtSignedPct(dl.hit_rate_pct_delta)}</td></tr>
                                    <tr><td>Byte Hit Ratio</td><td class="num-col">${(lru.byte_hit_ratio_pct || 0).toFixed(2)}%</td><td class="num-col">${(sc.byte_hit_ratio_pct || 0).toFixed(2)}%</td><td class="num-col ${(dl.byte_hit_ratio_pct_delta || 0) > 0 ? 'delta-pos' : ((dl.byte_hit_ratio_pct_delta || 0) < 0 ? 'delta-neg' : 'delta-flat')}">${fmtSignedPct(dl.byte_hit_ratio_pct_delta)}</td></tr>
                                    <tr><td>Origin Downloaded</td><td class="num-col">${formatBytes(lru.bytes_downloaded || 0)}</td><td class="num-col">${formatBytes(sc.bytes_downloaded || 0)}</td><td class="num-col ${(dl.origin_bytes_saved_delta || 0) > 0 ? 'delta-pos' : ((dl.origin_bytes_saved_delta || 0) < 0 ? 'delta-neg' : 'delta-flat')}">${fmtSignedBytes(-(dl.origin_bytes_saved_delta || 0))}</td></tr>
                                    ${isHybrid ? `<tr><td>L1 Hits / Served</td><td class="num-col">${lru.l1_cache_hits || 0} (${formatBytes(lru.l1_bytes_served || 0)})</td><td class="num-col">${sc.l1_cache_hits || 0} (${formatBytes(sc.l1_bytes_served || 0)})</td><td class="num-col ${(sc.l1_cache_hits || 0) > (lru.l1_cache_hits || 0) ? 'delta-pos' : ((sc.l1_cache_hits || 0) < (lru.l1_cache_hits || 0) ? 'delta-neg' : 'delta-flat')}">${fmtSignedInt((sc.l1_cache_hits || 0) - (lru.l1_cache_hits || 0))} (${fmtSignedBytes((sc.l1_bytes_served || 0) - (lru.l1_bytes_served || 0))})</td></tr>` : ''}
                                    ${isHybrid ? `<tr><td>L2 S3 Hits / Served</td><td class="num-col">${lru.s3_cache_hits || 0} (${formatBytes(lru.s3_bytes_served || 0)})</td><td class="num-col">${sc.s3_cache_hits || 0} (${formatBytes(sc.s3_bytes_served || 0)})</td><td class="num-col delta-flat">${fmtSignedInt((sc.s3_cache_hits || 0) - (lru.s3_cache_hits || 0))}</td></tr>` : ''}
                                    <tr><td>Evictions</td><td class="num-col">${lru.evictions || 0}</td><td class="num-col">${sc.evictions || 0}</td><td class="num-col ${(dl.evictions_delta || 0) < 0 ? 'delta-pos' : ((dl.evictions_delta || 0) > 0 ? 'delta-neg' : 'delta-flat')}">${fmtSignedInt(dl.evictions_delta)}</td></tr>
                                    <tr><td>Re-Misses (Regrets)</td><td class="num-col">${lru.remisses || 0}</td><td class="num-col">${sc.remisses || 0}</td><td class="num-col ${(dl.remisses_delta || 0) < 0 ? 'delta-pos' : ((dl.remisses_delta || 0) > 0 ? 'delta-neg' : 'delta-flat')}">${fmtSignedInt(dl.remisses_delta)}</td></tr>
                                </tbody>
                            </table>
                        </div>
                    </div>
                `;
            } else {
                compareHtml = `<div class="sub-box" style="color:var(--muted);font-size:0.74rem;">Click <b style="color:var(--text);">Run Policy Comparison</b> to replay <span style="font-family:var(--mono);color:var(--cyan);">cache_events.jsonl</span> on demand. Simulations never run automatically and never change live proxy config.</div>`;
            }

            let sweepHtml = '';
            if (sw.loading) {
                sweepHtml = `<div class="sub-box" style="color:var(--muted);font-family:var(--mono);font-size:0.74rem;">Running single-read capacity sweep across scaling points…</div>`;
            } else if (sw.error) {
                sweepHtml = `<div class="sub-box" style="color:var(--red);font-family:var(--mono);font-size:0.74rem;">Sweep error: ${escapeHtmlStr(sw.error)}</div>`;
            } else if (sw.data) {
                const sd = sw.data;
                sweepHtml = `
                    <div style="display:flex;flex-direction:column;gap:12px;">
                        <div class="sec-lbl" style="margin-bottom:0;"><span>Capacity Sweep · ${escapeHtmlStr((sd.tier || tier).toUpperCase())}</span><span>${sd.events_scanned || 0} events · ${(sd.trace_span_hours || 0).toFixed(1)}h trace · ${sd.max_idle_hours > 0 ? formatTTLShort(sd.max_idle_hours * 3600) : 'No TTL'}</span></div>
                        ${sd.low_data_warning ? `<div class="sub-box" style="color:var(--amber);font-family:var(--mono);font-size:0.72rem;">${escapeHtmlStr(sd.low_data_warning)}</div>` : ''}
                        ${renderSweepTableHtml('L1 Disk Scaling Sweep', sd.l1_sweep, false)}
                        ${renderSweepTableHtml('L2 S3 Scaling Sweep', sd.s3_sweep, true)}
                    </div>
                `;
            }

            const wObj = sim.weights || getSimDefaultWeights(d, tier);
            host.innerHTML = `
                <div class="sub-box" style="gap:10px;">
                    <div class="sec-lbl" style="margin-bottom:0;"><span>On-Demand What-If Simulator (Read-Only Replay)</span><span>No live config modified</span></div>
                    <div class="sim-controls">
                        <div class="sim-field" style="min-width:auto;">
                            <label>Topology</label>
                            <div class="ratio-tier-group" role="group" aria-label="Simulator tier topology">
                                <button type="button" class="ratio-tier-btn" data-sim-tier="hybrid" aria-pressed="${tier === 'hybrid'}">Hybrid</button>
                                <button type="button" class="ratio-tier-btn" data-sim-tier="s3" aria-pressed="${tier === 's3'}">L2 S3</button>
                                <button type="button" class="ratio-tier-btn" data-sim-tier="disk" aria-pressed="${tier === 'disk'}">L1 Disk</button>
                            </div>
                        </div>
                        ${showL1 ? `<div class="sim-field"><label for="sim-l1-gb">L1 Cap (GB)</label><input id="sim-l1-gb" class="sim-input" type="number" min="1" step="1" value="${escapeHtmlStr(sim.l1GB)}" placeholder="30"></div>` : ''}
                        ${showS3 ? `<div class="sim-field"><label for="sim-s3-gb">S3 Cap (GB)</label><input id="sim-s3-gb" class="sim-input" type="number" min="1" step="1" value="${escapeHtmlStr(sim.s3GB)}" placeholder="2048"></div>` : ''}
                        <div class="sim-field"><label for="sim-idle-hours">Idle TTL (h) <span id="sim-idle-hint" style="color:var(--dim);font-weight:400;">${escapeHtmlStr(formatSimIdleHint(sim.idleHours))}</span></label><input id="sim-idle-hours" class="sim-input" type="number" min="0" step="1" value="${escapeHtmlStr(sim.idleHours ?? '')}" placeholder="0 = off" title="Idle expiry TTL in hours (defaults to live CACHE_MAX_IDLE_AGE; 0 disables TTL)"></div>
                        <div style="display:flex;gap:7px;flex-wrap:wrap;margin-inline-start:auto;">
                            <button type="button" class="btn-action primary" data-sim-action="run-compare" ${sim.loading ? 'disabled' : ''}>Run Policy Comparison</button>
                            <button type="button" class="btn-action" data-sim-action="run-sweep" ${sw.loading ? 'disabled' : ''}>Run Capacity Sweep</button>
                        </div>
                    </div>
                </div>
                ${compareHtml}
                ${sweepHtml}
                <details class="sub-box sim-details" id="sim-weights-details" ${sim.weightsOpen ? 'open' : ''}>
                    <summary><span>Weight Tuning Playground (Unified v2)</span><span style="color:var(--dim);">Expand / Collapse ▾</span></summary>
                    <div style="display:flex;flex-direction:column;gap:10px;padding-top:10px;">
                        <div class="sim-preset-row">
                            <span style="font-family:var(--mono);font-size:0.64rem;color:var(--muted);">PRESETS:</span>
                            <button type="button" class="btn-action" style="padding:3px 8px;font-size:0.66rem;" data-sim-preset="defaults">Active Defaults</button>
                            <button type="button" class="btn-action" style="padding:3px 8px;font-size:0.66rem;" data-sim-preset="binge">Protect Binge Chains</button>
                            <button type="button" class="btn-action" style="padding:3px 8px;font-size:0.66rem;" data-sim-preset="size">Aggressive Size Evict</button>
                            <button type="button" class="btn-action" style="padding:3px 8px;font-size:0.66rem;" data-sim-preset="short">Short-Window L1</button>
                        </div>
                        <div class="sim-weights-grid">
                            ${SIM_WEIGHT_FIELDS.map(f => `
                                <div class="sim-field">
                                    <label for="sim-w-${f.key}">${escapeHtmlStr(f.label)}</label>
                                    <input id="sim-w-${f.key}" data-sim-weight="${f.key}" class="sim-input" type="number" step="${f.step}" min="0" value="${Number(wObj[f.key] ?? 0)}">
                                </div>
                            `).join('')}
                        </div>
                        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
                            <span style="font-size:0.68rem;color:var(--dim);font-family:var(--mono);">Tests custom weights safely against cache_events.jsonl without altering live proxy behavior.</span>
                            <div style="display:flex;gap:6px;">
                                <button type="button" class="btn-action" style="padding:4px 9px;font-size:0.7rem;" data-sim-preset="defaults">Reset Defaults</button>
                                <button type="button" class="btn-action primary" style="padding:4px 10px;font-size:0.7rem;" data-sim-action="run-weights" ${sim.loading ? 'disabled' : ''}>Run Custom Weights</button>
                            </div>
                        </div>
                    </div>
                </details>
            `;
            const det = document.getElementById('sim-weights-details');
            if (det) {
                det.addEventListener('toggle', () => { ratioModalState.sim.weightsOpen = det.open; });
            }
        }

        function renderRatioAnalyticsPanels() {
            updateRatioAnalyticsStatus();
            const d = getLatestAnalyticsData(ratioModalState.compTier);
            updateRatioPolicyHeader(d);

            const histEl = document.getElementById('ratio-overview-hist');
            const compEl = document.getElementById('ratio-composition-body');
            const queuesEl = document.getElementById('ratio-queues-body');
            if (!histEl || !compEl || !queuesEl) return;

            const ck = analyticsCacheKey(ratioModalState.compTier, ratioModalState.queueLimit);
            if (!d) {
                const msg = ratioModalState.error[ck]
                    ? `<div class="sub-box" style="color:var(--red);font-family:var(--mono);font-size:0.75rem;">Failed to load analytics: ${escapeHtmlStr(ratioModalState.error[ck])}</div>`
                    : `<div class="sub-box" style="color:var(--muted);font-family:var(--mono);font-size:0.75rem;">Fetching cache efficiency and lifecycle history…</div>`;
                histEl.innerHTML = msg;
                compEl.innerHTML = msg;
                queuesEl.innerHTML = msg;
                renderRatioSimulatorTab(null);
                return;
            }

            // Tab 1: Overview & Health
            const w = d.windows || {};
            const w7 = w['7d'] || {};
            const w30 = w['30d'] || {};
            const wAll = w.all_time || {};
            const liv = d.living_ratio || {};
            const lc = d.lifecycle || {};
            const out = lc.eviction_outcomes || {};
            const pre = lc.prehydration_roi || {};
            const rem = d.remiss || {};
            const outTotalCount = (out.never_watched?.count || 0) + (out.abandoned?.count || 0) + (out.one_and_done?.count || 0) + (out.multi_hit?.count || 0);
            const pctC = (n) => outTotalCount > 0 ? ((n / outTotalCount) * 100) : 0;

            histEl.innerHTML = `
                <div>
                    <div class="sec-lbl">Living vs. Historical Windows</div>
                    <div class="window-grid">
                        <div class="stat-box"><span class="stat-k">Living</span><span class="stat-v" style="color:var(--emerald)">${fmtRatioVal(liv.ratio, liv.bytes_downloaded, liv.bytes_served_total)}</span><span class="stat-s">${formatBytes(liv.bytes_served_total)} / ${formatBytes(liv.bytes_downloaded)}</span></div>
                        <div class="stat-box"><span class="stat-k">7-Day</span><span class="stat-v" style="color:var(--cyan)">${fmtRatioVal(w7.ratio, w7.bytes_downloaded, w7.bytes_served_total)}</span><span class="stat-s">${w7.commits || 0} commits · ${w7.evictions || 0} evicts</span></div>
                        <div class="stat-box"><span class="stat-k">30-Day</span><span class="stat-v" style="color:var(--cyan)">${fmtRatioVal(w30.ratio, w30.bytes_downloaded, w30.bytes_served_total)}</span><span class="stat-s">${w30.remisses || 0} re-misses · ${formatBytes(w30.uncommitted_origin_bytes)} lost</span></div>
                        <div class="stat-box"><span class="stat-k">All-Time</span><span class="stat-v">${fmtRatioVal(wAll.ratio, wAll.bytes_downloaded, wAll.bytes_served_total)}</span><span class="stat-s">${wAll.abandons || 0} abandons (${formatBytes(wAll.uncommitted_origin_bytes)})</span></div>
                    </div>
                </div>
                ${renderDailyTrendHtml(w.daily_series)}
                <div id="ratio-policy-verdict"></div>
                <div id="ratio-advisor-host"></div>
                <div>
                    <div class="sec-lbl">Eviction Outcomes (${outTotalCount} total evictions)</div>
                    <div class="sub-box" style="gap:8px;">
                        <div class="seg-bar modal-lg">
                            <div style="background:var(--red);width:${pctC(out.never_watched?.count || 0).toFixed(1)}%;" title="Never Watched: ${out.never_watched?.count || 0} (${formatBytes(out.never_watched?.bytes)})"></div>
                            <div style="background:var(--amber);width:${pctC(out.abandoned?.count || 0).toFixed(1)}%;" title="Abandoned (<25%): ${out.abandoned?.count || 0} (${formatBytes(out.abandoned?.bytes)})"></div>
                            <div style="background:var(--cyan);width:${pctC(out.one_and_done?.count || 0).toFixed(1)}%;" title="One-and-Done: ${out.one_and_done?.count || 0} (${formatBytes(out.one_and_done?.bytes)})"></div>
                            <div style="background:var(--emerald);width:${pctC(out.multi_hit?.count || 0).toFixed(1)}%;" title="Multi-Hit: ${out.multi_hit?.count || 0} (${formatBytes(out.multi_hit?.bytes)})"></div>
                        </div>
                        <div class="kv-list">
                            <div class="kv-row"><span style="color:var(--red)">Never Watched (0 plays)</span><span>${out.never_watched?.count || 0} (${formatBytes(out.never_watched?.bytes)})</span></div>
                            <div class="kv-row"><span style="color:var(--amber)">Abandoned (&lt;25% completion)</span><span>${out.abandoned?.count || 0} (${formatBytes(out.abandoned?.bytes)})</span></div>
                            <div class="kv-row"><span style="color:var(--cyan)">One-and-Done (1 play)</span><span>${out.one_and_done?.count || 0} (${formatBytes(out.one_and_done?.bytes)})</span></div>
                            <div class="kv-row"><span style="color:var(--emerald)">Multi-Hit (&ge;2 plays)</span><span>${out.multi_hit?.count || 0} (${formatBytes(out.multi_hit?.bytes)})</span></div>
                        </div>
                    </div>
                </div>
                <div class="dist-grid">
                    <div class="sub-box" style="gap:6px;">
                        <div class="sec-lbl">Prehydration ROI</div>
                        <div class="kv-list">
                            <div class="kv-row"><span>Committed Speculative</span><span>${pre.committed_count || 0} (${formatBytes(pre.committed_bytes)})</span></div>
                            <div class="kv-row"><span>Evicted Watched</span><span style="color:var(--emerald)">${pre.evicted_watched_count || 0} (${formatBytes(pre.evicted_watched_bytes)})</span></div>
                            <div class="kv-row"><span>Evicted Unwatched</span><span style="color:var(--red)">${pre.evicted_unwatched_count || 0} (${formatBytes(pre.evicted_unwatched_bytes)})</span></div>
                            <div class="kv-row"><span>Watched Rate</span><span>${(pre.watched_rate_pct || 0).toFixed(1)}%</span></div>
                        </div>
                    </div>
                    <div class="sub-box" style="gap:6px;">
                        <div class="sec-lbl">Re-Miss ("Regret") Ghost Cache</div>
                        <div class="kv-list">
                            <div class="kv-row"><span>Ghost Memory Pool</span><span>${rem.ghost_cache_entries || 0} / ${rem.ghost_cache_cap || 3000}</span></div>
                            <div class="kv-row"><span>24h Re-Misses</span><span style="color:var(--amber)">${rem.count_24h || 0} (${formatBytes(rem.bytes_24h)})</span></div>
                            <div class="kv-row"><span>7d Re-Misses</span><span>${rem.count_7d || 0} (${formatBytes(rem.bytes_7d)})</span></div>
                            <div class="kv-row"><span>All-Time Re-Misses</span><span>${rem.count_total || 0} (${formatBytes(rem.bytes_total)})</span></div>
                        </div>
                    </div>
                </div>
            `;
            renderRatioPolicyVerdict(d);
            renderRatioAdvisor(d);

            // Tab 2: Tiers & Queues (Stacked L1 Disk -> L2 S3, Top 50 default + cycling history)
            const stNow = (latestServerState && latestServerState.storage) || {};
            const rc = d.runtime_config || {};
            const eq = d.eviction_queues || null;
            const livePol = getActivePolicyName(d);
            const age = lc.age_at_eviction || {};
            const l1Dem = lc.l1_demotion || {};
            const l1Origins = l1Dem.by_origin || {};
            const l1OriginRows = ['live', 'prehydrate', 'unknown']
                .filter(k => l1Origins[k] && ((l1Origins[k].with_hit?.count || 0) + (l1Origins[k].without_hit?.count || 0)) > 0)
                .map(k => {
                    const c = l1Origins[k];
                    const tot = (c.with_hit?.count || 0) + (c.without_hit?.count || 0);
                    const label = k === 'live' ? 'Live Origin L1 Hit Rate' : (k === 'prehydrate' ? 'Prehydrate L1 Hit Rate' : 'Unknown Origin L1 Hit Rate');
                    return `<div class="kv-row"><span>${label}</span><span>${(c.hit_rate_pct || 0).toFixed(1)}% (${c.with_hit?.count || 0}/${tot})</span></div>`;
                }).join('');
            const reuse = lc.reuse_timing || {};
            const reuseTotal = reuse.total_count || 0;
            const recEv = Array.isArray(d.recent_evictions) ? d.recent_evictions : [];
            const recRem = Array.isArray(d.recent_remisses) ? d.recent_remisses : [];
            const l1Hot = (rc.l1_weights && rc.l1_weights.hot_window_hours) || 1.5;
            const s3Hot = (rc.s3_weights && rc.s3_weights.hot_window_hours) || 2.0;
            const s3HL = (rc.s3_weights && rc.s3_weights.recency_half_life_hours) || 48;
            const diskPool = eq && eq.disk ? eq.disk.total_pool : (stNow.cache_objects || 0);
            const s3Pool = eq && eq.s3 ? eq.s3.total_pool : (stNow.s3_objects || 0);
            const l1CapStr = stNow.cache_max_bytes > 0 ? ` / ${formatBytes(stNow.cache_max_bytes)}` : '';
            const s3CapStr = stNow.s3_max_bytes > 0 ? ` / ${formatBytes(stNow.s3_max_bytes)}` : '';
            const l1Backed = stNow.l1_backed_bytes || rc.l1_backed_bytes || 0;

            const queuesHtml = eq
                ? `${stNow.cache_enabled !== false || (eq.disk && eq.disk.total_pool > 0) ? renderQueueSectionHtml('disk', 'L1 Disk Queue', eq.disk, livePol, ratioModalState.queueView, ratioModalState.queueSearch) : ''}
                   ${stNow.s3_enabled || (eq.s3 && eq.s3.total_pool > 0) ? renderQueueSectionHtml('s3', 'L2 S3 Queue', eq.s3, livePol, ratioModalState.queueView, ratioModalState.queueSearch) : ''}`
                : renderQueueSectionHtml('disk', 'Upcoming Eviction Queue', d.eviction_preview, livePol, ratioModalState.queueView, ratioModalState.queueSearch);

            queuesEl.innerHTML = `
                <div class="tier-flow-strip">
                    <div class="tier-flow-node l1">
                        <span class="tier-flow-k" style="color:var(--emerald)">L1 Disk / NAS</span>
                        <span class="tier-flow-v">${formatBytes(stNow.cache_used_bytes || 0)}${l1CapStr}</span>
                        <span class="tier-flow-s">${diskPool} obj · ${l1Hot}h hot${stNow.s3_enabled ? ` · ${formatBytes(l1Backed)} pre-staged` : ''}</span>
                    </div>
                    <span class="tier-flow-arrow" aria-hidden="true">→</span>
                    <div class="tier-flow-node l2">
                        <span class="tier-flow-k" style="color:var(--s3-light)">L2 S3 Tier</span>
                        <span class="tier-flow-v">${formatBytes(stNow.s3_used_bytes || 0)}${s3CapStr}</span>
                        <span class="tier-flow-s">${s3Pool} obj · ${s3Hot}h hot · ${s3HL}h half-life</span>
                    </div>
                    <span class="tier-flow-arrow" aria-hidden="true">→</span>
                    <div class="tier-flow-node ev">
                        <span class="tier-flow-k" style="color:var(--amber)">Evicted / Regret</span>
                        <span class="tier-flow-v">p50 ${(age.p50_hours || 0).toFixed(1)}h</span>
                        <span class="tier-flow-s">${age.total_count || 0} evicts · ${rem.count_7d || 0} re-misses (7d)</span>
                    </div>
                </div>
                <div class="queue-toolbar">
                    <div class="queue-controls-left">
                        <div class="ratio-tier-group" role="group" aria-label="Queue direction">
                            <button type="button" class="ratio-tier-btn" data-queue-view="evict" aria-pressed="${ratioModalState.queueView === 'evict'}">Next to Evict</button>
                            <button type="button" class="ratio-tier-btn" data-queue-view="protected" aria-pressed="${ratioModalState.queueView === 'protected'}">Most Protected</button>
                        </div>
                        <div class="ratio-tier-group" role="group" aria-label="Queue row limit">
                            ${[50, 100, 200].map(lim => `<button type="button" class="ratio-tier-btn" data-queue-limit="${lim}" aria-pressed="${ratioModalState.queueLimit === lim}">Top ${lim}</button>`).join('')}
                        </div>
                    </div>
                    <input type="search" id="queue-search-input" class="queue-search" placeholder="Filter queues by title or signal…" value="${escapeHtmlStr(ratioModalState.queueSearch)}">
                </div>
                ${queuesHtml}
                <div class="stat-grid">
                    <div class="stat-box"><span class="stat-k">Median Age @ Evict</span><span class="stat-v">${(age.p50_hours || 0).toFixed(1)}h</span><span class="stat-s">p90: ${(age.p90_hours || 0).toFixed(1)}h · p95: ${(age.p95_hours || 0).toFixed(1)}h</span></div>
                    <div class="stat-box"><span class="stat-k">Average / Max Age</span><span class="stat-v">${(age.avg_hours || 0).toFixed(1)}h</span><span class="stat-s">Max: ${(age.max_hours || 0).toFixed(1)}h (${age.total_count || 0} evicts)</span></div>
                    <div class="stat-box"><span class="stat-k">Event Ledger</span><span class="stat-v">${d.event_log?.enabled ? formatBytes((d.event_log.current_bytes || 0) + (d.event_log.rotated_bytes || 0)) : 'Disabled'}</span><span class="stat-s">Cap: ${formatBytes(d.event_log?.max_bytes)} · Dropped: ${d.event_log?.dropped_events || 0}</span></div>
                </div>
                <div class="dist-grid">
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">Age at Eviction Distribution</div>${renderDistBars(age.buckets, 0, 'var(--cyan)', ['<6h', '6-24h', '1-3d', '3-7d', '7-14d', '14-30d', '>30d'])}</div>
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">Evicted by Media Type &amp; Reason</div>${renderDistBars(lc.evicted_by_reason, 0, 'var(--amber)')}</div>
                </div>
                <div class="dist-grid">
                    <div class="sub-box" style="gap:6px;">
                        <div class="sec-lbl">L1 Demotion Usefulness (&quot;Pass-Through Waste&quot;)</div>
                        <div class="kv-list">
                            <div class="kv-row"><span>With &ge;1 L1 Hit</span><span style="color:var(--emerald)">${l1Dem.with_hit?.count || 0} (${formatBytes(l1Dem.with_hit?.bytes)})</span></div>
                            <div class="kv-row"><span>0 L1 Hits (Pass-Through)</span><span style="color:var(--amber)">${l1Dem.without_hit?.count || 0} (${formatBytes(l1Dem.without_hit?.bytes)})</span></div>
                            <div class="kv-row"><span>Overall L1 Hit Rate</span><span>${(l1Dem.hit_rate_pct || 0).toFixed(1)}%</span></div>
                            ${l1OriginRows}
                        </div>
                    </div>
                    <div class="sub-box" style="gap:6px;">
                        <div class="sec-lbl">Time-to-Next-Hit (Reuse Window)</div>
                        <div style="font-family:var(--mono);font-size:0.72rem;color:var(--muted);">Within 1h: ${(reuse.within_1h_pct || 0).toFixed(1)}% · Within 6h: ${(reuse.within_6h_pct || 0).toFixed(1)}% (${reuseTotal} hits)</div>
                        ${renderDistBars(reuse.buckets, 0, 'var(--emerald)', ['<1h', '1-6h', '6-24h', '1-3d', '>3d'])}
                    </div>
                </div>
                <div>
                    <div class="sec-lbl">Recent Evictions (Latest ${recEv.length})</div>
                    <div class="table-wrapper" tabindex="0" role="region" aria-label="Recent cache evictions">
                        <table class="analytics-table">
                            <thead><tr><th>Item</th><th>Tier</th><th>Reason</th><th>Outcome</th><th class="num-col">Size</th><th class="num-col">Hits</th><th class="num-col">Age</th><th class="num-col">When</th></tr></thead>
                            <tbody>
                                ${recEv.length === 0 ? '<tr><td colspan="8" style="color:var(--dim);">No evictions recorded yet</td></tr>' : recEv.map(ev => `
                                    <tr>
                                        <td data-label="Item" title="${escapeHtmlStr(ev.key)}">${escapeHtmlStr(ev.title || ev.key)}</td>
                                        <td data-label="Tier">${escapeHtmlStr(ev.tier || '--')}</td>
                                        <td data-label="Reason">${escapeHtmlStr(ev.reason || '--')}</td>
                                        <td data-label="Outcome">${escapeHtmlStr(ev.outcome || '--')}</td>
                                        <td data-label="Size" class="num-col">${formatBytes(ev.size)}</td>
                                        <td data-label="Hits" class="num-col">${ev.access_count || 0}</td>
                                        <td data-label="Age" class="num-col">${(ev.age_hours || 0).toFixed(1)}h</td>
                                        <td data-label="When" class="num-col">${fmtTimeAgo(ev.ts)}</td>
                                    </tr>
                                `).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
                <div>
                    <div class="sec-lbl">Recent Re-Misses ("Regrets", Latest ${recRem.length})</div>
                    <div class="table-wrapper" tabindex="0" role="region" aria-label="Recent cache re-misses">
                        <table class="analytics-table">
                            <thead><tr><th>Item</th><th>Evicted Tier</th><th>Evict Reason</th><th class="num-col">Re-Fetched</th><th class="num-col">Gap After Evict</th><th class="num-col">Prior Hits</th><th class="num-col">When</th></tr></thead>
                            <tbody>
                                ${recRem.length === 0 ? '<tr><td colspan="7" style="color:var(--dim);">No re-misses recorded yet</td></tr>' : recRem.map(rm => `
                                    <tr>
                                        <td data-label="Item" title="${escapeHtmlStr(rm.key)}">${escapeHtmlStr(rm.title || rm.key)}</td>
                                        <td data-label="Evicted Tier">${escapeHtmlStr(rm.evicted_tier || '--')}</td>
                                        <td data-label="Evict Reason">${escapeHtmlStr(rm.evict_reason || '--')}</td>
                                        <td data-label="Re-Fetched" class="num-col">${formatBytes(rm.size)}</td>
                                        <td data-label="Gap" class="num-col">${(rm.time_since_evicted_hours || 0).toFixed(1)}h</td>
                                        <td data-label="Prior Hits" class="num-col">${rm.prior_access_count || 0}</td>
                                        <td data-label="When" class="num-col">${fmtTimeAgo(rm.ts)}</td>
                                    </tr>
                                `).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
            `;

            // Tab 3: Composition (Local tier selector strictly inside this tab)
            const compTier = ratioModalState.compTier || 'all';
            const compData = (ratioModalState.cache[analyticsCacheKey(compTier, ratioModalState.queueLimit)] || {}).data || d;
            const comp = compData.live_composition || {};
            const cov = comp.metadata_coverage || {};
            const topHits = Array.isArray(comp.top_hit_items) ? comp.top_hit_items : [];
            compEl.innerHTML = `
                <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
                    <div class="ratio-tier-group" role="group" aria-label="Filter composition by storage tier">
                        <button type="button" class="ratio-tier-btn" data-comp-tier="all" aria-pressed="${compTier === 'all'}">All</button>
                        <button type="button" class="ratio-tier-btn" data-comp-tier="disk" aria-pressed="${compTier === 'disk'}">L1 Disk</button>
                        <button type="button" class="ratio-tier-btn" data-comp-tier="s3" aria-pressed="${compTier === 's3'}">L2 S3</button>
                    </div>
                    <span style="font-family:var(--mono);font-size:0.68rem;color:var(--muted);">Filter applies to resident composition &amp; top hits only</span>
                </div>
                <div class="stat-grid">
                    <div class="stat-box"><span class="stat-k">Resident Items (${escapeHtmlStr(compTier.toUpperCase())})</span><span class="stat-v">${comp.total_items || 0}</span><span class="stat-s">${formatBytes(comp.total_bytes)} tracked</span></div>
                    <div class="stat-box"><span class="stat-k">Metadata Resolved</span><span class="stat-v" style="color:var(--emerald)">${(cov.coverage_pct || 0).toFixed(1)}%</span><span class="stat-s">${cov.resolved || 0} enriched · ${cov.inferred || 0} inferred · ${cov.missing || 0} raw</span></div>
                    <div class="stat-box"><span class="stat-k">L1 / L2 Objects</span><span class="stat-v">${comp.disk_items || 0} / ${comp.s3_items || 0}</span><span class="stat-s">${formatBytes(comp.disk_bytes)} L1 · ${formatBytes(comp.s3_bytes)} L2</span></div>
                </div>
                <div class="dist-grid">
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">By Media Type</div>${renderDistBars(comp.by_media_type, comp.total_bytes, 'var(--cyan)', ['movie', 'series', 'unknown'])}</div>
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">By File Size</div>${renderDistBars(comp.by_size_bucket, comp.total_bytes, 'var(--emerald)', ['<500MB', '500MB-2GB', '2-5GB', '5-15GB', '>15GB'])}</div>
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">By Release Era</div>${renderDistBars(comp.by_release_era, comp.total_bytes, 'var(--s3-mid)', ['new (<1y)', 'recent (1-3y)', 'catalog (3-10y)', 'classic (>10y)', 'unknown'])}</div>
                    <div class="sub-box" style="gap:6px;"><div class="sec-lbl">By Origin Source</div>${renderDistBars(comp.by_origin, comp.total_bytes, 'var(--amber)', ['live', 'prehydrate', 'unknown'])}</div>
                </div>
                <div>
                    <div class="sec-lbl">Top-Hit Resident Items (${topHits.length})</div>
                    <div class="table-wrapper" tabindex="0" role="region" aria-label="Top-hit resident cache items">
                        <table class="analytics-table">
                            <thead><tr><th>Title</th><th>Type</th><th>Tier</th><th class="num-col">Size</th><th class="num-col">Hits</th><th class="num-col">Play Eq</th><th class="num-col">Comp</th><th class="num-col">Viewers</th><th class="num-col">Served</th></tr></thead>
                            <tbody>
                                ${topHits.length === 0 ? '<tr><td colspan="9" style="color:var(--dim);">No resident items yet</td></tr>' : topHits.map(it => {
                                    const peq = (it.play_equivalents || 0) > 0 ? `${Number(it.play_equivalents).toFixed(2)}×` : '--';
                                    const compP = (it.max_completion_pct || 0) > 0 ? `${it.max_completion_pct.toFixed(0)}%` : '0%';
                                    return `
                                        <tr>
                                            <td data-label="Title" title="${escapeHtmlStr(it.key)}">${escapeHtmlStr(it.title || it.key)}</td>
                                            <td data-label="Type">${escapeHtmlStr(it.media_type || 'unknown')}</td>
                                            <td data-label="Tier">${escapeHtmlStr(it.tier || '--')}</td>
                                            <td data-label="Size" class="num-col">${formatBytes(it.size)}</td>
                                            <td data-label="Hits" class="num-col">${it.access_count || 0}</td>
                                            <td data-label="Play Eq" class="num-col">${peq}</td>
                                            <td data-label="Comp" class="num-col">${compP}</td>
                                            <td data-label="Viewers" class="num-col">${it.distinct_viewers || 0}</td>
                                            <td data-label="Served" class="num-col">${formatBytes(it.bytes_served_total)}</td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
            `;

            // Tab 4: Simulator & Tuning (keeps inputs intact unless tab is rendered from scratch)
            if (ratioModalState.tab === 'simulator') {
                renderRatioSimulatorTab(d);
            }
        }

        async function backfillCacheMetadata() {
            const btn = document.getElementById('ratio-backfill-btn');
            const statusEl = document.getElementById('ratio-analytics-status');
            if (btn) btn.disabled = true;
            if (statusEl) setTextIfChanged(statusEl, 'Resolving cache metadata…');
            try {
                const resp = await adminFetch('/api/cache/backfill-metadata?force=true', { method: 'POST' });
                if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                const rep = await resp.json();
                const enriched = rep.enriched || 0;
                const hydrated = rep.urls_hydrated || 0;
                const inferred = rep.media_types_inferred || 0;
                ratioModalState.cache = {};
                await fetchCacheAnalytics(ratioModalState.compTier, true);
                if (statusEl) {
                    setTextIfChanged(statusEl, `Enriched ${enriched} (+${hydrated} URLs, +${inferred} inferred)`);
                }
            } catch (err) {
                if (statusEl) {
                    setTextIfChanged(statusEl, `Metadata enrich failed: ${err && err.message ? err.message : err}`);
                }
            } finally {
                if (btn && btn.isConnected) btn.disabled = false;
            }
        }

        function mountRatioModalShell(st) {
            const diskSrcLabel = st.cache_is_remote ? 'NAS Cache (L1)' : 'Local Disk (L1)';
            const tabDefs = [
                { id: 'overview', label: 'Overview & Health' },
                { id: 'queues', label: 'Tiers & Queues' },
                { id: 'composition', label: 'Composition' },
                { id: 'simulator', label: 'Simulator & Tuning' },
            ];
            dialogBody.innerHTML = `
                <div id="ratio-modal-shell" style="display:flex;flex-direction:column;gap:10px;">
                    <div class="ratio-toolbar">
                        <div class="ratio-policy-strip">
                            <span class="pill pill-green" id="ratio-policy-pill">Policy: --</span>
                            <span class="pill pill-neutral" id="ratio-topo-pill">--</span>
                        </div>
                        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
                            <span id="ratio-analytics-status" style="font-family:var(--mono);font-size:0.68rem;color:var(--muted);">--</span>
                            <button type="button" id="ratio-backfill-btn" class="btn-action" style="padding:4px 9px;font-size:0.7rem;">Enrich Metadata</button>
                            <button type="button" id="ratio-refresh-btn" class="btn-action" style="padding:4px 9px;font-size:0.7rem;">Refresh</button>
                        </div>
                    </div>
                    <div class="ratio-tablist" role="tablist" aria-label="Cache efficiency sections">
                        ${tabDefs.map(t => `<button type="button" role="tab" class="ratio-tab" id="ratio-tab-${t.id}" data-ratio-tab="${t.id}" aria-selected="${ratioModalState.tab === t.id}" tabindex="${ratioModalState.tab === t.id ? 0 : -1}">${t.label}</button>`).join('')}
                    </div>
                    <div role="tabpanel" id="ratio-panel-overview" aria-labelledby="ratio-tab-overview" ${ratioModalState.tab === 'overview' ? 'tabindex="0"' : 'hidden'}>
                        <div class="ratio-panel-inner">
                            <div class="sub-box" style="gap:8px;">
                                <div style="display:flex;justify-content:space-between;align-items:baseline;font-family:var(--mono);font-size:0.78rem;font-weight:700;">
                                    <span id="ratio-live-sv-top" style="color:var(--text);">Served Out</span>
                                    <span id="ratio-live-dl-top" style="color:var(--cyan);">Origin In</span>
                                </div>
                                <div class="seg-bar modal-lg">
                                    <div id="modal-ratio-bar-disk" style="background:var(--emerald);width:0%;"></div>
                                    <div id="modal-ratio-bar-s3" style="background:var(--s3-mid);width:0%;"></div>
                                    <div id="modal-ratio-bar-origin" style="background:var(--cyan);width:0%;"></div>
                                </div>
                                <div class="bar-labels-track" id="modal-ratio-labels">
                                    <span class="bar-lbl bar-lbl-disk" id="modal-ratio-lbl-disk">Disk 0%</span>
                                    <span class="bar-lbl bar-lbl-s3" id="modal-ratio-lbl-s3">S3 0%</span>
                                    <span class="bar-lbl bar-lbl-orig" id="modal-ratio-lbl-orig">Orig 0%</span>
                                </div>
                            </div>
                            <div class="stat-grid">
                                <div class="stat-box"><span class="stat-k">Served Out</span><span class="stat-v" id="ratio-live-sv" style="color:var(--emerald)">--</span><span class="stat-s" id="ratio-live-hit-pct">--</span></div>
                                <div class="stat-box"><span class="stat-k">Origin In</span><span class="stat-v" id="ratio-live-dl" style="color:var(--cyan)">--</span><span class="stat-s">Upstream fetched</span></div>
                                <div class="stat-box"><span class="stat-k">Multiplier</span><span class="stat-v" id="ratio-live-mult">--</span><span class="stat-s">Served / Origin</span></div>
                            </div>
                            <div id="ratio-overview-hist" style="display:flex;flex-direction:column;gap:12px;"></div>
                            <div>
                                <div class="sec-lbl">Serve Source Breakdown</div>
                                <div class="kv-list">
                                    <div class="kv-row"><span id="ratio-live-disk-lbl">Served from ${diskSrcLabel}</span><span id="ratio-live-disk-row" style="color:var(--emerald)">--</span></div>
                                    <div class="kv-row"><span>Served from S3 Object Tier (L2)</span><span id="ratio-live-s3-row" style="color:var(--s3-light)">--</span></div>
                                    <div class="kv-row"><span>Fetched from Upstream Origin</span><span id="ratio-live-orig-row" style="color:var(--cyan)">--</span></div>
                                </div>
                            </div>
                            <div>
                                <div class="sec-lbl">Lifecycle Transitions &amp; Evictions</div>
                                <div class="kv-list">
                                    <div class="kv-row"><span>Disk → S3 Demotions</span><span id="ratio-live-demote" style="color:var(--s3-light)">--</span></div>
                                    <div class="kv-row"><span>Capacity Evictions</span><span id="ratio-live-evict-cap">--</span></div>
                                    <div class="kv-row"><span>Idle TTL Evictions</span><span id="ratio-live-evict-ttl">--</span></div>
                                </div>
                            </div>
                        </div>
                    </div>
                    <div role="tabpanel" id="ratio-panel-queues" aria-labelledby="ratio-tab-queues" ${ratioModalState.tab === 'queues' ? 'tabindex="0"' : 'hidden'}>
                        <div class="ratio-panel-inner" id="ratio-queues-body"></div>
                    </div>
                    <div role="tabpanel" id="ratio-panel-composition" aria-labelledby="ratio-tab-composition" ${ratioModalState.tab === 'composition' ? 'tabindex="0"' : 'hidden'}>
                        <div class="ratio-panel-inner" id="ratio-composition-body"></div>
                    </div>
                    <div role="tabpanel" id="ratio-panel-simulator" aria-labelledby="ratio-tab-simulator" ${ratioModalState.tab === 'simulator' ? 'tabindex="0"' : 'hidden'}>
                        <div class="ratio-panel-inner" id="ratio-simulator-body"></div>
                    </div>
                </div>
            `;

            const shell = document.getElementById('ratio-modal-shell');
            const tablist = shell ? shell.querySelector('[role="tablist"]') : null;
            if (shell) {
                shell.addEventListener('click', (ev) => {
                    const tabBtn = ev.target.closest('[data-ratio-tab]');
                    if (tabBtn) {
                        switchRatioTab(tabBtn.dataset.ratioTab, false);
                        return;
                    }
                    const jumpBtn = ev.target.closest('[data-ratio-jump]');
                    if (jumpBtn) {
                        switchRatioTab(jumpBtn.dataset.ratioJump, false);
                        return;
                    }
                    const compBtn = ev.target.closest('[data-comp-tier]');
                    if (compBtn) {
                        ratioModalState.compTier = compBtn.dataset.compTier || 'all';
                        renderRatioAnalyticsPanels();
                        fetchCacheAnalytics(ratioModalState.compTier, false);
                        return;
                    }
                    const qViewBtn = ev.target.closest('[data-queue-view]');
                    if (qViewBtn) {
                        ratioModalState.queueView = qViewBtn.dataset.queueView || 'evict';
                        renderRatioAnalyticsPanels();
                        return;
                    }
                    const qLimBtn = ev.target.closest('[data-queue-limit]');
                    if (qLimBtn) {
                        ratioModalState.queueLimit = Number(qLimBtn.dataset.queueLimit) || 50;
                        fetchCacheAnalytics(ratioModalState.compTier, false);
                        renderRatioAnalyticsPanels();
                        return;
                    }
                    const simTierBtn = ev.target.closest('[data-sim-tier]');
                    if (simTierBtn) {
                        const newTier = simTierBtn.dataset.simTier || 'hybrid';
                        ratioModalState.sim.tier = newTier;
                        ratioModalState.sim.weights = getSimDefaultWeights(getLatestAnalyticsData(), newTier);
                        ratioModalState.sim.preset = 'defaults';
                        renderRatioSimulatorTab(getLatestAnalyticsData());
                        return;
                    }
                    const presetBtn = ev.target.closest('[data-sim-preset]');
                    if (presetBtn) {
                        const pName = presetBtn.dataset.simPreset || 'defaults';
                        const d = getLatestAnalyticsData();
                        const tier = ratioModalState.sim.tier || 'hybrid';
                        const isS3 = tier === 's3' || tier === 'hybrid';
                        const baseW = getSimDefaultWeights(d, tier);
                        if (pName === 'binge') {
                            baseW.unwatched_prehydrate_grace_hours = isS3 ? 96 : 12;
                            baseW.trailing_ahead_bonus = 38;
                            baseW.behind_frontier_penalty = isS3 ? 14 : 24;
                        } else if (pName === 'size') {
                            baseW.size_penalty_weight = 5.0;
                            baseW.abandon_penalty = 22;
                        } else if (pName === 'short') {
                            baseW.hot_window_hours = 1.0;
                            baseW.recency_half_life_hours = isS3 ? 24.0 : 2.0;
                            baseW.unwatched_prehydrate_grace_hours = isS3 ? 24 : 4;
                        }
                        ratioModalState.sim.preset = pName;
                        ratioModalState.sim.weights = baseW;
                        renderRatioSimulatorTab(d);
                        return;
                    }
                    const simAct = ev.target.closest('[data-sim-action]');
                    if (simAct) {
                        const act = simAct.dataset.simAction;
                        if (act === 'run-compare') runCacheSimulation(false);
                        else if (act === 'run-weights') runCacheSimulation(true);
                        else if (act === 'run-sweep') runCapacitySweep();
                        else if (act === 'run-sweep-jump') {
                            switchRatioTab('simulator', false);
                            runCapacitySweep();
                        } else if (act === 'enrich') backfillCacheMetadata();
                        return;
                    }
                    if (ev.target.closest('#ratio-refresh-btn')) {
                        fetchCacheAnalytics(ratioModalState.compTier, true);
                        return;
                    }
                    if (ev.target.closest('#ratio-backfill-btn')) {
                        backfillCacheMetadata();
                    }
                });
                shell.addEventListener('input', (ev) => {
                    if (ev.target.id === 'queue-search-input') {
                        ratioModalState.queueSearch = ev.target.value || '';
                        applyQueueSearchFilter();
                    } else if (ev.target.id === 'sim-l1-gb') {
                        ratioModalState.sim.l1GB = ev.target.value;
                    } else if (ev.target.id === 'sim-s3-gb') {
                        ratioModalState.sim.s3GB = ev.target.value;
                    } else if (ev.target.id === 'sim-idle-hours') {
                        ratioModalState.sim.idleHours = ev.target.value;
                        setTextIfChanged(document.getElementById('sim-idle-hint'), formatSimIdleHint(ev.target.value));
                    } else if (ev.target.dataset && ev.target.dataset.simWeight) {
                        if (!ratioModalState.sim.weights) ratioModalState.sim.weights = getSimDefaultWeights(getLatestAnalyticsData(), ratioModalState.sim.tier || 'hybrid');
                        const num = parseFloat(ev.target.value);
                        ratioModalState.sim.weights[ev.target.dataset.simWeight] = Number.isFinite(num) ? num : 0;
                        ratioModalState.sim.preset = 'custom';
                    }
                });
            }
            if (tablist) {
                tablist.addEventListener('keydown', (ev) => {
                    const order = ['overview', 'queues', 'composition', 'simulator'];
                    const idx = order.indexOf(ratioModalState.tab);
                    let next = -1;
                    if (ev.key === 'ArrowRight') next = (idx + 1) % order.length;
                    else if (ev.key === 'ArrowLeft') next = (idx - 1 + order.length) % order.length;
                    else if (ev.key === 'Home') next = 0;
                    else if (ev.key === 'End') next = order.length - 1;
                    if (next >= 0) {
                        ev.preventDefault();
                        switchRatioTab(order[next], true);
                    }
                });
            }
        }

        function renderActiveModal(resetScroll = false) {
            if (!activeModal || !detailDialog) return;
            const prevScroll = resetScroll ? 0 : dialogBody.scrollTop;
            const data = latestServerState || {};
            const part = partitionDashboardData(data);

            let nextFootDisplay = 'none';
            let nextFootMeta = '';
            let nextFootActionsHtml = '';

            if (activeModal.type !== 'diagnostics' && activeModal.type !== 'ratio') {
                dialogBody._lastStaticKey = '';
            }
            if (activeModal.type !== 'pipeline') {
                dialogBody.dataset.modalShell = '';
            }

            if (activeModal.type === 'capacity') {
                setTextIfChanged(dialogEyebrow, 'Provider & Stream Capacity');
                setTextIfChanged(dialogTitle, 'VOD, Live & Account Pools');
                const cap = data.provider_capacity;
                const vodUp = (cap && cap.status === 'ok' && cap.vod_streams !== undefined && cap.vod_streams !== null)
                    ? Math.max(data.active_vod_upstream || 0, cap.vod_streams)
                    : (data.active_vod_upstream || 0);
                const vodDown = data.active_vod_clients || 0;
                const vodProbes = data.active_vod_probes || 0;
                const liveUp = (cap && cap.status === 'ok')
                    ? (cap.live_streams ?? Math.max(0, (cap.total_active_streams || 0) - (cap.vod_streams || 0)))
                    : '--';
                const liveDown = (cap && cap.status === 'ok') ? (cap.live_clients ?? 0) : '--';

                let provHtml = `<div class="sub-box" style="font-size:0.76rem;color:var(--muted);">No Dispatcharr provider capacity report connected (standalone mode or polling pending).</div>`;
                if (cap && cap.status === 'ok') {
                    const provs = Array.isArray(cap.providers) ? cap.providers : [];
                    if (provs.length > 0) {
                        provHtml = provs.map(p => {
                            const pMax = (p.max_streams >= 999 || p.max_streams === 0) ? '∞' : p.max_streams;
                            const pAct = p.active_streams || 0;
                            const pAvail = p.available_streams ?? 0;
                            let pCls = 'pill-cyan';
                            if (p.max_streams > 0 && p.max_streams < 999) {
                                if (pAvail <= 0 || pAct >= p.max_streams) pCls = 'pill-red';
                                else if (pAvail <= 1) pCls = 'pill-amber';
                            }
                            const profs = Array.isArray(p.profiles) ? p.profiles : [];
                            const profRows = profs.length > 0 ? profs.map(pr => {
                                const prMax = (pr.max_streams === 0 || pr.max_streams >= 999) ? '∞' : pr.max_streams;
                                const prAct = pr.active_streams || 0;
                                const prAvail = pr.available_streams ?? 0;
                                let prCls = 'pill-neutral';
                                if (pr.max_streams > 0 && pr.max_streams < 999) {
                                    if (prAvail <= 0 || prAct >= pr.max_streams) prCls = 'pill-red';
                                    else if (prAvail <= 1) prCls = 'pill-amber';
                                }
                                return `<div class="kv-row"><span>${escapeHtmlStr(pr.name)}</span><span><span class="pill ${prCls} pill-slots">${prAct} / ${prMax}</span> <span class="num-slot num-free">(${prAvail} free)</span></span></div>`;
                            }).join('') : `<div class="kv-row"><span>Default Pool</span><span>${pAvail} free</span></div>`;

                            return `<div><div class="sec-lbl"><span>${escapeHtmlStr(p.account_name)}</span><span class="pill ${pCls} pill-slots">${pAct} / ${pMax}</span></div><div class="kv-list">${profRows}</div></div>`;
                        }).join('');
                    }
                }

                dialogBody.innerHTML = `
                    <div class="stat-grid">
                        <div class="stat-box"><span class="stat-k">VOD Streams</span><span class="stat-v" style="color:var(--cyan)">${vodUp}↑ · ${vodDown}↓</span><span class="stat-s">${vodProbes} active probe(s)</span></div>
                        <div class="stat-box"><span class="stat-k">Live Streams</span><span class="stat-v" style="color:var(--emerald)">${liveUp}↑ · ${liveDown}↓</span><span class="stat-s">From Dispatcharr</span></div>
                        <div class="stat-box"><span class="stat-k">Total Slots</span><span class="stat-v">${cap && cap.status === 'ok' ? `${cap.total_active_streams || 0} / ${(cap.total_max_streams >= 999 || cap.total_max_streams === 0) ? '∞' : cap.total_max_streams}` : '--'}</span><span class="stat-s">${cap && cap.status === 'ok' ? `${cap.total_available_streams ?? 0} available` : 'Standalone'}</span></div>
                    </div>
                    ${provHtml}
                `;
            } else if (activeModal.type === 'ratio') {
                const st = data.storage || {};
                setTextIfChanged(dialogEyebrow, 'Efficiency & Lifecycle');
                if (dialogBody._lastStaticKey !== 'ratio-shell') {
                    dialogBody._lastStaticKey = 'ratio-shell';
                    mountRatioModalShell(st);
                    updateRatioLivePanels(st);
                    renderRatioAnalyticsPanels();
                    fetchCacheAnalytics(ratioModalState.compTier, false);
                } else {
                    updateRatioLivePanels(st);
                }
            } else if (activeModal.type === 'storage') {
                const st = data.storage || {};
                const sm = computeStorageMetrics(st, data);
                setTextIfChanged(dialogEyebrow, 'Tiered Storage Health & Paths');
                setTextIfChanged(dialogTitle, `Backend: ${(st.effective_backend || data.storage_backend || 'disk').toUpperCase()}`);

                let blocks = '';

                if (st.s3_enabled) {
                    const sHealthCls = sm.sDanger ? 'pill-red' : 'pill-s3';
                    const sHealthTxt = data.s3_circuit_open ? 'Circuit Open' : (st.s3_healthy === false ? 'Unhealthy' : (sm.sMax > 0 ? `${formatBytes(Math.max(0, sm.sMax - sm.sUsed))} avail` : '∞ avail'));
                    blocks += `
                        <div class="sub-box">
                            <div class="kv-row" style="padding:0;border:none;">
                                <span style="font-family:var(--mono);font-weight:700;color:var(--s3-light);">S3 OBJECT TIER (L2)</span>
                                <span class="pill ${sHealthCls} pill-avail">${sHealthTxt}</span>
                            </div>
                            <div class="tier-track-wrap">
                                <div class="tier-track modal-lg">
                                    <div class="tier-fill ${sm.sDanger ? 'danger' : 's3'}" style="width:${sm.sPct.toFixed(1)}%;" title="S3 Cache · ${formatBytes(sm.sUsed)}${sm.sMax > 0 ? ` / ${formatBytes(sm.sMax)}` : ''}"></div>
                                </div>
                            </div>
                            <div style="font-family:var(--mono);font-size:0.66rem;color:var(--dim);word-break:break-all;">bucket: ${escapeHtmlStr(st.s3_bucket || '--')}${st.s3_endpoint ? ` · ${escapeHtmlStr(st.s3_endpoint)}` : ''} · ${formatFileCount(st.s3_objects)} · ${formatTTLShort(st.cache_max_idle_age_seconds) || 'No TTL'}</div>
                            <div style="font-family:var(--mono);font-size:0.68rem;color:var(--muted);">Used: ${formatBytes(sm.sUsed)}${sm.sMax > 0 ? ` / ${formatBytes(sm.sMax)}` : ' (No S3_MAX_BYTES cap)'}</div>
                            ${data.s3_last_error ? `<div style="font-family:var(--mono);font-size:0.66rem;color:var(--red);">Last Error: ${escapeHtmlStr(data.s3_last_error)}</div>` : ''}
                        </div>
                    `;
                }

                const showSharedCap = sm.sameFS && sm.totalSpan > 0 && (sm.dMax > 0 || sm.dMin > 0);
                const sharedCapPos = showSharedCap ? Math.min(100, (sm.effCap / sm.totalSpan) * 100) : 0;
                const sharedCapCls = (sm.dDanger || sm.dUsed > sm.effCap) ? 'tier-cap-tick danger' : (sm.dBound ? 'tier-cap-tick warn' : 'tier-cap-tick');
                const sharedTmpCls = sm.tmpUsed > 0
                    ? `tier-fill-rtl ${sm.tmpLowShared || sm.tmpPressShared >= 90 ? 'danger' : (sm.tmpTightShared || sm.tmpPressShared >= 75 ? 'warn' : 'tmp')}`
                    : `tier-fill-rtl ${sm.tmpLowShared ? 'danger' : 'tmp'} idle`;
                const sharedTmpTitle = sm.tmpUsed > 0 ? `TMP Scratch · ${formatBytes(sm.tmpUsed)}` : 'TMP Scratch · 0 B (Idle)';

                if (sm.sameFS) {
                    const sharedPillCls = sm.tmpLowShared ? 'pill-red' : 'pill-green';
                    blocks += `
                        <div class="sub-box">
                            <div class="kv-row" style="padding:0;border:none;">
                                <span style="font-family:var(--mono);font-weight:700;color:var(--emerald);">SHARED VOLUME · ${sm.diskLabel} + TMP</span>
                                <span class="pill ${sharedPillCls} pill-avail">${formatBytes(sm.volAvail)} avail</span>
                            </div>
                            <div class="tier-track-wrap">
                                <div class="tier-track modal-lg">
                                    <div class="tier-alloc disk" style="width:${sm.sharedDAllocW.toFixed(1)}%;"></div>
                                    <div class="tier-fill ${sm.dDanger ? 'danger' : 'disk'}" style="width:${sm.sharedDFillW.toFixed(1)}%;" title="${sm.diskLabelTitle} Used · ${formatBytes(sm.dUsed)}"></div>
                                    <div class="${sharedTmpCls}" style="display:block;right:${sm.sharedTmpRight.toFixed(1)}%;width:${sm.sharedTmpW.toFixed(1)}%;" title="${sharedTmpTitle}"></div>
                                    ${sm.sharedResW > 0 ? `<div class="tier-res${sm.tmpLowShared ? ' danger' : ''}" style="width:${sm.sharedResW.toFixed(1)}%;" title="OS Reserve · ${formatBytes(sm.tmpMin)}"></div>` : ''}
                                    ${showSharedCap ? `<div class="${sharedCapCls}" style="display:block;left:${sharedCapPos >= 99.5 ? 'calc(100% - 2px)' : `${sharedCapPos.toFixed(1)}%`};" title="${sm.diskLabelTitle} Effective Max · ${formatBytes(sm.effCap)}"></div>` : ''}
                                </div>
                            </div>
                            <div class="bar-labels-track" id="modal-storage-shared-labels">
                                <span class="bar-lbl ${sm.dDanger ? 'bar-lbl-danger' : 'bar-lbl-disk'}" id="modal-storage-lbl-disk">${sm.diskLabelTitle} ${formatBytes(sm.dUsed)}</span>
                                <span class="bar-lbl ${sm.tmpLowShared || sm.tmpPressShared >= 90 ? 'bar-lbl-danger' : (sm.tmpTightShared || sm.tmpPressShared >= 75 ? 'bar-lbl-warn' : 'bar-lbl-tmp')}" id="modal-storage-lbl-tmp">Tmp ${formatBytes(sm.tmpUsed)}</span>
                                <span class="bar-lbl ${sm.tmpLowShared ? 'bar-lbl-danger' : 'bar-lbl-res'}" id="modal-storage-lbl-res"${sm.tmpMin > 0 ? '' : ' style="display:none;"'}>Res ${formatBytes(sm.tmpMin)}</span>
                            </div>
                            <div class="modal-bar-legend">
                                ${showSharedCap ? `<span style="color:var(--emerald);">┃ Eff Max ${formatBytes(sm.effCap)}</span>` : ''}
                                ${sm.tmpMin > 0 ? `<span style="color:var(--amber);">/// Reserve ${formatBytes(sm.tmpMin)}</span>` : ''}
                                <span>Used ${formatBytes(sm.combinedUsed)} / ${formatBytes(sm.usableSpan)} available</span>
                            </div>
                        </div>
                    `;
                }

                if (st.cache_enabled) {
                    const dHealthCls = sm.dDanger ? 'pill-red' : 'pill-green';
                    const dHealthTxt = data.nas_circuit_open ? 'Circuit Open' : (st.cache_healthy === false ? 'Unhealthy' : `${formatBytes(sm.dHeadroom)} avail`);
                    const showSepCap = !sm.sameFS && sm.dMax > 0 && sm.sepDSpan > 0;
                    const sepCapPos = showSepCap ? Math.min(100, (sm.effCap / sm.sepDSpan) * 100) : 0;
                    const sepCapCls = (sm.dDanger || sm.dUsed > sm.effCap) ? 'tier-cap-tick danger' : (sm.dBound ? 'tier-cap-tick warn' : 'tier-cap-tick');

                    blocks += `
                        <div class="sub-box">
                            <div class="kv-row" style="padding:0;border:none;">
                                <span style="font-family:var(--mono);font-weight:700;color:var(--emerald);">${sm.diskLabel} CACHE (L1)${sm.sameFS ? ' · SHARED VOLUME' : ''}</span>
                                <span class="pill ${dHealthCls} pill-avail">${dHealthTxt}</span>
                            </div>
                            ${!sm.sameFS ? `
                                <div class="tier-track-wrap">
                                    <div class="tier-track modal-lg">
                                        <div class="tier-alloc disk" style="width:${sm.sepDAllocW.toFixed(1)}%;"></div>
                                        <div class="tier-fill ${sm.dDanger ? 'danger' : 'disk'}" style="width:${sm.sepDFillW.toFixed(1)}%;" title="${sm.diskLabelTitle} Used · ${formatBytes(sm.dUsed)}"></div>
                                        ${sm.sepDResW > 0 ? `<div class="tier-res${sm.dDanger ? ' danger' : ''}" style="width:${sm.sepDResW.toFixed(1)}%;" title="${sm.diskLabelTitle} Reserve · ${formatBytes(sm.dMin)}"></div>` : ''}
                                        ${showSepCap ? `<div class="${sepCapCls}" style="display:block;left:${sepCapPos >= 99.5 ? 'calc(100% - 2px)' : `${sepCapPos.toFixed(1)}%`};" title="${sm.diskLabelTitle} Effective Max · ${formatBytes(sm.effCap)}"></div>` : ''}
                                    </div>
                                </div>
                                <div class="modal-bar-legend">
                                    <span style="color:var(--emerald);">┃ Eff Max ${formatBytes(sm.effCap)}</span>
                                    ${sm.dMin > 0 ? `<span style="color:var(--amber);">/// Reserve ${formatBytes(sm.dMin)}</span>` : ''}
                                </div>
                            ` : ''}
                            <div style="font-family:var(--mono);font-size:0.66rem;color:var(--dim);word-break:break-all;">${escapeHtmlStr(st.cache_dir || '--')}${st.cache_fs_type ? ` (${escapeHtmlStr(st.cache_fs_type)})` : ''} · ${formatFileCount(st.cache_objects)} · ${formatTTLShort(st.cache_max_idle_age_seconds) || 'No TTL'}</div>
                            <div style="font-family:var(--mono);font-size:0.68rem;color:var(--muted);display:flex;justify-content:space-between;flex-wrap:wrap;gap:6px;">
                                <span>Used: ${formatBytes(sm.dUsed)} / Eff Cap: ${formatBytes(sm.effCap)}${sm.dMax > 0 ? ` (Max ${formatBytes(sm.dMax)})` : ''}</span>
                                <span>${sm.sameFS && sm.dCushion > 0 ? `Free ${formatBytes(sm.dFree)} − ${formatBytes(sm.dMin)} (${formatBytes(sm.tmpMin)} OS + ${formatBytes(sm.dCushion)} cushion) = ${formatBytes(sm.dAvail)}` : `Free ${formatBytes(sm.dFree)} − ${formatBytes(sm.dMin)} res = ${formatBytes(sm.dAvail)}`}</span>
                            </div>
                            ${st.s3_enabled ? `<div style="font-family:var(--mono);font-size:0.67rem;color:var(--s3-light);">Hybrid: Lifecycle Pre-Stage · Pre-Staged on S3: ${formatBytes(sm.l1BackedBytes)} (${formatFileCount(sm.l1BackedObjects)}) · Eviction Policy: ${escapeHtmlStr((st.eviction_policy || 'scored').toUpperCase())}</div>` : `<div style="font-family:var(--mono);font-size:0.67rem;color:var(--muted);">Eviction Policy: ${escapeHtmlStr((st.eviction_policy || 'scored').toUpperCase())}</div>`}
                            ${data.nas_last_error ? `<div style="font-family:var(--mono);font-size:0.66rem;color:var(--red);">Last Error: ${escapeHtmlStr(data.nas_last_error)}</div>` : ''}
                        </div>
                    `;
                }

                const tmpNonRes = sm.sameFS
                    ? Math.max(0, (sm.tmpUsed + sm.dUsed + sm.tmpFree) - sm.tmpMin)
                    : Math.max(0, (sm.tmpUsed + sm.tmpFree) - sm.tmpMin);

                blocks += `
                    <div class="sub-box">
                        <div class="kv-row" style="padding:0;border:none;">
                            <span style="font-family:var(--mono);font-weight:700;color:var(--cyan);">TMP SCRATCH${sm.sameFS ? ' · SHARED VOLUME' : ''}</span>
                            <span class="pill ${sm.tmpLow ? 'pill-red' : 'pill-cyan'} pill-avail">${formatBytes(sm.tmpAvail)} avail</span>
                        </div>
                        ${!sm.sameFS ? `
                            <div class="tier-track-wrap">
                                <div class="tier-track modal-lg">
                                    <div class="tier-alloc tmp" style="width:${sm.tmpAllocW.toFixed(1)}%;"></div>
                                    <div class="tier-fill ${sm.tmpLow || sm.tmpPress >= 90 ? 'danger' : (sm.tmpTight || sm.tmpPress >= 75 ? 'warn' : 'tmp')}" style="width:${sm.tmpFillW.toFixed(1)}%;" title="TMP Scratch · ${formatBytes(sm.tmpUsed)}"></div>
                                    ${sm.tmpResW > 0 ? `<div class="tier-res${sm.tmpLow ? ' danger' : ''}" style="width:${sm.tmpResW.toFixed(1)}%;" title="TMP Reserve · ${formatBytes(sm.tmpMin)}"></div>` : ''}
                                </div>
                            </div>
                        ` : ''}
                        <div style="font-family:var(--mono);font-size:0.66rem;color:var(--dim);word-break:break-all;">${escapeHtmlStr(st.tmp_dir || '--')}${st.tmp_fs_type ? ` (${escapeHtmlStr(st.tmp_fs_type)})` : ''} · ${formatFileCount(st.tmp_objects)}${st.tmp_file_max_bytes > 0 ? ` · ${formatBytes(st.tmp_file_max_bytes)}/file max` : ''}</div>
                        <div style="font-family:var(--mono);font-size:0.68rem;color:var(--muted);display:flex;justify-content:space-between;flex-wrap:wrap;gap:6px;">
                            <span>Used: ${formatBytes(sm.tmpUsed)} / ${sm.sameFS ? 'Shared Available' : 'Available'}: ${formatBytes(tmpNonRes)}</span>
                            <span>Free ${formatBytes(sm.tmpFree)} − ${formatBytes(sm.tmpMin)} res = ${formatBytes(sm.tmpAvail)}</span>
                        </div>
                    </div>
                `;

                dialogBody.innerHTML = blocks;
                if (sm.sameFS) {
                    layoutBarLabels(document.getElementById('modal-storage-shared-labels'), [
                        { el: document.getElementById('modal-storage-lbl-disk'), visible: true, anchorPct: 0, align: 'left' },
                        { el: document.getElementById('modal-storage-lbl-tmp'), visible: true, anchorPct: Math.max(0, 100 - sm.sharedResW), align: 'right' },
                        { el: document.getElementById('modal-storage-lbl-res'), visible: sm.tmpMin > 0, anchorPct: 100, align: 'right' },
                    ], 8);
                }
            } else if (activeModal.type === 'pipeline') {
                setTextIfChanged(dialogEyebrow, 'Background Pipeline · Live SSE');
                setTextIfChanged(dialogTitle, 'Prehydrations, Tier Transfers & Probes');

                if (dialogBody.dataset.modalShell !== 'pipeline') {
                    dialogBody.dataset.modalShell = 'pipeline';
                    dialogBody.innerHTML = `
                        <div id="pipe-sec-pre">
                            <div class="sec-lbl"><span data-pipe-lbl="pre">Active Prehydrations (0)</span><span>Background</span></div>
                            <div data-pipe-list="pre"></div>
                        </div>
                        <div id="pipe-sec-queue">
                            <div class="sec-lbl"><span data-pipe-lbl="queue">Queued Prehydrations (0)</span><span>Waiting for capacity</span></div>
                            <div data-pipe-list="queue"></div>
                        </div>
                        <div id="pipe-sec-transfers">
                            <div class="sec-lbl"><span data-pipe-lbl="transfers">Storage Tier Transfers &amp; Commits (0)</span><span>0 IPTV slots</span></div>
                            <div data-pipe-list="transfers"></div>
                        </div>
                        <div id="pipe-sec-probes">
                            <div class="sec-lbl"><span data-pipe-lbl="probes">In-Memory Probe Buffers (0)</span><span style="color:var(--amber)" data-pipe-lbl="probe-ram">0 B RAM</span></div>
                            <div data-pipe-list="probes"></div>
                        </div>
                    `;
                }

                // 1. Active Prehydrations (keyed in-place reconciliation so buttons & animations stay intact)
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="pre"]'), `Active Prehydrations (${part.pipelinePrehydrations.length})`);
                const preList = dialogBody.querySelector('[data-pipe-list="pre"]');
                if (preList) {
                    if (part.pipelinePrehydrations.length === 0) {
                        const emptyHtml = `<div class="sub-box" style="color:var(--dim);font-size:0.74rem;">No active prehydrations running.</div>`;
                        if (preList._lastEmpty !== true) {
                            preList._lastEmpty = true;
                            preList.innerHTML = emptyHtml;
                        }
                    } else {
                        if (preList._lastEmpty) {
                            preList._lastEmpty = false;
                            preList.innerHTML = '';
                        }
                        const existingPre = new Map();
                        preList.querySelectorAll('[data-pipe-card-key]').forEach(el => {
                            existingPre.set(el.dataset.pipeCardKey, el);
                        });
                        const desiredKeys = new Set();
                        part.pipelinePrehydrations.forEach((f, idx) => {
                            desiredKeys.add(f.key);
                            let card = existingPre.get(f.key);
                            if (!card) {
                                card = document.createElement('div');
                                card.className = 'sub-box';
                                card.style.marginBottom = '8px';
                                card.dataset.pipeCardKey = f.key;
                                card.innerHTML = `
                                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
                                        <div style="display:flex;align-items:center;gap:6px;min-width:0;">
                                            <span class="type-chip" data-pipe-role="badge" style="display:none;"></span>
                                            <span style="font-weight:600;font-size:0.8rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;" data-pipe-role="label"></span>
                                            <span style="font-family:var(--mono);font-size:0.66rem;color:var(--muted);" data-pipe-role="size"></span>
                                        </div>
                                        <div style="display:flex;align-items:center;gap:5px;flex-shrink:0;">
                                            <span data-pipe-role="status"></span>
                                            <span class="pill pill-cyan pill-spd" data-pipe-role="speed"></span>
                                        </div>
                                    </div>
                                    <div class="stream-canvas-wrap" style="height:10px;"><canvas class="stream-canvas pipe-canvas" data-pipe-kind="pre" data-pipe-key="${escapeHtmlStr(f.key)}" style="height:10px;"></canvas></div>
                                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
                                        <span style="font-family:var(--mono);font-size:0.66rem;color:var(--muted);" data-pipe-role="meta"></span>
                                        <div style="display:flex;gap:6px;">
                                            <button type="button" class="btn-action" style="padding:3px 8px;font-size:0.66rem;" data-action="open-stream" data-key="${escapeHtmlStr(f.key)}">Inspect</button>
                                            <button type="button" class="btn-action primary" style="padding:3px 8px;font-size:0.66rem;" data-pipe-role="add-worker" data-action="add-worker" data-key="${escapeHtmlStr(f.key)}">+ Worker</button>
                                            <button type="button" class="btn-action danger" style="padding:3px 8px;font-size:0.66rem;" data-action="cancel-hydration" data-key="${escapeHtmlStr(f.key)}">Cancel</button>
                                        </div>
                                    </div>
                                `;
                            }
                            const ident = formatMediaIdentity(f);
                            const st = formatHydrationStatus(f);
                            const maxW = f.max_workers || 2;
                            const canAdd = (f.can_add_worker !== undefined) ? Boolean(f.can_add_worker) : (f.active_writer && !f.is_yielding && (f.active_workers || 0) < maxW && (!f.starving_queue || f.starving_queue.length === 0));

                            const badgeEl = card.querySelector('[data-pipe-role="badge"]');
                            if (badgeEl) {
                                const nextDisp = ident.badge ? '' : 'none';
                                if (badgeEl.style.display !== nextDisp) badgeEl.style.display = nextDisp;
                                setTextIfChanged(badgeEl, ident.badge || '');
                            }
                            setTextIfChanged(card.querySelector('[data-pipe-role="label"]'), ident.label);
                            setTextIfChanged(card.querySelector('[data-pipe-role="size"]'), formatBytes(f.total_size));

                            const statusEl = card.querySelector('[data-pipe-role="status"]');
                            if (statusEl) {
                                const statusKey = `${st.pillClass}|${st.label}|${st.pct || ''}|${st.text || ''}`;
                                if (statusEl._lastStatusKey !== statusKey) {
                                    statusEl._lastStatusKey = statusKey;
                                    statusEl.innerHTML = renderStatusPillHtml(st);
                                }
                            }
                            setTextIfChanged(card.querySelector('[data-pipe-role="speed"]'), `${formatBytes(f.download_speed || 0)}/s`);
                            setTextIfChanged(card.querySelector('[data-pipe-role="meta"]'), `Target: ${(f.staging_target || f.target_tier || 'disk').toUpperCase()} · ${f.active_workers || 0}/${maxW} workers`);

                            const addBtn = card.querySelector('[data-pipe-role="add-worker"]');
                            if (addBtn) {
                                const nextBtnDisp = maxW > 1 ? '' : 'none';
                                if (addBtn.style.display !== nextBtnDisp) addBtn.style.display = nextBtnDisp;
                                const shouldDisable = !canAdd || pendingAddWorkerKeys.has(f.key);
                                if (addBtn.disabled !== shouldDisable) addBtn.disabled = shouldDisable;
                                const nextTitle = f.add_worker_block_reason || '';
                                if (addBtn.title !== nextTitle) addBtn.title = nextTitle;
                            }

                            const refNode = preList.children[idx];
                            if (refNode !== card) {
                                preList.insertBefore(card, refNode || null);
                            }
                            const cv = card.querySelector('canvas.pipe-canvas');
                            if (cv) {
                                renderStreamBar(cv, { file: f, sessions: [], totalSize: f.total_size, trackHeight: 7, dotRadius: 4 });
                            }
                        });
                        existingPre.forEach((el, k) => {
                            if (!desiredKeys.has(k)) el.remove();
                        });
                    }
                }

                // 2. Queued Prehydrations
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="queue"]'), `Queued Prehydrations (${part.queuedPrehydrations.length})`);
                const queueList = dialogBody.querySelector('[data-pipe-list="queue"]');
                if (queueList) {
                    const queueHtml = part.queuedPrehydrations.length === 0
                        ? `<div class="sub-box" style="color:var(--dim);font-size:0.74rem;">Prehydration queue is empty.</div>`
                        : `<div class="kv-list">` + part.queuedPrehydrations.map((qt, i) => {
                            const ident = formatMediaIdentity(qt);
                            const retryNote = qt.not_before && qt.not_before > Math.floor(Date.now() / 1000)
                                ? `Retry in ${formatDurationCompact(qt.not_before - Math.floor(Date.now() / 1000))}`
                                : (i === 0 ? 'Next in queue' : `Queued #${i + 1}`);
                            return `<div class="kv-row"><span style="display:flex;align-items:center;gap:6px;">${ident.badge ? `<span class="type-chip">${ident.badge}</span>` : ''}<b style="color:var(--text)">${escapeHtmlStr(ident.label)}</b></span><span style="font-size:0.68rem;color:var(--muted)">${retryNote}</span></div>`;
                        }).join('') + `</div>`;
                    if (queueList._lastHtml !== queueHtml) {
                        queueList._lastHtml = queueHtml;
                        queueList.innerHTML = queueHtml;
                    }
                }

                // 3. Storage Tier Transfers (keyed in-place reconciliation)
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="transfers"]'), `Storage Tier Transfers & Commits (${part.pipelineTransfers.length})`);
                const trList = dialogBody.querySelector('[data-pipe-list="transfers"]');
                if (trList) {
                    if (part.pipelineTransfers.length === 0) {
                        const emptyHtml = `<div class="sub-box" style="color:var(--dim);font-size:0.74rem;">No background demotions, backups, or recomposes active.</div>`;
                        if (trList._lastEmpty !== true) {
                            trList._lastEmpty = true;
                            trList.innerHTML = emptyHtml;
                        }
                    } else {
                        if (trList._lastEmpty) {
                            trList._lastEmpty = false;
                            trList.innerHTML = '';
                        }
                        const existingTr = new Map();
                        trList.querySelectorAll('[data-pipe-tr-key]').forEach(el => {
                            existingTr.set(el.dataset.pipeTrKey, el);
                        });
                        const desiredTrKeys = new Set();
                        part.pipelineTransfers.forEach((tr, idx) => {
                            desiredTrKeys.add(tr.key);
                            let card = existingTr.get(tr.key);
                            if (!card) {
                                card = document.createElement('div');
                                card.className = 'sub-box';
                                card.style.marginBottom = '8px';
                                card.dataset.pipeTrKey = tr.key;
                                card.innerHTML = `
                                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
                                        <div style="display:flex;align-items:center;gap:6px;min-width:0;">
                                            <span class="type-chip" data-pipe-role="kind"></span>
                                            <span style="font-weight:600;font-size:0.8rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;" data-pipe-role="label"></span>
                                            <span style="font-family:var(--mono);font-size:0.66rem;color:var(--muted);" data-pipe-role="size"></span>
                                        </div>
                                        <div style="display:flex;align-items:center;gap:5px;flex-shrink:0;">
                                            <span data-pipe-role="status"></span>
                                            <span class="pill pill-s3 pill-spd-up" data-pipe-role="speed" style="display:none;"></span>
                                        </div>
                                    </div>
                                    <div class="stream-canvas-wrap" style="height:10px;"><canvas class="stream-canvas pipe-canvas" data-pipe-kind="tr" data-pipe-key="${escapeHtmlStr(tr.key)}" style="height:10px;"></canvas></div>
                                    <div style="display:flex;justify-content:space-between;font-family:var(--mono);font-size:0.66rem;color:var(--muted);">
                                        <span data-pipe-role="parts"></span>
                                        <span data-pipe-role="stage"></span>
                                    </div>
                                `;
                            }
                            const ident = formatMediaIdentity(tr);
                            const st = formatHydrationStatus(tr);
                            const cp = tr.commit_progress || {};
                            const kindChip = tr.transfer_kind === 'backup' ? 'S3 PRE-STAGE' : (tr.transfer_kind === 'demote' ? 'L1 → S3' : 'COMMIT');
                            const partsStr = tr.total_chunks > 0 ? `${tr.staged_chunks || cp.completed || 0} / ${tr.total_chunks} parts` : `${cp.completed || 0} / ${cp.total || 1}`;

                            setTextIfChanged(card.querySelector('[data-pipe-role="kind"]'), kindChip);
                            setTextIfChanged(card.querySelector('[data-pipe-role="label"]'), ident.label);
                            setTextIfChanged(card.querySelector('[data-pipe-role="size"]'), formatBytes(tr.total_size));

                            const statusEl = card.querySelector('[data-pipe-role="status"]');
                            if (statusEl) {
                                const statusKey = `${st.pillClass}|${st.label}|${st.pct || ''}|${st.text || ''}`;
                                if (statusEl._lastStatusKey !== statusKey) {
                                    statusEl._lastStatusKey = statusKey;
                                    statusEl.innerHTML = renderStatusPillHtml(st);
                                }
                            }
                            const spdEl = card.querySelector('[data-pipe-role="speed"]');
                            if (spdEl) {
                                const showSpd = (tr.download_speed || 0) > 0;
                                const nextDisp = showSpd ? '' : 'none';
                                if (spdEl.style.display !== nextDisp) spdEl.style.display = nextDisp;
                                if (showSpd) setTextIfChanged(spdEl, `↑${formatBytes(tr.download_speed)}/s`);
                            }
                            setTextIfChanged(card.querySelector('[data-pipe-role="parts"]'), partsStr);
                            setTextIfChanged(card.querySelector('[data-pipe-role="stage"]'), `Stage: ${(cp.stage || 'uploading').toUpperCase()}`);

                            const refNode = trList.children[idx];
                            if (refNode !== card) {
                                trList.insertBefore(card, refNode || null);
                            }
                            const cv = card.querySelector('canvas.pipe-canvas');
                            if (cv) {
                                renderStreamBar(cv, { file: tr, sessions: [], totalSize: tr.total_size, trackHeight: 7, dotRadius: 4 });
                            }
                        });
                        existingTr.forEach((el, k) => {
                            if (!desiredTrKeys.has(k)) el.remove();
                        });
                    }
                }

                // 4. Probe Buffers
                const totalProbeRAM = part.probeBuffers.reduce((a, p) => a + (p.ram_bytes || 0), 0);
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="probes"]'), `In-Memory Probe Buffers (${part.probeBuffers.length})`);
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="probe-ram"]'), `${formatBytes(totalProbeRAM)} RAM`);
                const probeList = dialogBody.querySelector('[data-pipe-list="probes"]');
                if (probeList) {
                    const probeHtml = part.probeBuffers.length === 0
                        ? `<div class="sub-box" style="color:var(--dim);font-size:0.74rem;">No in-memory probe buffers held.</div>`
                        : part.probeBuffers.map(p => {
                            const ident = formatMediaIdentity(p);
                            return `
                                <div class="sub-box" style="margin-bottom:8px;gap:4px;">
                                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
                                        <span style="display:flex;align-items:center;gap:6px;min-width:0;"><span class="type-chip">PROBE</span><b style="font-size:0.78rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${escapeHtmlStr(ident.label)}</b></span>
                                        <span class="pill pill-amber">Idle <span class="num-slot num-dur">${formatDurationCompact(p.idle_seconds)}</span> / 15m</span>
                                    </div>
                                    <div style="font-family:var(--mono);font-size:0.66rem;color:var(--muted);">RAM: ${formatBytes(p.ram_bytes || 0)} · Media Size: ${formatBytes(p.total_size || 0)}${p.next_urls && p.next_urls.length ? ` · +${p.next_urls.length} next` : ''}</div>
                                </div>
                            `;
                        }).join('');
                    if (probeList._lastHtml !== probeHtml) {
                        probeList._lastHtml = probeHtml;
                        probeList.innerHTML = probeHtml;
                    }
                }
            } else if (activeModal.type === 'stream') {
                const key = activeModal.key;
                const file = part.filesByKey[key] || null;
                const attached = part.sessionsByKey[key] || [];
                const rep = file || attached[0];
                if (!rep) {
                    setTextIfChanged(dialogEyebrow, 'Stream Inspector');
                    setTextIfChanged(dialogTitle, 'Stream Completed / Closed');
                    dialogBody.innerHTML = `<div class="sub-box" style="color:var(--muted);font-size:0.78rem;">This stream or hydration is no longer active.</div>`;
                    return;
                }

                const ident = formatMediaIdentity(rep);
                const cacheInfo = resolveStreamCacheState(file, attached, data.storage_backend);
                const isCompletedCached = cacheInfo.isCompletedCached;
                const cacheTier = cacheInfo.cacheTier;
                const anyActiveViewer = attached.some(s => (s.active_conns || 0) > 0);
                setTextIfChanged(dialogEyebrow, file ? 'Hydration & Stream Inspector · Live SSE' : (isCompletedCached ? 'Cached Stream Inspector · Live SSE' : 'Stream Inspector · Live SSE'));
                setTextIfChanged(dialogTitle, `${ident.badge ? `[${ident.badge}] ` : ''}${ident.label}`);

                let statusBadge = `<span class="pill ${cacheTier === 's3' ? 'pill-s3-dark' : 'pill-green'}">Cached · ${cacheTier.toUpperCase()}</span>`;
                let speedBadge = '';
                if (!file && !isCompletedCached) {
                    statusBadge = `<span class="pill ${anyActiveViewer ? 'pill-neutral' : 'pill-amber'}">${anyActiveViewer ? 'Uncached' : 'Idle · Uncached'}</span>`;
                } else if (!isCompletedCached && file) {
                    const st = formatHydrationStatus(file);
                    statusBadge = renderStatusPillHtml(st);
                    speedBadge = `<span class="pill pill-cyan pill-speed-detail"><span class="num-slot num-spd">${formatBytes(file.download_speed || 0)}/s</span><span class="pill-sub-avg">(Avg <span class="num-slot num-spd">${formatBytes(file.avg_download_speed || 0)}/s</span>)</span></span>`;
                }

                let targetLabel = (cacheTier || 'uncached').toUpperCase();
                if (file) {
                    if (file.staging_target === 'nas') targetLabel = 'DISK (NAS Staged)';
                    else if (file.staging_target === 's3') targetLabel = 'S3 (Direct Staged)';
                }

                const totalSize = (file && file.total_size) || (attached[0] && attached[0].total_size) || 0;
                const downloaded = file ? (file.downloaded_bytes || 0) : (isCompletedCached ? totalSize : 0);

                let rangeReadoutLeft = '';
                let rangeReadoutRight = '';
                if (isCompletedCached) {
                    rangeReadoutRight = cacheTier === 's3' ? 'S3 Monolithic Cache' : 'Local Disk Cache';
                    if (attached.length > 0) {
                        const playOff = attached[0].offset || 0;
                        const playPct = totalSize > 0 ? ((playOff / totalSize) * 100).toFixed(1) : '0.0';
                        const viewersNote = attached.length > 1 ? ` · ${attached.length} viewers` : '';
                        rangeReadoutLeft = `Playback: <b style="color:var(--text)"><span class="num-slot num-bytes">${formatBytes(playOff)}</span> (<span class="num-slot num-pct">${playPct}%</span>)</b>${viewersNote}`;
                    } else {
                        rangeReadoutLeft = `Cached: <b style="color:var(--text)"><span class="num-slot num-bytes">${formatBytes(totalSize)}</span> (<span class="num-slot num-pct">100.0%</span>)</b>`;
                    }
                } else if (file && (file.upstream_status === 'Committing' || file.transfer_kind === 'demote' || file.transfer_kind === 'backup')) {
                    const cp = file.commit_progress;
                    let stageLabel = 'Commit';
                    if (file.transfer_kind === 'demote') {
                        stageLabel = cp && cp.stage === 'finalizing' ? 'S3 Demote (Finalizing)' : 'S3 Demote';
                    } else if (file.transfer_kind === 'backup') {
                        stageLabel = cp && cp.stage === 'finalizing' ? 'S3 Backup (Finalizing)' : 'S3 Backup';
                    } else if (cp && cp.stage === 'uploading') {
                        stageLabel = 'S3 Upload';
                    } else if (cp && cp.stage === 'recomposing') {
                        stageLabel = 'S3 Recompose';
                    } else if (cp && cp.stage === 'staging') {
                        stageLabel = 'NAS Stage';
                    } else if (cp && cp.stage === 'finalizing') {
                        stageLabel = file.staging_target === 'nas' ? 'NAS Finalizing' : 'S3 Finalizing';
                    }
                    if (cp && cp.total > 0) {
                        if (cp.stage === 'finalizing' && cp.total <= 1) {
                            rangeReadoutLeft = `${stageLabel}: <b style="color:var(--text)"><span class="num-slot num-pct">100.0%</span></b>`;
                        } else {
                            const done = cp.completed || 0;
                            const phasePct = ((done / cp.total) * 100).toFixed(1);
                            rangeReadoutLeft = `${stageLabel}: <b style="color:var(--text)">${done} / ${cp.total} parts (<span class="num-slot num-pct">${phasePct}%</span>)</b>`;
                        }
                    } else {
                        const pct = totalSize > 0 ? ((downloaded / totalSize) * 100).toFixed(1) : '0.0';
                        rangeReadoutLeft = `${stageLabel}: <b style="color:var(--text)"><span class="num-slot num-bytes">${formatBytes(downloaded)}</span> (<span class="num-slot num-pct">${pct}%</span>)</b>`;
                    }
                    if (file.transfer_kind === 'demote' || file.transfer_kind === 'backup') {
                        rangeReadoutRight = cp && cp.stage === 'finalizing' ? 'S3 Finalizing + Local L1' : 'Local L1 → S3';
                    } else {
                        rangeReadoutRight = targetLabel;
                    }
                } else if (file) {
                    const dlPct = totalSize > 0 ? ((downloaded / totalSize) * 100).toFixed(1) : '0.0';
                    let playSuffix = '';
                    if (attached.length > 0 && totalSize > 0) {
                        const playPct = (((attached[0].offset || 0) / totalSize) * 100).toFixed(1);
                        playSuffix = ` · Playback: <b style="color:var(--text)"><span class="num-slot num-pct">${playPct}%</span></b>${attached.length > 1 ? ` (${attached.length} viewers)` : ''}`;
                    }
                    rangeReadoutLeft = `Cached: <b style="color:var(--text)"><span class="num-slot num-bytes">${formatBytes(downloaded)}</span> (<span class="num-slot num-pct">${dlPct}%</span>)</b>${playSuffix}`;
                    const statusWord = file.upstream_status === 'Pending Recompose'
                        ? 'Pending Recompose'
                        : ((file.is_yielding || file.upstream_status === 'Yielding')
                            ? 'Yielding'
                            : ((file.is_prehydrating || file.upstream_status === 'Prehydrating') ? 'Prehydrating' : 'Hydrating'));
                    rangeReadoutRight = `${statusWord} · ${targetLabel}`;
                } else {
                    if (attached.length > 0) {
                        const playOff = attached[0].offset || 0;
                        const playPct = totalSize > 0 ? ((playOff / totalSize) * 100).toFixed(1) : '0.0';
                        const viewersNote = attached.length > 1 ? ` · ${attached.length} viewers` : '';
                        rangeReadoutLeft = `Playback: <b style="color:var(--text)"><span class="num-slot num-bytes">${formatBytes(playOff)}</span> (<span class="num-slot num-pct">${playPct}%</span>)</b>${viewersNote}`;
                    } else {
                        rangeReadoutLeft = `Not cached`;
                    }
                    rangeReadoutRight = 'Not Cached';
                }

                let telemetryGrid = '';
                if (file) {
                    const tmpLimit = file.tmp_scratch_max_bytes > 0 ? ` / ${formatBytes(file.tmp_scratch_max_bytes)}` : '';
                    const chunkInfo = file.total_chunks > 0 ? `${file.staged_chunks || 0} / ${file.total_chunks} (${(file.staging_target || 'chunks').toUpperCase()})` : 'Direct / N/A';
                    const clientSummary = file.active_clients === 0 && file.live_hold_remaining_sec > 0
                        ? `0 (Grace ${formatDurationCompact(file.live_hold_remaining_sec)})`
                        : `${file.active_clients || 0}`;
                    telemetryGrid = `
                        <div class="stat-grid">
                            <div class="stat-box"><span class="stat-k">Downloaded</span><span class="stat-v">${formatBytes(downloaded)} / ${formatBytes(totalSize)}</span><span class="stat-s">Target: ${targetLabel}</span></div>
                            <div class="stat-box"><span class="stat-k">RAM LiveBuffer</span><span class="stat-v" style="color:var(--cyan)">${formatBytes(file.ram_buffer_bytes || 0)}</span><span class="stat-s">Zero-copy hot edge</span></div>
                            <div class="stat-box"><span class="stat-k">TMP / Disk</span><span class="stat-v" style="color:var(--cyan)">${formatBytes(file.tmp_scratch_bytes || 0)}${tmpLimit}</span><span class="stat-s">Disk: ${formatBytes(file.disk_written_bytes || 0)}</span></div>
                            <div class="stat-box"><span class="stat-k">Chunks Staged</span><span class="stat-v" style="color:var(--s3-light)">${chunkInfo}</span><span class="stat-s">Status: ${escapeHtmlStr(file.upstream_status || 'Downloading')}</span></div>
                            <div class="stat-box"><span class="stat-k">Active Clients</span><span class="stat-v">${clientSummary}</span><span class="stat-s">Reconnects 30s: ${file.connections_last_30s || 0}</span></div>
                            <div class="stat-box"><span class="stat-k">Workers / Queue</span><span class="stat-v">${file.active_workers || 0} / ${file.max_workers || 2}</span><span class="stat-s">${file.observed_cooldown > 0 ? `Cooldown: ${file.observed_cooldown.toFixed(1)}s` : `${file.queued_prehydrations || 0} prehydrations queued`}</span></div>
                        </div>
                    `;
                } else if (isCompletedCached) {
                    telemetryGrid = `
                        <div class="stat-grid">
                            <div class="stat-box"><span class="stat-k">Cache Tier</span><span class="stat-v" style="color:${cacheTier === 's3' ? 'var(--s3-light)' : 'var(--emerald)'}">${cacheTier.toUpperCase()} HIT</span><span class="stat-s">100% cached</span></div>
                            <div class="stat-box"><span class="stat-k">File Size</span><span class="stat-v">${formatBytes(totalSize)}</span><span class="stat-s">Zero upstream load</span></div>
                            <div class="stat-box"><span class="stat-k">Viewers</span><span class="stat-v">${attached.length}</span><span class="stat-s">Grouped below</span></div>
                        </div>
                    `;
                } else {
                    telemetryGrid = `
                        <div class="stat-grid">
                            <div class="stat-box"><span class="stat-k">Cache Tier</span><span class="stat-v" style="color:var(--amber)">UNCACHED</span><span class="stat-s">Not in persistent cache</span></div>
                            <div class="stat-box"><span class="stat-k">File Size</span><span class="stat-v">${formatBytes(totalSize)}</span><span class="stat-s">No active hydration</span></div>
                            <div class="stat-box"><span class="stat-k">Viewers</span><span class="stat-v">${attached.length}</span><span class="stat-s">Grouped below</span></div>
                        </div>
                    `;
                }

                let workersHtml = '';
                if (file && file.workers && file.workers.length > 0) {
                    workersHtml = `
                        <div>
                            <div class="sec-lbl">Upstream Workers (${file.workers.length} / ${file.max_workers || 2})</div>
                            <div class="wk-table">
                                ${file.workers.map(w => {
                                    const stUpper = (w.status || 'connecting').toUpperCase();
                                    const wCls = w.status === 'stalled' ? 'pill-red' : (w.status === 'paused' ? 'pill-cyan' : ((w.status === 'connecting' || w.status === 'retrying') ? 'pill-amber' : 'pill-green'));
                                    const endStr = w.target_end_offset > 0 ? formatBytes(w.target_end_offset) : 'EOF';
                                    return `<div class="wk-row"><span style="font-weight:700;color:${workerColor(w.status)}">#${w.id}</span><span class="pill ${wCls}" style="justify-content:center;">${stUpper}</span><span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">@ <span class="num-slot num-bytes">${formatBytes(w.current_offset)}</span> → ${endStr}</span><span style="text-align:right;color:var(--cyan);">${w.speed > 0 ? `${formatBytes(w.speed)}/s` : '0 B/s'}</span></div>`;
                                }).join('')}
                            </div>
                        </div>
                    `;
                }

                let gapsHtml = '';
                if (file && file.gaps && file.gaps.length > 0) {
                    gapsHtml = `
                        <div>
                            <div class="sec-lbl">Tracked Gaps (${file.gaps.length})</div>
                            <div class="wk-table">
                                ${file.gaps.map((g, idx) => {
                                    const isDead = g.status === 'dead';
                                    const gCls = isDead ? 'pill-red' : 'pill-amber';
                                    const gLbl = isDead ? 'ZERO-FILL' : 'RETRYING';
                                    const spanBytes = Math.max(0, (g.end || 0) - (g.start || 0));
                                    const retryStr = g.retry_in_sec > 0 ? `retry ${g.retry_in_sec}s` : 'due now';
                                    return `<div class="wk-row"><span style="font-weight:700;color:${isDead ? 'var(--red)' : 'var(--amber)'}">G${idx + 1}</span><span class="pill ${gCls}" style="justify-content:center;">${gLbl}</span><span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${formatBytes(g.start)} → ${formatBytes(g.end)} (${formatBytes(spanBytes)})</span><span style="text-align:right;color:var(--muted);">#${g.attempts || 1} · ${retryStr}</span></div>`;
                                }).join('')}
                            </div>
                        </div>
                    `;
                }

                let viewersHtml = '';
                if (attached.length > 0) {
                    viewersHtml = `
                        <div>
                            <div class="sec-lbl">Attached Viewers (${attached.length})</div>
                            <div class="kv-list">
                                ${attached.map(s => {
                                    const pct = totalSize > 0 ? `${((s.offset / totalSize) * 100).toFixed(1)}%` : '--';
                                    const bufStr = (s.buffer_bytes || 0) > 0 ? ` · ◀<span class="num-slot" style="min-inline-size:4.1ch;">${formatCompactBuf(s.buffer_lookback_bytes)}</span>·<span class="num-slot" style="min-inline-size:4.1ch;">${formatCompactBuf(s.buffer_ahead_bytes)}</span>▶` : '';
                                    return `<div class="kv-row" style="cursor:pointer;" data-action="open-session" data-key="${escapeHtmlStr(key)}" data-session-id="${escapeHtmlStr(s.id)}"><span><b style="color:var(--text)">${escapeHtmlStr(s.username || s.remote_addr)}</b> · ${escapeHtmlStr(parseClientApp(s.user_agent))}</span><span>${escapeHtmlStr((s.read_source || cacheTier || 'idle').toUpperCase())}${bufStr} · <span class="num-slot num-pct">${pct}</span> ›</span></div>`;
                                }).join('')}
                            </div>
                        </div>
                    `;
                }

                let nextUrlsHtml = '';
                if (file && file.next_urls && file.next_urls.length > 0) {
                    nextUrlsHtml = `
                        <div>
                            <div class="sec-lbl">Chained Next Prehydration URLs (${file.next_urls.length})</div>
                            <div class="code-box" style="flex-direction:column;gap:4px;color:var(--muted);">
                                ${file.next_urls.map(u => `<div>${escapeHtmlStr(u)}</div>`).join('')}
                            </div>
                        </div>
                    `;
                }

                dialogBody.innerHTML = `
                    <div style="display:flex;gap:7px;flex-wrap:wrap;align-items:center;">
                        ${statusBadge}
                        ${speedBadge}
                        ${!isCompletedCached && file ? `<span class="pill pill-neutral">${targetLabel}</span>` : ''}
                    </div>
                    <div class="sub-box">
                        <div class="sec-lbl" style="margin-bottom:0;"><span>Range Map</span><span>${formatBytes(totalSize)}</span></div>
                        <canvas class="inspector-canvas" id="inspector-range-canvas"></canvas>
                        <div class="range-readout" id="inspector-range-readout">
                            <span>${rangeReadoutLeft}</span>
                            <span style="color:var(--cyan)">${escapeHtmlStr(rangeReadoutRight)}</span>
                        </div>
                    </div>
                    ${telemetryGrid}
                    ${workersHtml}
                    ${gapsHtml}
                    ${viewersHtml}
                    ${nextUrlsHtml}
                    <div>
                        <div class="sec-lbl">Computed Source URL${file && file.upstream_user_agent ? ` · UA: ${escapeHtmlStr(file.upstream_user_agent)}` : ''}</div>
                        <div class="code-box"><span style="flex:1;">${escapeHtmlStr(rep.url || '')}</span><button type="button" class="copy-btn" data-action="copy" data-copy="${escapeHtmlStr(rep.url || '')}">${copyBtnLabel(rep.url || '')}</button></div>
                    </div>
                    <div>
                        <div class="sec-lbl">Cache Key</div>
                        <div class="code-box" style="color:var(--muted);"><span style="flex:1;">${escapeHtmlStr(key)}</span><button type="button" class="copy-btn" data-action="copy" data-copy="${escapeHtmlStr(key)}">${copyBtnLabel(key)}</button></div>
                    </div>
                `;

                const rangeCanvas = document.getElementById('inspector-range-canvas');
                if (rangeCanvas) {
                    renderStreamBar(rangeCanvas, {
                        file,
                        sessions: attached,
                        cacheTier,
                        totalSize,
                        trackHeight: 11,
                        dotRadius: 5.5,
                    });
                }

                if (file && !isCompletedCached) {
                    const isTransfer = file.transfer_kind === 'demote' || file.transfer_kind === 'backup';
                    const maxW = file.max_workers || 2;
                    const activeW = file.active_workers || 0;
                    const hasStarve = file.starving_queue && file.starving_queue.length > 0;
                    const rawSt = file.upstream_status || '';
                    const nonDL = isTransfer || !file.active_writer || file.is_yielding || rawSt === 'Committing' || rawSt === 'Completed' || rawSt === 'Error' || rawSt === 'Pending Recompose' || (totalSize > 0 && downloaded >= totalSize);
                    const canAdd = !nonDL && ((file.can_add_worker !== undefined) ? Boolean(file.can_add_worker) : (maxW > 1 && !hasStarve && activeW < maxW));

                    let btnsHtml = '';
                    if (!isTransfer && maxW > 1) {
                        btnsHtml += `<button type="button" class="btn-action primary" id="modal-add-worker-btn" ${canAdd ? '' : 'disabled'} title="${escapeHtmlStr(file.add_worker_block_reason || '')}" data-action="add-worker" data-key="${escapeHtmlStr(key)}">+ Add Worker</button>`;
                    }
                    if (!isTransfer) {
                        btnsHtml += `<button type="button" class="btn-action danger" data-action="cancel-hydration" data-key="${escapeHtmlStr(key)}">Cancel Hydration</button>`;
                    }
                    if (btnsHtml) {
                        nextFootDisplay = 'flex';
                        nextFootMeta = `Key: ${key.slice(0, 14)}${key.length > 14 ? '…' : ''}`;
                        nextFootActionsHtml = btnsHtml;
                    }
                }
            } else if (activeModal.type === 'session') {
                const sess = part.sessionsById[activeModal.sessionId];
                if (!sess) {
                    setTextIfChanged(dialogEyebrow, 'Session Inspector');
                    setTextIfChanged(dialogTitle, 'Session Disconnected');
                    dialogBody.innerHTML = `<div class="sub-box" style="color:var(--muted);font-size:0.78rem;">This client session has ended or aged out of the live grace window.</div>`;
                    return;
                }
                const ident = formatMediaIdentity(sess);
                const isStarving = sess.starving_offset !== -1 && sess.starving_offset !== undefined;
                const isIdle = !isStarving && sess.active_conns === 0;
                const pct = sess.total_size > 0 ? `${((sess.offset / sess.total_size) * 100).toFixed(1)}%` : '--';
                const rs = (sess.read_source || (sess.in_cache ? (sess.cache_source || 'disk') : 'cdn')).toUpperCase();

                setTextIfChanged(dialogEyebrow, 'Client Session Inspector · Live SSE');
                setTextIfChanged(dialogTitle, `${sess.username || sess.remote_addr} · ${parseClientApp(sess.user_agent)}`);

                let bufGaugeHtml = '';
                if ((sess.buffer_capacity_bytes || 0) > 0 || (sess.buffer_bytes || 0) > 0) {
                    const lbBytes = sess.buffer_lookback_bytes || 0;
                    const ahBytes = sess.buffer_ahead_bytes || 0;
                    const lbCap = sess.buffer_lookback_cap_bytes || Math.max(lbBytes, (sess.buffer_capacity_bytes || 1) * 0.75);
                    const ahCap = sess.buffer_ahead_cap_bytes || Math.max(ahBytes, (sess.buffer_capacity_bytes || 1) * 0.25);
                    const totCap = Math.max(1, lbCap + ahCap);
                    const headPosPct = (lbCap / totCap) * 100;
                    const backW = Math.min(headPosPct, (lbBytes / totCap) * 100);
                    const backLeft = Math.max(0, headPosPct - backW);
                    const aheadW = Math.min(100 - headPosPct, (ahBytes / totCap) * 100);
                    const bufLabel = sess.buffer_kind === 's3_ram' ? 'S3 Sliding RAM Buffer' : 'LiveBuffer RAM Window';

                    bufGaugeHtml = `
                        <div class="zoom-gauge">
                            <div class="sec-lbl" style="margin-bottom:0;"><span style="color:var(--cyan)">${bufLabel}</span><span><span class="num-slot num-bytes">${formatBytes(sess.buffer_bytes || 0)}</span> / ${formatBytes(sess.buffer_capacity_bytes || totCap)}</span></div>
                            <div class="zoom-track">
                                <div class="zoom-back" style="left:${backLeft.toFixed(1)}%;width:${backW.toFixed(1)}%;"></div>
                                <div class="zoom-ahead" style="left:${headPosPct.toFixed(1)}%;width:${aheadW.toFixed(1)}%;"></div>
                                <div class="zoom-head" style="left:${headPosPct.toFixed(1)}%;"></div>
                            </div>
                            <div class="zoom-footer">
                                <span>◀ −<span class="num-slot num-bytes">${formatBytes(lbBytes)}</span> lookback</span>
                                <span>PLAYHEAD (<span class="num-slot num-pct">${pct}</span>)</span>
                                <span>+<span class="num-slot num-bytes">${formatBytes(ahBytes)}</span> ahead ▶</span>
                            </div>
                        </div>
                    `;
                }

                dialogBody.innerHTML = `
                    <div style="display:flex;gap:7px;flex-wrap:wrap;">
                        <span class="pill ${isStarving ? 'pill-red' : (isIdle ? 'pill-amber' : 'pill-green')}">${isStarving ? 'STARVING' : (isIdle ? 'Buffered / Idle' : 'Streaming Active')}</span>
                        <span class="pill pill-cyan">Source: ${escapeHtmlStr(rs)}</span>
                        <span class="pill pill-neutral">${ident.badge ? `${ident.badge} · ` : ''}${escapeHtmlStr(ident.label)}</span>
                    </div>
                    ${bufGaugeHtml}
                    <div class="kv-list">
                        <div class="kv-row"><span>Playback Offset</span><span><span class="num-slot num-bytes">${formatBytes(sess.offset || 0)}</span> / ${formatBytes(sess.total_size || 0)} (<span class="num-slot num-pct">${pct}</span>)</span></div>
                        ${isStarving ? `<div class="kv-row"><span>Starving At</span><span style="color:var(--red)">${formatBytes(sess.starving_offset)}</span></div>` : ''}
                        <div class="kv-row"><span>Client IP</span><span>${escapeHtmlStr(sess.remote_addr || '--')}</span></div>
                        <div class="kv-row"><span>Elapsed Time</span><span>${formatElapsedShort(sess.start_time)}</span></div>
                        <div class="kv-row"><span>Active Sockets</span><span>${sess.active_conns || 0}</span></div>
                        <div class="kv-row"><span>Session ID</span><span style="color:var(--cyan)">${escapeHtmlStr(sess.id)}</span></div>
                    </div>
                    <div>
                        <div class="sec-lbl">Raw User-Agent</div>
                        <div class="code-box" style="color:var(--muted);">${escapeHtmlStr(sess.user_agent || 'Unknown')}</div>
                    </div>
                    <div>
                        <div class="sec-lbl">Streaming URL</div>
                        <div class="code-box"><span style="flex:1;">${escapeHtmlStr(sess.url || '')}</span><button type="button" class="copy-btn" data-action="copy" data-copy="${escapeHtmlStr(sess.url || '')}">${copyBtnLabel(sess.url || '')}</button></div>
                    </div>
                `;

                nextFootDisplay = 'flex';
                nextFootMeta = `Cache Key: ${(sess.key || '').slice(0, 12)}…`;
                nextFootActionsHtml = `<button type="button" class="btn-action primary" data-action="open-stream" data-key="${escapeHtmlStr(sess.key || '')}">Inspect Stream →</button>`;
            } else if (activeModal.type === 'diagnostics') {
                setTextIfChanged(dialogEyebrow, 'Runtime & Diagnostics');
                setTextIfChanged(dialogTitle, 'Skimmarr Debug Endpoints');
                const diagBackend = (data.storage && data.storage.effective_backend) || data.storage_backend || '--';
                const diagKey = `diag|${currentServerInstanceId || '--'}|${diagBackend}`;
                if (dialogBody._lastStaticKey !== diagKey) {
                    dialogBody._lastStaticKey = diagKey;
                    dialogBody.innerHTML = `
                        <div style="display:flex;flex-direction:column;gap:9px;">
                            <a href="/debug/state" target="_blank" rel="noopener" class="diag-link">
                                GET /debug/state
                                <span>Inspect full JSON cache registry, byte ranges, and worker state</span>
                            </a>
                            <a href="/debug/pprof/" target="_blank" rel="noopener" class="diag-link">
                                GET /debug/pprof/
                                <span>Go runtime CPU, goroutine, and heap memory profiler</span>
                            </a>
                            <a href="/api/cache/analytics" target="_blank" rel="noopener" class="diag-link">
                                GET /api/cache/analytics
                                <span>Cache efficiency rollups, composition cohorts, Ghost Cache re-misses &amp; lifecycle history (?tier=all|disk|s3)</span>
                            </a>
                            <a href="/api/cache/simulate" target="_blank" rel="noopener" class="diag-link">
                                GET /api/cache/simulate
                                <span>Chronological trace replay simulator (LRU baseline vs Scored v2 policy on cache_events.jsonl)</span>
                            </a>
                            <a href="/api/cache/simulate/sweep" target="_blank" rel="noopener" class="diag-link">
                                GET /api/cache/simulate/sweep
                                <span>Single-read capacity upgrade sweep across L1/S3 sizing points (LRU vs Scored v2)</span>
                            </a>
                            <a href="/api/sessions" target="_blank" rel="noopener" class="diag-link">
                                GET /api/sessions
                                <span>Active client playback sessions JSON (optional ?user= filter)</span>
                            </a>
                        </div>
                        <div class="kv-list">
                            <div class="kv-row"><span>Server Instance</span><span>${escapeHtmlStr(currentServerInstanceId || '--')}</span></div>
                            <div class="kv-row"><span>Storage Backend</span><span>${escapeHtmlStr(diagBackend)}</span></div>
                        </div>
                    `;
                }
            }

            if (dialogFoot.style.display !== nextFootDisplay) dialogFoot.style.display = nextFootDisplay;
            setTextIfChanged(dialogFootMeta, nextFootMeta);
            if (dialogFootActions._lastHtml !== nextFootActionsHtml) {
                dialogFootActions._lastHtml = nextFootActionsHtml;
                dialogFootActions.innerHTML = nextFootActionsHtml;
            }

            if (!resetScroll && activeModal.type !== 'ratio' && activeModal.type !== 'diagnostics') {
                dialogBody.scrollTop = prevScroll;
            }
        }

        const pendingAddWorkerKeys = new Set();

        // Actions
        async function addHydrationWorker(key, triggerBtn = null) {
            if (!key || pendingAddWorkerKeys.has(key)) return;
            pendingAddWorkerKeys.add(key);
            const btn = triggerBtn || document.getElementById('modal-add-worker-btn');
            if (btn) btn.disabled = true;
            try {
                const response = await adminFetch(`/api/hydration/add-worker?key=${encodeURIComponent(key)}`, { method: 'POST' });
                if (response.ok) {
                    const data = await response.json().catch(() => ({}));
                    const midStr = (data && data.midpoint !== undefined) ? ` at ${formatBytes(data.midpoint)}` : '';
                    appendLog(`[Admin] Spawned additional worker for ${key}${midStr}`);
                } else {
                    alert(`Cannot add worker: ${await response.text()}`);
                }
            } catch (e) {
                alert(`Error adding worker: ${e.message}`);
            } finally {
                pendingAddWorkerKeys.delete(key);
                if (btn && btn.isConnected) {
                    const f = filesByKey[key];
                    const canAdd = f && f.can_add_worker !== undefined ? Boolean(f.can_add_worker) : true;
                    btn.disabled = !canAdd;
                }
            }
        }

        async function cancelHydration(key) {
            const fileData = filesByKey[key];
            const activeClients = (fileData && fileData.active_clients) ? fileData.active_clients : 0;
            let forceQuery = '';
            if (activeClients > 0) {
                if (!confirm(`Warning: ${activeClients} active viewer(s) are currently streaming this file. Cancelling this hydration will interrupt playback and stop downloading. Continue?`)) {
                    return;
                }
                forceQuery = '&force=true';
            }
            try {
                const response = await adminFetch(`/api/hydration/cancel?key=${encodeURIComponent(key)}${forceQuery}`, { method: 'POST' });
                if (response.ok) {
                    appendLog(`[Admin] Cancelled hydration for key: ${key}`);
                    if (activeModal && activeModal.type === 'stream' && activeModal.key === key) closeModal();
                } else {
                    alert(`Failed to cancel hydration: ${await response.text()}`);
                }
            } catch (e) {
                alert(`Error cancelling hydration: ${e.message}`);
            }
        }

