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

                // 4. Probe Buffers (keyed in-place reconciliation so rows never thrash or flicker)
                const totalProbeRAM = part.probeBuffers.reduce((a, p) => a + (p.ram_bytes || 0), 0);
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="probes"]'), `In-Memory Probe Buffers (${part.probeBuffers.length})`);
                setTextIfChanged(dialogBody.querySelector('[data-pipe-lbl="probe-ram"]'), `${formatBytes(totalProbeRAM)} RAM`);
                const probeList = dialogBody.querySelector('[data-pipe-list="probes"]');
                if (probeList) {
                    if (part.probeBuffers.length === 0) {
                        const emptyHtml = `<div class="sub-box" style="color:var(--dim);font-size:0.74rem;">No in-memory probe buffers held.</div>`;
                        if (probeList._lastEmpty !== true) {
                            probeList._lastEmpty = true;
                            probeList.innerHTML = emptyHtml;
                        }
                    } else {
                        if (probeList._lastEmpty) {
                            probeList._lastEmpty = false;
                            probeList.innerHTML = '';
                        }
                        const existingProbes = new Map();
                        probeList.querySelectorAll('[data-pipe-probe-key]').forEach(el => {
                            existingProbes.set(el.dataset.pipeProbeKey, el);
                        });
                        const desiredProbeKeys = new Set();
                        part.probeBuffers.forEach((p, idx) => {
                            desiredProbeKeys.add(p.key);
                            let card = existingProbes.get(p.key);
                            if (!card) {
                                card = document.createElement('div');
                                card.className = 'sub-box';
                                card.style.marginBottom = '8px';
                                card.style.gap = '4px';
                                card.dataset.pipeProbeKey = p.key;
                                card.innerHTML = `
                                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
                                        <span style="display:flex;align-items:center;gap:6px;min-width:0;"><span class="type-chip">PROBE</span><b style="font-size:0.78rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;" data-pipe-role="label"></b></span>
                                        <span class="pill pill-amber">Idle <span class="num-slot num-dur" data-pipe-role="idle"></span> / <span data-pipe-role="max-idle"></span></span>
                                    </div>
                                    <div style="font-family:var(--mono);font-size:0.66rem;color:var(--muted);" data-pipe-role="meta"></div>
                                `;
                            }
                            const ident = formatMediaIdentity(p);
                            const nextNote = p.next_urls && p.next_urls.length ? ` · +${p.next_urls.length} next` : '';
                            setTextIfChanged(card.querySelector('[data-pipe-role="label"]'), ident.label);
                            setTextIfChanged(card.querySelector('[data-pipe-role="idle"]'), formatDurationCompact(p.idle_seconds));
                            setTextIfChanged(card.querySelector('[data-pipe-role="max-idle"]'), formatDurationCompact(p.max_idle_seconds || 300));
                            setTextIfChanged(card.querySelector('[data-pipe-role="meta"]'), `RAM: ${formatBytes(p.ram_bytes || 0)} · Media Size: ${formatBytes(p.total_size || 0)}${nextNote}`);

                            const refNode = probeList.children[idx];
                            if (refNode !== card) {
                                probeList.insertBefore(card, refNode || null);
                            }
                        });
                        existingProbes.forEach((el, k) => {
                            if (!desiredProbeKeys.has(k)) el.remove();
                        });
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

