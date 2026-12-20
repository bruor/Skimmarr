        let latestServerState = { max_observed_speed: 0 };
        let tierValHighWaterChars = 7;
        let filesByKey = {};
        let sessionsById = {};
        let sessionsByKey = {};
        let liveStreamKeysOrder = [];
        let activeModal = null; // { type, key, sessionId }
        let currentServerInstanceId = null;

        const consoleLines = [];
        const MAX_LOG_LINES = 500;
        let autoScrollEnabled = true;
        let isConsoleOpen = false;

        // Dialog management
        const detailDialog = document.getElementById('detail-dialog');
        const dialogEyebrow = document.getElementById('dialog-eyebrow');
        const dialogTitle = document.getElementById('dialog-title');
        const dialogBody = document.getElementById('dialog-body');
        const dialogFoot = document.getElementById('dialog-foot');
        const dialogFootMeta = document.getElementById('dialog-foot-meta');
        const dialogFootActions = document.getElementById('dialog-foot-actions');
        let isPointerDownInDialog = false;
        let modalRenderDeferred = false;
        const copiedFeedbackUntil = new Map();

        function copyBtnLabel(text) {
            return (copiedFeedbackUntil.get(text) || 0) > Date.now() ? 'Copied' : 'Copy';
        }

        if (detailDialog) {
            detailDialog.addEventListener('pointerdown', (e) => {
                if (e.target !== detailDialog) {
                    isPointerDownInDialog = true;
                }
            });
            detailDialog.addEventListener('click', (e) => {
                if (e.target === detailDialog) {
                    closeModal();
                    return;
                }
                const actionEl = e.target.closest('[data-action]');
                if (!actionEl) return;
                const action = actionEl.dataset.action;
                if (action === 'copy') {
                    e.stopPropagation();
                    copyText(actionEl.dataset.copy || '', actionEl);
                } else if (action === 'open-stream') {
                    e.stopPropagation();
                    openModal('stream', actionEl.dataset.key || '');
                } else if (action === 'open-session') {
                    e.stopPropagation();
                    openModal('session', actionEl.dataset.key || '', actionEl.dataset.sessionId || '');
                } else if (action === 'add-worker') {
                    e.stopPropagation();
                    addHydrationWorker(actionEl.dataset.key || '');
                } else if (action === 'cancel-hydration') {
                    e.stopPropagation();
                    cancelHydration(actionEl.dataset.key || '');
                }
            });
            detailDialog.addEventListener('close', () => {
                activeModal = null;
                isPointerDownInDialog = false;
                modalRenderDeferred = false;
                detailDialog.classList.remove('wide');
                if (dialogBody) dialogBody._lastStaticKey = '';
                if (dialogFootActions) dialogFootActions._lastHtml = '';
            });
        }

        const flushDeferredModalRender = () => {
            if (!isPointerDownInDialog) return;
            isPointerDownInDialog = false;
            if (modalRenderDeferred) {
                modalRenderDeferred = false;
                if (activeModal && detailDialog && detailDialog.open) {
                    renderActiveModal(false);
                }
            }
        };
        window.addEventListener('pointerup', flushDeferredModalRender);
        window.addEventListener('pointercancel', flushDeferredModalRender);

        function openModal(type, key = '', sessionId = '') {
            activeModal = { type, key, sessionId };
            modalRenderDeferred = false;
            if (dialogBody) dialogBody._lastStaticKey = '';
            if (dialogFootActions) dialogFootActions._lastHtml = '';
            if (detailDialog) {
                detailDialog.classList.toggle('wide', type === 'ratio');
                if (!detailDialog.open) {
                    detailDialog.showModal();
                }
            }
            renderActiveModal(true);
        }

        function closeModal() {
            activeModal = null;
            isPointerDownInDialog = false;
            modalRenderDeferred = false;
            if (detailDialog) {
                detailDialog.classList.remove('wide');
                if (detailDialog.open) {
                    detailDialog.close();
                }
            }
        }

        function copyText(text, btnEl) {
            if (!navigator.clipboard) return;
            navigator.clipboard.writeText(text).then(() => {
                copiedFeedbackUntil.set(text, Date.now() + 1200);
                if (btnEl) btnEl.textContent = 'Copied';
                setTimeout(() => {
                    const exp = copiedFeedbackUntil.get(text) || 0;
                    if (Date.now() >= exp) {
                        copiedFeedbackUntil.delete(text);
                        if (dialogBody) {
                            dialogBody.querySelectorAll('button[data-action="copy"]').forEach(b => {
                                if (b.dataset.copy === text) b.textContent = 'Copy';
                            });
                        }
                        if (btnEl && btnEl.isConnected) btnEl.textContent = 'Copy';
                    }
                }, 1220);
            }).catch(() => {});
        }

        // Partition active_downloads + active_connections cleanly
        function partitionDashboardData(data) {
            const files = data.active_downloads || [];
            const sessions = data.active_connections || [];
            const sMapByKey = {};
            const sMapById = {};
            sessions.forEach(s => {
                sMapById[s.id] = s;
                if (!sMapByKey[s.key]) sMapByKey[s.key] = [];
                sMapByKey[s.key].push(s);
            });

            const fMap = {};
            files.forEach(f => { fMap[f.key] = f; });

            const pipelinePrehydrations = [];
            const pipelineTransfers = [];
            const liveGroups = [];
            const usedKeys = new Set();

            files.forEach(f => {
                const attached = sMapByKey[f.key] || [];
                const isTransfer = f.transfer_kind === 'demote' || f.transfer_kind === 'backup';
                const hasLiveAudience = (f.active_clients || 0) > 0 || attached.length > 0 || (f.live_hold_remaining_sec || 0) > 0;

                if (isTransfer) {
                    pipelineTransfers.push(f);
                    return;
                }
                if ((f.is_prehydrating || f.is_yielding) && !hasLiveAudience) {
                    pipelinePrehydrations.push(f);
                    return;
                }
                if (!hasLiveAudience) {
                    pipelineTransfers.push(f);
                    return;
                }

                usedKeys.add(f.key);
                liveGroups.push({
                    key: f.key,
                    file: f,
                    sessions: attached,
                    url: f.url,
                    title: f.title,
                    media_type: f.media_type,
                    total_size: f.total_size,
                    cacheTier: (f.target_tier || 'disk').toLowerCase(),
                });
            });

            const probeKeySet = new Set((data.probe_buffers || []).map(p => p.key));
            Object.keys(sMapByKey).forEach(k => {
                if (usedKeys.has(k) || probeKeySet.has(k)) return;
                const grpSessions = sMapByKey[k];
                const first = grpSessions[0] || {};
                const defaultBackend = (data.storage_backend || 'disk').toLowerCase();
                let tier = (first.cache_source || defaultBackend || 'disk').toLowerCase();
                if (tier === 'hybrid') tier = 'disk';
                liveGroups.push({
                    key: k,
                    file: null,
                    sessions: grpSessions,
                    url: first.url || '',
                    title: first.title || '',
                    media_type: first.media_type || '',
                    total_size: first.total_size || 0,
                    cacheTier: tier,
                });
            });

            const hasStarve = (g) => {
                if (g.file && g.file.starving_queue && g.file.starving_queue.length > 0) return true;
                return g.sessions.some(s => s.starving_offset !== -1 && s.starving_offset !== undefined);
            };

            liveGroups.sort((a, b) => {
                const sA = hasStarve(a) ? 0 : 1;
                const sB = hasStarve(b) ? 0 : 1;
                if (sA !== sB) return sA - sB;

                const hA = a.file ? 0 : 1;
                const hB = b.file ? 0 : 1;
                if (hA !== hB) return hA - hB;

                if (a.file && b.file) {
                    const pA = a.total_size > 0 ? (a.file.downloaded_bytes || 0) / a.total_size : 0;
                    const pB = b.total_size > 0 ? (b.file.downloaded_bytes || 0) / b.total_size : 0;
                    if (pA !== pB) return pB - pA;
                }
                const tA = a.sessions[0] ? (a.sessions[0].start_time || 0) : 0;
                const tB = b.sessions[0] ? (b.sessions[0].start_time || 0) : 0;
                if (tA !== tB) return tA - tB;
                return a.key.localeCompare(b.key);
            });

            return {
                filesByKey: fMap,
                sessionsById: sMapById,
                sessionsByKey: sMapByKey,
                liveGroups,
                pipelinePrehydrations,
                pipelineTransfers,
                queuedPrehydrations: data.queued_prehydrations_list || [],
                probeBuffers: data.probe_buffers || [],
            };
        }

        function computeRatioStats(st) {
            const dl = st.cache_bytes_downloaded || 0;
            const sv = st.cache_bytes_served || 0;
            const sDisk = st.cache_bytes_served_disk || 0;
            const sS3 = st.cache_bytes_served_s3 || 0;
            const totalShare = sDisk + sS3 + dl;
            const diskW = totalShare > 0 ? (sDisk / totalShare) * 100 : 0;
            const s3W = totalShare > 0 ? (sS3 / totalShare) * 100 : 0;
            const origW = totalShare > 0 ? (dl / totalShare) * 100 : 0;
            let dP = 0, sP = 0, oP = totalShare > 0 ? 100 : 0;
            if (totalShare > 0) {
                if (st.cache_enabled && st.s3_enabled) {
                    dP = Math.round((sDisk / totalShare) * 100);
                    sP = Math.round((sS3 / totalShare) * 100);
                    if (dP + sP > 100) sP = 100 - dP;
                    oP = 100 - dP - sP;
                } else if (st.cache_enabled) {
                    dP = Math.min(100, Math.round((sDisk / totalShare) * 100));
                    oP = 100 - dP;
                } else if (st.s3_enabled) {
                    sP = Math.min(100, Math.round((sS3 / totalShare) * 100));
                    oP = 100 - sP;
                }
            }
            return { dl, sv, sDisk, sS3, totalShare, diskW, s3W, origW, dP, sP, oP };
        }

        function computeStorageMetrics(st, data) {
            const sameFS = Boolean(st.cache_enabled && st.same_filesystem);
            const diskLabel = st.cache_is_remote ? 'NAS' : 'DISK';
            const diskLabelTitle = st.cache_is_remote ? 'NAS' : 'Disk';

            const sUsed = st.s3_used_bytes || 0;
            const sMax = st.s3_max_bytes || 0;
            const sPct = sMax > 0 ? Math.min(100, (sUsed / sMax) * 100) : 0;
            const sDanger = st.s3_healthy === false || Boolean(data && data.s3_circuit_open);

            const dUsed = st.cache_used_bytes || 0;
            const dMax = st.cache_max_bytes || 0;
            const dFree = st.cache_free_bytes || 0;
            const dMin = st.cache_min_free_bytes || 0;
            const dAvail = Math.max(0, dFree - dMin);
            const dPool = Math.max(0, dUsed + dFree - dMin);
            const dBound = dMax > 0 && dPool < dMax;
            const effCap = dMax > 0 ? Math.min(dMax, dPool) : dPool;
            const dHeadroom = dMax > 0 ? Math.min(dAvail, Math.max(0, dMax - dUsed)) : dAvail;
            // Rotating cache stays emerald under normal LRU/demotion cycling; alert only on health faults, reserve breach, or CACHE_MAX_BYTES > usable disk.
            const dDanger = st.cache_healthy === false || Boolean(data && data.nas_circuit_open) || (dMin > 0 && dFree < dMin);
            const dWarn = !dDanger && dBound;
            const demotePct = (st.cache_enabled && st.s3_enabled) ? (st.hybrid_demote_threshold_pct || 0) : 0;

            const tmpUsed = st.tmp_used_bytes || 0;
            const tmpFree = st.tmp_free_bytes || 0;
            const tmpMin = st.tmp_min_free_bytes || 0;

            const volFree = dFree > 0 ? dFree : tmpFree;
            const volAvail = Math.max(0, volFree - tmpMin);
            const tmpLowShared = tmpMin > 0 && volFree <= tmpMin;
            const tmpTightShared = !tmpLowShared && tmpMin > 0 && volAvail < tmpMin;
            const tmpPressShared = (tmpUsed + volAvail) > 0 ? (tmpUsed / (tmpUsed + volAvail)) * 100 : (tmpUsed > 0 ? 100 : 0);
            const totalSpan = dUsed + tmpUsed + volFree;
            const usableSpan = Math.max(0, totalSpan - tmpMin);
            const combinedUsed = dUsed + tmpUsed;
            const sharedDFillW = totalSpan > 0 ? Math.min(100, (dUsed / totalSpan) * 100) : 0;
            const sharedDAllocW = totalSpan > 0 ? Math.min(100, (effCap / totalSpan) * 100) : 0;
            const sharedResW = (totalSpan > 0 && tmpMin > 0) ? Math.min(100, (Math.min(tmpMin, totalSpan) / totalSpan) * 100) : 0;
            const sharedTmpW = (tmpUsed > 0 && totalSpan > 0) ? Math.min(100, (tmpUsed / totalSpan) * 100) : 0;
            const sharedTmpRight = tmpUsed > 0 ? Math.min(sharedResW, Math.max(0, 100 - sharedDFillW - sharedTmpW)) : sharedResW;

            const sepDSpan = dUsed + dFree;
            const sepDFillW = sepDSpan > 0 ? Math.min(100, (dUsed / sepDSpan) * 100) : 0;
            const sepDAllocW = sepDSpan > 0 ? Math.min(100, (effCap / sepDSpan) * 100) : 0;
            const sepDResW = (sepDSpan > 0 && dMin > 0) ? Math.min(100, (Math.min(dMin, sepDSpan) / sepDSpan) * 100) : 0;

            const tmpAvail = Math.max(0, tmpFree - tmpMin);
            const tmpTotal = tmpUsed + tmpFree;
            const tmpPool = Math.max(0, tmpTotal - tmpMin);
            const tmpLow = tmpMin > 0 && tmpFree <= tmpMin;
            const tmpTight = !tmpLow && tmpMin > 0 && tmpAvail < tmpMin;
            const tmpPress = tmpPool > 0 ? (tmpUsed / tmpPool) * 100 : (tmpUsed > 0 ? 100 : 0);
            const tmpFillW = tmpTotal > 0 ? Math.min(100, (tmpUsed / tmpTotal) * 100) : 0;
            const tmpAllocW = tmpTotal > 0 ? Math.min(100, (tmpPool / tmpTotal) * 100) : 0;
            const tmpResW = (tmpTotal > 0 && tmpMin > 0) ? Math.min(100, (Math.min(tmpMin, tmpTotal) / tmpTotal) * 100) : 0;

            return {
                sameFS, diskLabel, diskLabelTitle,
                sUsed, sMax, sPct, sDanger,
                dUsed, dMax, dFree, dMin, dAvail, dPool, dBound, effCap, dHeadroom, dDanger, dWarn, demotePct,
                tmpUsed, tmpFree, tmpMin,
                volFree, volAvail, tmpLowShared, tmpTightShared, tmpPressShared, totalSpan, usableSpan, combinedUsed,
                sharedDFillW, sharedDAllocW, sharedResW, sharedTmpW, sharedTmpRight,
                sepDSpan, sepDFillW, sepDAllocW, sepDResW,
                tmpAvail, tmpTotal, tmpPool, tmpLow, tmpTight, tmpPress, tmpFillW, tmpAllocW, tmpResW,
            };
        }

        function updateTelemetryStrip(data, partitioned) {
            // Backend mode badge
            const modeTag = document.getElementById('backend-mode-tag');
            const effBackend = ((data.storage && data.storage.effective_backend) || data.storage_backend || 'disk').toLowerCase();
            if (modeTag) {
                setTextIfChanged(modeTag, effBackend.toUpperCase());
                setClassIfChanged(modeTag, `mode-tag ${effBackend}`);
            }

            // 1. Capacity Box
            const vodClients = (data.active_vod_clients !== undefined) ? data.active_vod_clients :
                (data.active_connections ? data.active_connections.filter(c => c.active_conns > 0).length : 0);
            const localVodUp = (data.active_vod_upstream !== undefined) ? data.active_vod_upstream :
                (data.active_downloads ? data.active_downloads.reduce((acc, d) => acc + (d.active_workers || 0), 0) : 0);
            let vodUp = localVodUp;
            let liveUpText = '--';
            let liveDownText = '--';
            let provBoxesHtml = '';
            let capFootMeta = 'Standalone';

            const cap = data.provider_capacity;
            if (cap && cap.status === 'ok') {
                if (cap.vod_streams !== undefined && cap.vod_streams !== null) {
                    vodUp = Math.max(localVodUp, cap.vod_streams);
                }
                const liveUp = (cap.live_streams !== undefined && cap.live_streams !== null)
                    ? cap.live_streams
                    : Math.max(0, (cap.total_active_streams || 0) - (cap.vod_streams || 0));
                const liveClients = cap.live_clients || 0;
                liveUpText = String(liveUp);
                liveDownText = String(liveClients);

                const provs = Array.isArray(cap.providers) ? cap.providers : [];
                if (provs.length > 1) {
                    provBoxesHtml = provs.slice(0, 2).map(p => {
                        const pMax = (p.max_streams >= 999 || p.max_streams === 0) ? '∞' : p.max_streams;
                        const pAct = p.active_streams || 0;
                        const pAvail = p.available_streams || 0;
                        let cls = 'cap-prov-box';
                        if (p.max_streams > 0 && p.max_streams < 999) {
                            if (pAvail <= 0 || pAct >= p.max_streams) cls += ' full';
                            else if (pAvail <= 1) cls += ' warn';
                        }
                        return `<div class="${cls}"><span class="cap-prov-name">${escapeHtmlStr(p.account_name)}</span><span class="cap-prov-count">${pAct}/${pMax}</span></div>`;
                    }).join('');
                    capFootMeta = provs.length > 2
                        ? `${provs.length} providers · +${provs.length - 2} more`
                        : `${provs.length} providers`;
                } else if (provs.length === 1) {
                    const profCount = Array.isArray(provs[0].profiles) ? provs[0].profiles.length : 0;
                    capFootMeta = profCount > 1 ? `${profCount} account profiles` : 'Account pools';
                } else {
                    capFootMeta = `Free ${cap.total_available_streams ?? '--'}`;
                }
            }

            const capCardEl = document.getElementById('card-capacity');
            if (capCardEl) {
                if (capCardEl.title !== capFootMeta) capCardEl.title = capFootMeta;
                capCardEl.classList.toggle('has-providers', Boolean(provBoxesHtml));
            }
            const vodValsEl = document.getElementById('cap-vod-vals');
            if (vodValsEl) setHtmlIfChanged(vodValsEl, `<span class="cap-num">${vodUp}</span><span class="cap-arrow">↑</span><span class="cap-dot">·</span><span class="cap-num">${vodClients}</span><span class="cap-arrow">↓</span>`);
            const liveValsEl = document.getElementById('cap-live-vals');
            if (liveValsEl) setHtmlIfChanged(liveValsEl, `<span class="cap-num">${escapeHtmlStr(liveUpText)}</span><span class="cap-arrow">↑</span><span class="cap-dot">·</span><span class="cap-num">${escapeHtmlStr(liveDownText)}</span><span class="cap-arrow">↓</span>`);
            const provBoxesEl = document.getElementById('cap-provider-boxes');
            if (provBoxesEl) {
                provBoxesEl.style.display = provBoxesHtml ? 'flex' : 'none';
                if (provBoxesEl._lastHtml !== provBoxesHtml) {
                    provBoxesEl._lastHtml = provBoxesHtml;
                    provBoxesEl.innerHTML = provBoxesHtml;
                }
            }

            // 2. Cache Ratio Box
            const st = data.storage || {};
            const rs = computeRatioStats(st);
            const ratio = rs.dl > 0 ? (rs.sv / rs.dl) : (st.cache_ratio || 0);

            const ratioBadgeEl = document.getElementById('ratio-badge');
            const ratioLabel = rs.dl > 0 ? `${ratio.toFixed(1)}×` : (rs.sv > 0 ? '∞×' : '--');
            const ratioCls = rs.dl > 0
                ? (ratio >= 1 ? 'pill pill-green' : (rs.sv > 0 ? 'pill pill-amber' : 'pill pill-neutral'))
                : (rs.sv > 0 ? 'pill pill-green' : 'pill pill-neutral');
            setTextIfChanged(ratioBadgeEl, ratioLabel);
            setClassIfChanged(ratioBadgeEl, ratioCls);

            const ratioOutEl = document.getElementById('ratio-out');
            const ratioInEl = document.getElementById('ratio-in');
            if (ratioOutEl) {
                setTextIfChanged(ratioOutEl, formatBytes(rs.sv));
                ratioOutEl.title = `Served Out · ${formatBytes(rs.sv)}`;
            }
            if (ratioInEl) {
                setTextIfChanged(ratioInEl, formatBytes(rs.dl));
                ratioInEl.title = `Origin In · ${formatBytes(rs.dl)}`;
            }

            const barDisk = document.getElementById('ratio-bar-disk');
            const barS3 = document.getElementById('ratio-bar-s3');
            const barOrig = document.getElementById('ratio-bar-origin');
            if (barDisk) {
                barDisk.style.width = `${rs.diskW.toFixed(1)}%`;
                barDisk.title = `Served from Disk · ${formatBytes(rs.sDisk)} (${rs.dP}%)`;
            }
            if (barS3) {
                barS3.style.width = `${rs.s3W.toFixed(1)}%`;
                barS3.title = `Served from S3 · ${formatBytes(rs.sS3)} (${rs.sP}%)`;
            }
            if (barOrig) {
                barOrig.style.width = `${rs.origW.toFixed(1)}%`;
                barOrig.title = `Fetched from Origin · ${formatBytes(rs.dl)} (${rs.oP}%)`;
            }

            // 3. Storage Tiers Box (S3 top -> DISK/NAS middle -> TMP bottom)
            const sm = computeStorageMetrics(st, data);
            let anyTierDanger = false;
            let anyTierWarn = false;
            const tierRowsEl = document.getElementById('tier-rows');
            const applyTierValWidth = () => {
                if (!tierRowsEl) return;
                const valW = `${(tierValHighWaterChars + 0.4).toFixed(1)}ch`;
                if (tierRowsEl.style.getPropertyValue('--tier-val-w') !== valW) {
                    tierRowsEl.style.setProperty('--tier-val-w', valW);
                }
            };

            // S3 tier (top)
            const s3Row = document.getElementById('tier-row-s3');
            if (s3Row) {
                if (st.s3_enabled) {
                    s3Row.style.display = '';
                    if (sm.sDanger) anyTierDanger = true;
                    const sUsedStr = formatBytes(sm.sUsed);
                    tierValHighWaterChars = Math.max(tierValHighWaterChars, sUsedStr.length);
                    const sValEl = document.getElementById('tier-val-s3');
                    if (sValEl) {
                        setTextIfChanged(sValEl, sUsedStr);
                        sValEl.title = `S3 Cache · ${sUsedStr}${sm.sMax > 0 ? ` / ${formatBytes(sm.sMax)}` : ' / ∞'}`;
                    }
                    const sFillEl = document.getElementById('tier-fill-s3');
                    if (sFillEl) {
                        sFillEl.style.width = `${sm.sPct.toFixed(1)}%`;
                        sFillEl.title = `S3 Cache · ${formatBytes(sm.sUsed)}${sm.sMax > 0 ? ` / ${formatBytes(sm.sMax)}` : ''}`;
                        setClassIfChanged(sFillEl, `tier-fill ${sm.sDanger ? 'danger' : 's3'}`);
                    }
                } else {
                    s3Row.style.display = 'none';
                }
            }

            // DISK / NAS tier (middle — combined single bar with persistent TMP bar-end placeholder when same_filesystem is true)
            const diskRow = document.getElementById('tier-row-disk');
            const sharedTmpFillEl = document.getElementById('tier-fill-shared-tmp');
            if (diskRow) {
                if (st.cache_enabled) {
                    diskRow.style.display = '';
                    setTextIfChanged(document.getElementById('tier-lbl-disk-text'), sm.diskLabel);
                    if (sm.dDanger) anyTierDanger = true;
                    else if (sm.dWarn) anyTierWarn = true;

                    const dValEl = document.getElementById('tier-val-disk');
                    const dFillEl = document.getElementById('tier-fill-disk');
                    const dAllocEl = document.getElementById('tier-alloc-disk');
                    const dResEl = document.getElementById('tier-res-disk');
                    const dCapEl = document.getElementById('tier-cap-disk');
                    const dDemoteEl = document.getElementById('tier-demote-disk');

                    if (sm.sameFS) {
                        if (sm.tmpLowShared) anyTierDanger = true;
                        else if (sm.tmpTightShared) anyTierWarn = true;

                        const volUsedStr = formatBytes(sm.combinedUsed);
                        tierValHighWaterChars = Math.max(tierValHighWaterChars, volUsedStr.length);
                        if (dValEl) {
                            setTextIfChanged(dValEl, volUsedStr);
                            dValEl.title = `${sm.diskLabelTitle} + TMP Used · ${volUsedStr}${sm.usableSpan > 0 ? ` / ${formatBytes(sm.usableSpan)}` : ''}`;
                        }
                        if (dFillEl) {
                            dFillEl.style.width = `${sm.sharedDFillW.toFixed(1)}%`;
                            dFillEl.title = `${sm.diskLabelTitle} Used · ${formatBytes(sm.dUsed)}`;
                            setClassIfChanged(dFillEl, `tier-fill ${sm.dDanger ? 'danger' : 'disk'}`);
                        }
                        if (dAllocEl) dAllocEl.style.width = `${sm.sharedDAllocW.toFixed(1)}%`;
                        if (dResEl) {
                            dResEl.style.width = sm.sharedResW > 0 ? `${sm.sharedResW.toFixed(1)}%` : '0%';
                            dResEl.title = sm.tmpMin > 0 ? `TMP Reserve · ${formatBytes(sm.tmpMin)}` : '';
                            setClassIfChanged(dResEl, sm.tmpLowShared ? 'tier-res danger' : 'tier-res');
                        }
                        if (sharedTmpFillEl) {
                            sharedTmpFillEl.style.display = 'block';
                            if (sm.tmpUsed > 0 && sm.totalSpan > 0) {
                                sharedTmpFillEl.style.right = `${sm.sharedTmpRight.toFixed(1)}%`;
                                sharedTmpFillEl.style.width = `${sm.sharedTmpW.toFixed(1)}%`;
                                sharedTmpFillEl.title = `TMP Scratch · ${formatBytes(sm.tmpUsed)}`;
                                setClassIfChanged(sharedTmpFillEl, `tier-fill-rtl ${sm.tmpLowShared || sm.tmpPressShared >= 90 ? 'danger' : (sm.tmpTightShared || sm.tmpPressShared >= 75 ? 'warn' : 'tmp')}`);
                            } else {
                                sharedTmpFillEl.style.right = `${sm.sharedResW.toFixed(1)}%`;
                                sharedTmpFillEl.style.width = '0%';
                                sharedTmpFillEl.title = 'TMP Scratch · 0 B (Idle)';
                                setClassIfChanged(sharedTmpFillEl, `tier-fill-rtl ${sm.tmpLowShared ? 'danger' : 'tmp'} idle`);
                            }
                        }
                        if (dCapEl) {
                            if (sm.totalSpan > 0 && (sm.dMax > 0 || sm.dMin > 0)) {
                                const cPos = Math.min(100, (sm.effCap / sm.totalSpan) * 100);
                                dCapEl.style.display = 'block';
                                dCapEl.style.left = cPos >= 99.5 ? 'calc(100% - 2px)' : `${cPos.toFixed(1)}%`;
                                dCapEl.title = `${sm.diskLabelTitle} Effective Max · ${formatBytes(sm.effCap)}${sm.dMax > 0 ? ` (Configured ${formatBytes(sm.dMax)})` : ''}`;
                                setClassIfChanged(dCapEl, (sm.dDanger || sm.dUsed > sm.effCap) ? 'tier-cap-tick danger' : (sm.dBound ? 'tier-cap-tick warn' : 'tier-cap-tick'));
                            } else {
                                dCapEl.style.display = 'none';
                                dCapEl.title = '';
                            }
                        }
                        if (dDemoteEl) {
                            if (sm.demotePct > 0 && sm.effCap > 0 && sm.totalSpan > 0) {
                                const demotePos = Math.min(100, ((sm.effCap * (sm.demotePct / 100)) / sm.totalSpan) * 100);
                                dDemoteEl.style.display = 'block';
                                dDemoteEl.style.left = demotePos >= 99.5 ? 'calc(100% - 2px)' : `${demotePos.toFixed(1)}%`;
                                dDemoteEl.title = `S3 Demote Threshold · ${sm.demotePct}% (${formatBytes(sm.effCap * (sm.demotePct / 100))})`;
                            } else {
                                dDemoteEl.style.display = 'none';
                                dDemoteEl.title = '';
                            }
                        }
                    } else {
                        if (sharedTmpFillEl) {
                            sharedTmpFillEl.style.display = 'none';
                            sharedTmpFillEl.style.width = '0%';
                            sharedTmpFillEl.title = '';
                        }
                        const dUsedStr = formatBytes(sm.dUsed);
                        tierValHighWaterChars = Math.max(tierValHighWaterChars, dUsedStr.length);
                        if (dValEl) {
                            setTextIfChanged(dValEl, dUsedStr);
                            dValEl.title = `${sm.diskLabelTitle} Used · ${dUsedStr}${sm.effCap > 0 ? ` / ${formatBytes(sm.effCap)}` : ''}`;
                        }
                        if (dFillEl) {
                            dFillEl.style.width = `${sm.sepDFillW.toFixed(1)}%`;
                            dFillEl.title = `${sm.diskLabelTitle} Used · ${formatBytes(sm.dUsed)}`;
                            setClassIfChanged(dFillEl, `tier-fill ${sm.dDanger ? 'danger' : 'disk'}`);
                        }
                        if (dAllocEl) dAllocEl.style.width = `${sm.sepDAllocW.toFixed(1)}%`;
                        if (dResEl) {
                            dResEl.style.width = sm.sepDResW > 0 ? `${sm.sepDResW.toFixed(1)}%` : '0%';
                            dResEl.title = sm.dMin > 0 ? `${sm.diskLabelTitle} Reserve · ${formatBytes(sm.dMin)}` : '';
                            setClassIfChanged(dResEl, sm.dDanger ? 'tier-res danger' : 'tier-res');
                        }
                        if (dCapEl) {
                            if (sm.dMax > 0 && sm.sepDSpan > 0) {
                                const cPos = Math.min(100, (sm.effCap / sm.sepDSpan) * 100);
                                dCapEl.style.display = 'block';
                                dCapEl.style.left = cPos >= 99.5 ? 'calc(100% - 2px)' : `${cPos.toFixed(1)}%`;
                                dCapEl.title = `${sm.diskLabelTitle} Effective Max · ${formatBytes(sm.effCap)} (Configured ${formatBytes(sm.dMax)})`;
                                setClassIfChanged(dCapEl, (sm.dDanger || sm.dUsed > sm.effCap) ? 'tier-cap-tick danger' : (sm.dBound ? 'tier-cap-tick warn' : 'tier-cap-tick'));
                            } else {
                                dCapEl.style.display = 'none';
                                dCapEl.title = '';
                            }
                        }
                        if (dDemoteEl) {
                            if (sm.demotePct > 0 && sm.effCap > 0 && sm.sepDSpan > 0) {
                                const demotePos = Math.min(100, ((sm.effCap * (sm.demotePct / 100)) / sm.sepDSpan) * 100);
                                dDemoteEl.style.display = 'block';
                                dDemoteEl.style.left = demotePos >= 99.5 ? 'calc(100% - 2px)' : `${demotePos.toFixed(1)}%`;
                                dDemoteEl.title = `S3 Demote Threshold · ${sm.demotePct}% (${formatBytes(sm.effCap * (sm.demotePct / 100))})`;
                            } else {
                                dDemoteEl.style.display = 'none';
                                dDemoteEl.title = '';
                            }
                        }
                    }
                } else {
                    diskRow.style.display = 'none';
                    if (sharedTmpFillEl) {
                        sharedTmpFillEl.style.display = 'none';
                        sharedTmpFillEl.style.width = '0%';
                        sharedTmpFillEl.title = '';
                    }
                }
            }

            // TMP tier (bottom — hidden when merged onto the shared DISK/NAS row)
            const tmpRow = document.getElementById('tier-row-tmp');
            if (tmpRow) {
                if (sm.sameFS) {
                    tmpRow.style.display = 'none';
                } else {
                    tmpRow.style.display = '';
                    if (sm.tmpLow) anyTierDanger = true;
                    else if (sm.tmpTight) anyTierWarn = true;

                    const tmpUsedStr = formatBytes(sm.tmpUsed);
                    tierValHighWaterChars = Math.max(tierValHighWaterChars, tmpUsedStr.length);
                    const tmpValEl = document.getElementById('tier-val-tmp');
                    if (tmpValEl) {
                        setTextIfChanged(tmpValEl, tmpUsedStr);
                        tmpValEl.title = `TMP Scratch · ${tmpUsedStr}${sm.tmpPool > 0 ? ` / ${formatBytes(sm.tmpPool)}` : ''}`;
                    }
                    const tmpFillEl = document.getElementById('tier-fill-tmp');
                    if (tmpFillEl) {
                        tmpFillEl.style.width = `${sm.tmpFillW.toFixed(1)}%`;
                        tmpFillEl.title = `TMP Scratch · ${formatBytes(sm.tmpUsed)}`;
                        setClassIfChanged(tmpFillEl, `tier-fill ${sm.tmpLow || sm.tmpPress >= 90 ? 'danger' : (sm.tmpTight || sm.tmpPress >= 75 ? 'warn' : 'tmp')}`);
                    }
                    const tmpAllocEl = document.getElementById('tier-alloc-tmp');
                    if (tmpAllocEl) tmpAllocEl.style.width = `${sm.tmpAllocW.toFixed(1)}%`;
                    const tmpResEl = document.getElementById('tier-res-tmp');
                    if (tmpResEl) {
                        tmpResEl.style.width = sm.tmpResW > 0 ? `${sm.tmpResW.toFixed(1)}%` : '0%';
                        tmpResEl.title = sm.tmpMin > 0 ? `TMP Reserve · ${formatBytes(sm.tmpMin)}` : '';
                        setClassIfChanged(tmpResEl, sm.tmpLow ? 'tier-res danger' : 'tier-res');
                    }
                }
            }
            applyTierValWidth();

            const storageCard = document.getElementById('card-storage');
            if (storageCard) {
                let cls = 'kpi-card storage-card';
                if (anyTierDanger || data.nas_circuit_open || data.s3_circuit_open) cls += ' tier-danger';
                else if (anyTierWarn) cls += ' tier-warn';
                setClassIfChanged(storageCard, cls);
            }
            const storageHint = document.getElementById('storage-head-hint');
            if (data.nas_circuit_open || data.s3_circuit_open) {
                setTextIfChanged(storageHint, '⚠ Circuit Open ›');
                if (storageHint) storageHint.style.color = 'var(--red)';
            } else {
                setTextIfChanged(storageHint, 'Paths & Reserve ›');
                if (storageHint) storageHint.style.color = '';
            }

            // 4. Background Pipeline Box
            const preCnt = partitioned.pipelinePrehydrations.length;
            const trCnt = partitioned.pipelineTransfers.length;
            const qCnt = partitioned.queuedPrehydrations.length;
            const probeCnt = partitioned.probeBuffers.length;
            const totalActivePipe = preCnt + trCnt + probeCnt;
            const hasAlertPipe = partitioned.pipelinePrehydrations.some(p => p.is_yielding) ||
                partitioned.pipelineTransfers.some(t => t.upstream_status === 'Pending Recompose');

            const pipeCard = document.getElementById('card-pipeline');
            if (pipeCard) {
                let pCls = 'kpi-card pipeline-card';
                if (hasAlertPipe) pCls += ' pipeline-warn';
                else if (totalActivePipe > 0 || qCnt > 0) pCls += ' pipeline-active';
                setClassIfChanged(pipeCard, pCls);
            }

            const pipePill = document.getElementById('pipe-status-pill');
            if (pipePill) {
                if (hasAlertPipe) {
                    setTextIfChanged(pipePill, 'Attention');
                    setClassIfChanged(pipePill, 'pill pill-amber');
                } else if (totalActivePipe > 0) {
                    setTextIfChanged(pipePill, `${totalActivePipe} active`);
                    setClassIfChanged(pipePill, 'pill pill-s3');
                } else if (qCnt > 0) {
                    setTextIfChanged(pipePill, `${qCnt} queued`);
                    setClassIfChanged(pipePill, 'pill pill-cyan');
                } else {
                    setTextIfChanged(pipePill, 'Idle');
                    setClassIfChanged(pipePill, 'pill pill-neutral');
                }
            }

            const pipeRowsEl = document.getElementById('pipe-rows');
            if (pipeRowsEl) {
                const lines = [];
                if (preCnt > 0 || qCnt > 0) {
                    const topPre = partitioned.pipelinePrehydrations[0];
                    const qTag = qCnt > 0 ? ` (+${qCnt}Q)` : '';
                    if (topPre) {
                        const pctVal = topPre.total_size > 0 ? Math.min(100, Math.max(0, (topPre.downloaded_bytes / topPre.total_size) * 100)) : 0;
                        const pctStr = `${pctVal.toFixed(1)}%`;
                        const dotCol = topPre.is_yielding ? 'var(--amber)' : 'var(--cyan)';
                        lines.push(`<div class="pipe-line"><span class="pipe-left"><span class="dot-sm" style="background:${dotCol}"></span><span class="pipe-left-text">${preCnt} Prehydrating${qTag}</span></span><span class="pipe-pct" style="color:${dotCol}">${pctStr}</span><span class="pipe-arrow">·<span class="pipe-arrow-glyph" style="color:${dotCol}">↓</span></span><span class="pipe-rate" style="color:${dotCol}">${formatBytes(topPre.download_speed || 0)}/s</span><span class="pipe-chev">›</span></div>`);
                    } else {
                        lines.push(`<div class="pipe-line"><span class="pipe-left"><span class="dot-sm" style="background:var(--cyan)"></span><span class="pipe-left-text">Prehydrate Queue</span></span><span class="pipe-span-meta" style="color:var(--cyan)">${qCnt} queued</span><span class="pipe-chev">›</span></div>`);
                    }
                }
                if (trCnt > 0) {
                    const topTr = partitioned.pipelineTransfers[0];
                    const stInfo = formatHydrationStatus(topTr);
                    const lbl = topTr.transfer_kind === 'backup' ? 'S3 Backup' : (topTr.transfer_kind === 'demote' ? 'S3 Demote' : (stInfo.label || 'Tier Commit'));
                    if (stInfo.pct) {
                        const hasSpd = (topTr.download_speed || 0) > 0;
                        const arrowCell = hasSpd ? '·<span class="pipe-arrow-glyph" style="color:var(--s3-light)">↑</span>' : '·';
                        const rateCell = hasSpd ? `${formatBytes(topTr.download_speed)}/s` : '<span style="color:var(--dim)">—</span>';
                        lines.push(`<div class="pipe-line"><span class="pipe-left"><span class="dot-sm" style="background:var(--s3-mid)"></span><span class="pipe-left-text">${trCnt} ${escapeHtmlStr(lbl)}</span></span><span class="pipe-pct" style="color:var(--s3-light)">${escapeHtmlStr(stInfo.pct)}</span><span class="pipe-arrow">${arrowCell}</span><span class="pipe-rate" style="color:var(--s3-light)">${rateCell}</span><span class="pipe-chev">›</span></div>`);
                    } else {
                        const stateWord = topTr.transfer_kind ? 'Finalizing' : stInfo.text;
                        lines.push(`<div class="pipe-line"><span class="pipe-left"><span class="dot-sm" style="background:var(--s3-mid)"></span><span class="pipe-left-text">${trCnt} ${escapeHtmlStr(lbl)}</span></span><span class="pipe-span-meta" style="color:var(--s3-light)">${escapeHtmlStr(stateWord)}</span><span class="pipe-chev">›</span></div>`);
                    }
                }
                if (probeCnt > 0) {
                    const totalRAM = partitioned.probeBuffers.reduce((a, p) => a + (p.ram_bytes || 0), 0);
                    lines.push(`<div class="pipe-line"><span class="pipe-left"><span class="dot-sm" style="background:var(--amber)"></span><span class="pipe-left-text">${probeCnt} Probe ${probeCnt === 1 ? 'Buffer' : 'Buffers'}</span></span><span class="pipe-span-meta" style="color:var(--amber)">${formatBytes(totalRAM)}</span><span class="pipe-chev">›</span></div>`);
                }
                if (lines.length === 0) {
                    lines.push(`<div class="pipe-line"><span class="pipe-left pipe-empty"><span class="pipe-left-text">No background prehydrations or tier transfers</span></span><span class="pipe-chev">›</span></div>`);
                }
                setHtmlIfChanged(pipeRowsEl, lines.join(''));
            }

            // Mobile compact summary for Pipeline
            const mPipeParts = [];
            if (preCnt > 0) mPipeParts.push(`${preCnt} Pre`);
            if (qCnt > 0) mPipeParts.push(`${qCnt}Q`);
            if (trCnt > 0) mPipeParts.push(`${trCnt} Tier`);
            if (probeCnt > 0) mPipeParts.push(`${probeCnt} Probe`);
            setTextIfChanged(document.getElementById('pipe-mobile-text'), mPipeParts.length > 0 ? mPipeParts.join(' · ') : 'Idle');
            const mPipeDot = document.getElementById('pipe-mobile-dot');
            if (mPipeDot) mPipeDot.style.background = hasAlertPipe ? 'var(--amber)' : (totalActivePipe > 0 ? 'var(--s3-mid)' : 'var(--dim)');
        }

        function updateStreamsListDOM(data, partitioned) {
            const container = document.getElementById('streams-container');
            const countPill = document.getElementById('streams-count-pill');
            const groups = partitioned.liveGroups;
            const totalViewers = groups.reduce((acc, g) => acc + g.sessions.length, 0);

            setTextIfChanged(countPill, `${groups.length} ${groups.length === 1 ? 'stream' : 'streams'} · ${totalViewers} ${totalViewers === 1 ? 'viewer' : 'viewers'}`);

            if (groups.length === 0) {
                liveStreamKeysOrder = [];
                if (!container.querySelector('.empty-state')) {
                    container.innerHTML = `<div class="empty-state">No active client streams or grace-held playbacks. Background prehydrations &amp; tier transfers appear in Pipeline above.</div>`;
                }
                return;
            }

            if (container.querySelector('.empty-state')) {
                container.innerHTML = '';
            }

            const activeKeySet = new Set(groups.map(g => g.key));
            Array.from(container.children).forEach(el => {
                if (el.dataset && el.dataset.streamKey && !activeKeySet.has(el.dataset.streamKey)) {
                    el.remove();
                }
            });

            const newOrder = groups.map(g => g.key);
            const orderChanged = newOrder.length !== liveStreamKeysOrder.length || newOrder.some((k, i) => k !== liveStreamKeysOrder[i]);

            groups.forEach(group => {
                const safeId = encodeURIComponent(group.key).replace(/%/g, '_');
                let card = container.querySelector(`.stream-card[data-stream-key="${cssEsc(group.key)}"]`);
                if (!card) {
                    card = document.createElement('div');
                    card.className = 'stream-card';
                    card.dataset.streamKey = group.key;
                    card.onclick = () => openModal('stream', group.key);
                    card.innerHTML = `
                        <div class="sc-head">
                            <div class="sc-id">
                                <span class="type-chip" data-role="type-chip" style="display:none;"></span>
                                <span class="sc-title" data-role="title"></span>
                                <span class="sc-size" data-role="size" style="display:none;"></span>
                                <span class="sc-next" data-role="next-pill" style="display:none;"></span>
                            </div>
                            <div class="sc-right">
                                <span class="pill" data-role="status-pill"></span>
                                <span class="speed-pill" data-role="speed-pill" style="display:none;"></span>
                                <span class="chev">›</span>
                            </div>
                        </div>
                        <div class="stream-canvas-wrap">
                            <canvas class="stream-canvas" id="stream-canvas-${safeId}"></canvas>
                        </div>
                        <div class="viewers-wrap" data-role="viewers"></div>
                    `;
                    card._refs = {
                        typeChip: card.querySelector('[data-role="type-chip"]'),
                        title: card.querySelector('[data-role="title"]'),
                        size: card.querySelector('[data-role="size"]'),
                        nextPill: card.querySelector('[data-role="next-pill"]'),
                        statusPill: card.querySelector('[data-role="status-pill"]'),
                        speedPill: card.querySelector('[data-role="speed-pill"]'),
                        canvas: card.querySelector('canvas'),
                        viewers: card.querySelector('[data-role="viewers"]'),
                    };
                    container.appendChild(card);
                }

                const refs = card._refs;
                const ident = formatMediaIdentity(group);
                if (ident.badge) {
                    refs.typeChip.style.display = '';
                    setTextIfChanged(refs.typeChip, ident.badge);
                } else {
                    refs.typeChip.style.display = 'none';
                }
                setTextIfChanged(refs.title, ident.label);

                if (group.total_size > 0) {
                    refs.size.style.display = '';
                    setTextIfChanged(refs.size, formatBytes(group.total_size));
                } else {
                    refs.size.style.display = 'none';
                }

                if (group.file && group.file.queued_prehydrations > 0) {
                    refs.nextPill.style.display = '';
                    setTextIfChanged(refs.nextPill, `+${group.file.queued_prehydrations} next`);
                } else {
                    refs.nextPill.style.display = 'none';
                }

                // Right column status + 3s rolling speed
                const file = group.file;
                const isCompletedCached = !file || (
                    file.total_size > 0 &&
                    file.downloaded_bytes >= file.total_size &&
                    file.upstream_status !== 'Committing' &&
                    file.upstream_status !== 'Pending Recompose'
                );

                if (isCompletedCached) {
                    const tierLabel = group.cacheTier === 's3' ? 'Cached · S3' : 'Cached · DISK';
                    const tierClass = group.cacheTier === 's3' ? 'pill pill-s3-dark' : 'pill pill-green';
                    setHtmlIfChanged(refs.statusPill, escapeHtmlStr(tierLabel));
                    setClassIfChanged(refs.statusPill, tierClass);
                    refs.speedPill.style.display = 'none';
                } else {
                    const st = formatHydrationStatus(file);
                    setHtmlIfChanged(refs.statusPill, renderStatusPillInnerHtml(st));
                    setClassIfChanged(refs.statusPill, `pill ${st.pillClass}${st.pct ? ' pill-live-pct' : ''}`);

                    const curSpeed = file.download_speed || 0;
                    const maxObs = latestServerState.max_observed_speed || 0;
                    refs.speedPill.style.display = '';
                    setTextIfChanged(refs.speedPill, curSpeed > 0 ? `${formatBytes(curSpeed)}/s` : '0 B/s');
                    if (maxObs > 0 && curSpeed > 0) {
                        const fillPct = Math.min(100, Math.max(4, (curSpeed / maxObs) * 100)).toFixed(1);
                        refs.speedPill.style.background = `linear-gradient(90deg, rgba(56, 189, 248, 0.24) 0%, rgba(56, 189, 248, 0.24) ${fillPct}%, rgba(56, 189, 248, 0.05) ${fillPct}%)`;
                    } else {
                        refs.speedPill.style.background = 'rgba(56, 189, 248, 0.05)';
                    }
                    setClassIfChanged(refs.speedPill, file.is_stalled ? 'speed-pill stalled' : 'speed-pill');
                }

                const anyStarving = (file && file.starving_queue && file.starving_queue.length > 0) ||
                    group.sessions.some(s => s.starving_offset !== -1 && s.starving_offset !== undefined);
                setClassIfChanged(card, anyStarving ? 'stream-card has-starving' : 'stream-card');

                // Render canvas bar
                const isMobile = window.innerWidth <= 640;
                renderStreamBar(refs.canvas, {
                    file,
                    sessions: group.sessions,
                    cacheTier: group.cacheTier,
                    totalSize: group.total_size,
                    trackHeight: isMobile ? 6 : 8,
                    dotRadius: isMobile ? 3.8 : 4.5,
                });

                // Render grouped viewer sub-rows
                const vWrap = refs.viewers;
                if (group.sessions.length === 0 && file && file.live_hold_remaining_sec > 0) {
                    vWrap.innerHTML = `<div class="grace-banner"><span>Session Grace Hold (0 sockets connected)</span><span>${formatDurationCompact(file.live_hold_remaining_sec)}</span></div>`;
                } else if (group.sessions.length === 0) {
                    vWrap.innerHTML = '';
                } else {
                    const activeSessIds = new Set(group.sessions.map(s => s.id));
                    if (vWrap.querySelector('.grace-banner')) vWrap.innerHTML = '';
                    Array.from(vWrap.children).forEach(ch => {
                        if (ch.dataset && ch.dataset.sessionId && !activeSessIds.has(ch.dataset.sessionId)) ch.remove();
                    });

                    group.sessions.forEach(sess => {
                        let vRow = vWrap.querySelector(`.viewer-row[data-session-id="${cssEsc(sess.id)}"]`);
                        if (!vRow) {
                            vRow = document.createElement('div');
                            vRow.className = 'viewer-row';
                            vRow.dataset.sessionId = sess.id;
                            vRow.onclick = (e) => {
                                e.stopPropagation();
                                openModal('session', sess.key, sess.id);
                            };
                            vRow.innerHTML = `
                                <span class="v-dot" data-role="dot"></span>
                                <div class="v-who">
                                    <span class="v-user" data-role="user"></span>
                                    <span class="v-app" data-role="app"></span>
                                </div>
                                <div class="v-src-group">
                                    <span class="pill" data-role="src-pill"></span>
                                    <span class="buf-chip" data-role="buf-chip" style="display:none;"></span>
                                </div>
                                <span class="v-bytes" data-role="bytes"></span>
                                <span class="v-pct" data-role="pct"></span>
                                <span class="v-time" data-role="time"></span>
                                <span class="chev">›</span>
                            `;
                            vRow._refs = {
                                dot: vRow.querySelector('[data-role="dot"]'),
                                user: vRow.querySelector('[data-role="user"]'),
                                app: vRow.querySelector('[data-role="app"]'),
                                srcPill: vRow.querySelector('[data-role="src-pill"]'),
                                bufChip: vRow.querySelector('[data-role="buf-chip"]'),
                                bytes: vRow.querySelector('[data-role="bytes"]'),
                                pct: vRow.querySelector('[data-role="pct"]'),
                                time: vRow.querySelector('[data-role="time"]'),
                            };
                            vWrap.appendChild(vRow);
                        }

                        const vr = vRow._refs;
                        const isStarving = sess.starving_offset !== -1 && sess.starving_offset !== undefined;
                        const isIdle = !isStarving && sess.active_conns === 0;

                        setClassIfChanged(vRow, isStarving ? 'viewer-row starving' : 'viewer-row');
                        setClassIfChanged(vr.dot, `v-dot ${isStarving ? 'starving' : (isIdle ? 'idle' : 'active')}`);

                        const whoLabel = sess.username || (sess.remote_addr ? sess.remote_addr.split(':')[0] : sess.id);
                        setTextIfChanged(vr.user, whoLabel);
                        setTextIfChanged(vr.app, parseClientApp(sess.user_agent) + (isIdle ? ' · Idle' : ''));

                        let srcText = 'CDN';
                        let srcClass = 'pill pill-cyan';
                        const rs = (sess.read_source || '').toLowerCase();
                        if (isStarving) {
                            srcText = 'STARVING';
                            srcClass = 'pill pill-red';
                        } else if (rs === 'ram') {
                            srcText = 'RAM';
                            srcClass = 'pill pill-cyan';
                        } else if (rs === 's3' || (!rs && group.cacheTier === 's3' && sess.in_cache)) {
                            srcText = 'S3';
                            srcClass = 'pill pill-s3';
                        } else if (rs === 'disk' || (!rs && sess.in_cache)) {
                            srcText = 'DISK';
                            srcClass = 'pill pill-green';
                        } else if (rs === 'tmp') {
                            srcText = 'TMP';
                            srcClass = 'pill pill-teal';
                        } else if (isIdle) {
                            srcText = 'IDLE';
                            srcClass = 'pill pill-amber';
                        }
                        setTextIfChanged(vr.srcPill, srcText);
                        setClassIfChanged(vr.srcPill, srcClass);

                        const hasBuf = (sess.buffer_bytes || 0) > 0 || Boolean(sess.buffer_kind);
                        if (hasBuf) {
                            vr.bufChip.style.display = '';
                            const backStr = formatCompactBuf(sess.buffer_lookback_bytes || 0);
                            const aheadStr = formatCompactBuf(sess.buffer_ahead_bytes || 0);
                            const html = `<span class="buf-arrow">◀</span><span class="buf-num">${backStr}</span><span class="buf-sep">·</span><span class="buf-num">${aheadStr}</span><span class="buf-arrow">▶</span>`;
                            setHtmlIfChanged(vr.bufChip, html);
                        } else {
                            vr.bufChip.style.display = 'none';
                        }

                        const tot = sess.total_size || group.total_size || 0;
                        const off = sess.offset || 0;
                        const bytesHtml = tot > 0
                            ? `<span class="v-bytes-cur">${formatBytes(off)}</span><span class="v-bytes-sep"> / </span><span class="v-bytes-tot">${formatBytes(tot)}</span>`
                            : `<span class="v-bytes-cur">${formatBytes(off)}</span>`;
                        setHtmlIfChanged(vr.bytes, bytesHtml);
                        setTextIfChanged(vr.pct, tot > 0 ? `${((off / tot) * 100).toFixed(1)}%` : '--');
                        setTextIfChanged(vr.time, formatElapsedShort(sess.start_time));
                    });
                }
            });

            if (orderChanged) {
                groups.forEach(g => {
                    const el = container.querySelector(`.stream-card[data-stream-key="${cssEsc(g.key)}"]`);
                    if (el) container.appendChild(el);
                });
                liveStreamKeysOrder = newOrder;
            }
        }

