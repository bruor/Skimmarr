        // Collapsible Bottom Console Dock
        const consoleDockEl = document.getElementById('console-dock');
        const consoleBodyEl = document.getElementById('console');
        const consolePreviewEl = document.getElementById('console-preview');
        const consoleToggleLbl = document.getElementById('console-toggle-lbl');
        const consoleBarToggle = document.getElementById('console-bar-toggle');
        const consoleLatestBtn = document.getElementById('console-latest-btn');
        const consoleFilterEl = document.getElementById('console-filter');

        function toggleConsoleDock() {
            isConsoleOpen = !isConsoleOpen;
            if (isConsoleOpen) {
                consoleDockEl.classList.add('open');
                setTextIfChanged(consoleToggleLbl, 'Collapse ▼');
                consoleBarToggle.setAttribute('aria-expanded', 'true');
                if (autoScrollEnabled) consoleBodyEl.scrollTop = consoleBodyEl.scrollHeight;
            } else {
                consoleDockEl.classList.remove('open');
                setTextIfChanged(consoleToggleLbl, 'Expand ▲');
                consoleBarToggle.setAttribute('aria-expanded', 'false');
            }
        }

        consoleBarToggle.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' || e.key === ' ') {
                e.preventDefault();
                toggleConsoleDock();
            }
        });

        consoleBodyEl.addEventListener('scroll', () => {
            const atBottom = (consoleBodyEl.scrollHeight - consoleBodyEl.scrollTop - consoleBodyEl.clientHeight) < 36;
            autoScrollEnabled = atBottom;
            consoleLatestBtn.style.display = atBottom ? 'none' : 'block';
        });

        function createLogDiv(line) {
            const div = document.createElement('div');
            div.className = 'console-line';
            const lower = line.toLowerCase();
            if (lower.includes('error') || lower.includes('fail') || lower.includes('starv')) div.className += ' err';
            else if (lower.includes('warn') || lower.includes('retry') || lower.includes('yield')) div.className += ' warn';
            div.textContent = line;
            return div;
        }

        function renderConsoleLines() {
            const q = (consoleFilterEl.value || '').trim().toLowerCase();
            const frag = document.createDocumentFragment();
            for (let i = 0; i < consoleLines.length; i++) {
                const line = consoleLines[i];
                if (q && !line.toLowerCase().includes(q)) continue;
                frag.appendChild(createLogDiv(line));
            }
            consoleBodyEl.textContent = '';
            consoleBodyEl.appendChild(frag);
            if (autoScrollEnabled) consoleBodyEl.scrollTop = consoleBodyEl.scrollHeight;
        }

        function applyConsoleFilter() {
            renderConsoleLines();
        }

        function setLogHistory(lines) {
            if (!Array.isArray(lines)) return;
            consoleLines.length = 0;
            for (let i = 0; i < lines.length; i++) {
                const line = String(lines[i] || '').trim();
                if (!line || (line.includes('Block ') && line.includes('completed'))) continue;
                consoleLines.push(line);
            }
            if (consoleLines.length > MAX_LOG_LINES) {
                consoleLines.splice(0, consoleLines.length - MAX_LOG_LINES);
            }
            if (consoleLines.length > 0) {
                setTextIfChanged(consolePreviewEl, consoleLines[consoleLines.length - 1]);
            }
            renderConsoleLines();
        }

        function appendLog(text) {
            const parts = String(text || '').split('\n');
            const q = (consoleFilterEl.value || '').trim().toLowerCase();
            const frag = document.createDocumentFragment();
            let added = 0;
            let lastLine = '';

            for (let i = 0; i < parts.length; i++) {
                const line = parts[i].trim();
                if (!line || (line.includes('Block ') && line.includes('completed'))) continue;
                consoleLines.push(line);
                if (consoleLines.length > MAX_LOG_LINES) consoleLines.shift();
                lastLine = line;
                if (!q || line.toLowerCase().includes(q)) {
                    frag.appendChild(createLogDiv(line));
                    added++;
                }
            }

            if (lastLine) setTextIfChanged(consolePreviewEl, lastLine);
            if (added === 0) return;

            const wasAtBottom = (consoleBodyEl.scrollHeight - consoleBodyEl.scrollTop - consoleBodyEl.clientHeight) < 36;
            consoleBodyEl.appendChild(frag);
            while (consoleBodyEl.children.length > MAX_LOG_LINES) {
                consoleBodyEl.removeChild(consoleBodyEl.firstChild);
            }
            if (autoScrollEnabled && wasAtBottom) {
                consoleBodyEl.scrollTop = consoleBodyEl.scrollHeight;
            } else if (!autoScrollEnabled) {
                consoleLatestBtn.style.display = 'block';
            }
        }

        function scrollToBottom() {
            consoleBodyEl.scrollTop = consoleBodyEl.scrollHeight;
            autoScrollEnabled = true;
            consoleLatestBtn.style.display = 'none';
        }

        function clearConsole() {
            consoleLines.length = 0;
            consoleBodyEl.textContent = '';
            setTextIfChanged(consolePreviewEl, 'Console cleared.');
            consoleLatestBtn.style.display = 'none';
        }

        // SSE Lifecycle & Version Check
        let activeEventSource = null;
        let sseReconnectTimer = null;

        function triggerAutoReload(newVersion) {
            appendLog('[System] New proxy build detected. Reloading dashboard...');
            setTimeout(() => {
                const url = new URL(window.location.href);
                url.searchParams.set('v', newVersion);
                window.location.href = url.toString();
            }, 200);
        }

        async function checkServerVersion() {
            try {
                const res = await fetch(`/api/version?t=${Date.now()}`, { cache: 'no-store' });
                if (res.ok) {
                    const data = await res.json();
                    if (data.version) {
                        if (currentServerInstanceId === null) currentServerInstanceId = data.version;
                        else if (currentServerInstanceId !== data.version) triggerAutoReload(data.version);
                    }
                }
            } catch (_) {}
        }

        function closeSSE() {
            if (sseReconnectTimer) {
                clearTimeout(sseReconnectTimer);
                sseReconnectTimer = null;
            }
            if (activeEventSource) {
                activeEventSource.close();
                activeEventSource = null;
            }
        }

        function handleStatePayload(data) {
            latestServerState = data;
            if (data.server_instance_id) {
                if (currentServerInstanceId === null) currentServerInstanceId = data.server_instance_id;
                else if (currentServerInstanceId !== data.server_instance_id) {
                    triggerAutoReload(data.server_instance_id);
                    return;
                }
            }
            const part = partitionDashboardData(data);
            filesByKey = part.filesByKey;
            sessionsById = part.sessionsById;
            sessionsByKey = part.sessionsByKey;

            updateTelemetryStrip(data, part);
            updateStreamsListDOM(data, part);
            if (activeModal && detailDialog && detailDialog.open) {
                if (isPointerDownInDialog) {
                    modalRenderDeferred = true;
                } else {
                    renderActiveModal(false);
                }
            }
        }

        function connectSSE() {
            closeSSE();
            const dot = document.getElementById('connection-status-dot');
            if (dot) {
                dot.className = 'live-dot';
                dot.title = 'SSE Connecting...';
            }
            const es = new EventSource('/dashboard/sse');
            activeEventSource = es;

            es.onopen = function () {
                if (es !== activeEventSource) return;
                if (dot) {
                    dot.className = 'live-dot connected';
                    dot.title = 'SSE Connected';
                }
                appendLog('[SSE] Connected to event stream.');
                checkServerVersion();
            };

            es.onerror = function () {
                if (es !== activeEventSource) return;
                if (dot) {
                    dot.className = 'live-dot';
                    dot.title = 'SSE Reconnecting...';
                }
                es.close();
                activeEventSource = null;
                if (document.visibilityState === 'hidden') return;
                appendLog('[SSE] Connection lost. Reconnecting in 3s...');
                sseReconnectTimer = setTimeout(() => {
                    sseReconnectTimer = null;
                    if (document.visibilityState !== 'hidden') connectSSE();
                }, 3000);
            };

            es.addEventListener('log_history', (event) => {
                try {
                    const lines = JSON.parse(event.data);
                    if (Array.isArray(lines)) setLogHistory(lines);
                } catch (_) {}
            });

            es.addEventListener('log', (event) => {
                appendLog(event.data);
            });

            es.addEventListener('state', (event) => {
                try {
                    const data = JSON.parse(event.data);
                    handleStatePayload(data);
                } catch (e) {
                    console.error('Invalid state SSE payload:', e);
                }
            });
        }

        let resizeTimer;
        window.addEventListener('resize', () => {
            clearTimeout(resizeTimer);
            resizeTimer = setTimeout(() => {
                if (latestServerState) {
                    const part = partitionDashboardData(latestServerState);
                    updateTelemetryStrip(latestServerState, part);
                    if (activeModal && detailDialog && detailDialog.open) {
                        renderActiveModal(false);
                    }
                    if (latestServerState.active_downloads || latestServerState.active_connections) {
                        updateStreamsListDOM(latestServerState, part);
                    }
                }
            }, 90);
        });

        window.addEventListener('pagehide', closeSSE);
        window.addEventListener('beforeunload', closeSSE);
        document.addEventListener('visibilitychange', () => {
            if (document.visibilityState === 'hidden') closeSSE();
            else if (activeEventSource === null) connectSSE();
        });

        // Allow automated visual harnesses to inject state directly if needed
        window.__skimmarrHandleState = handleStatePayload;

        connectSSE();
