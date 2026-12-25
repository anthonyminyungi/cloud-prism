    function storageGet(key, fallback = null) {
      try {
        const val = localStorage.getItem(key);
        return val === null ? fallback : val;
      } catch (_) {
        return fallback;
      }
    }

    function storageSet(key, value) {
      try {
        localStorage.setItem(key, value);
      } catch (_) { }
    }

    let currentTab = 'settings';
    let currentSettingsSubtab = storageGet('cp_settings_subtab', 'targets');
    let consoleDrawerOpen = storageGet('cp_console_open', 'false') === 'true';
    let readinessNextStepTarget = null;
    let takeoutReconcileDetailsOpen = false;
    let lastVerifiedSyncCardsHtml = '';
    let lastVerifiedCleanupCardsHtml = '';
    let initialRouteResolved = false;
    let settingsFormInitialized = false;
    let currentJobState = 'idle';
    let initialLogsLoaded = false;
    let activeViewerTab = 'logs';
    let logLevelFilter = 'all';
    let logFilterSeq = 0;
    let seenLogIds = new Set();
    let lastSeenLogId = 0;
    let sseConnectedOnce = false;
    let expandedRunIds = new Set();
    let runLogsCache = new Map();
    let latestJobRuns = [];
    let pendingDeleteSource = null;
    let cleanupIncludeTargetDeleted = localStorage.getItem('cp_include_target_deleted') === 'true';
    let statusFetchInFlight = false;
    let statusFetchSeq = 0;
    let latestAppliedStatusSeq = 0;
    let statusRefreshTimer = null;
    let jobRunsRefreshTimer = null;
    let logScrollPending = false;
    let latestConfigSummary = {};
    let latestConnections = {};
    let latestReadiness = {
      targets_ready: false,
      sync_tab_enabled: false,
      delete_tab_enabled: false,
      verified_sources: [],
      verified_cloud_sources: []
    };

    const SOURCE_NAMES = {
      mybox: '네이버 MYBOX',
      gdrive: 'Google Drive',
      takeout: 'Google 포토 · 드라이브 (Takeout)',
      repair: '사후 보정 · 핀포인트 이동'
    };

    const JOB_TYPE_LABELS = {
      auto: '자동 동기화',
      scan: '스캔',
      sync: '동기화',
      delete: '원격 정리',
      takeout_fetch: 'Takeout URL 다운로드',
      'repair:anomalies': 'Nextcloud 이상 파일 복구',
      'repair:stage_gdrive_to_album': 'Drive 사진 앨범 분류',
      'repair:album_to_nextcloud': 'Immich 앨범 → Nextcloud 이동',
      'repair:immich_duplicates': 'Immich 중복 스마트 병합',
      'repair:immich_burst_stack': 'Immich 연사 후보 일괄 스택',
      'repair:immich_similar_scene_stack': 'Immich 유사 장면 일괄 스택',
      'repair:immich_distinct_dismiss': 'Immich 다른 사진 일괄 중복 해제',
      'repair:immich_broken_assets': 'Immich 깨진 파일 복구',
      'repair:restore_trashed_movs': '휴지통 .MOV 복원',
      'repair:audit_trash': 'Immich 휴지통 역감사',
      'repair:restore_recommended_trash': 'Immich 휴지통 복원 권장 일괄 복원',
      'repair:takeout_reconcile': 'Takeout 누락 점검·보충',
      'repair:all': '사후 보정 일괄 실행'
    };

    const TRIGGER_LABELS = {
      web: '웹',
      scheduler: '스케줄러',
      cli: 'CLI'
    };

    const RUN_STATUS_META = {
      running: { label: '진행 중', cls: 'ok' },
      completed: { label: '완료', cls: 'ok' },
      stopped: { label: '일시정지', cls: 'warn' },
      failed: { label: '실패', cls: 'err' },
      interrupted: { label: '중단됨', cls: 'err' }
    };

    function updateThemeButtonLabel() {
      const theme = document.documentElement.getAttribute('data-theme') || 'dark';
      const btn = document.getElementById('themeToggleBtn');
      if (btn) btn.textContent = theme === 'dark' ? 'Light' : 'Dark';
    }

    function toggleTheme() {
      const current = document.documentElement.getAttribute('data-theme') || 'dark';
      const next = current === 'dark' ? 'light' : 'dark';
      document.documentElement.setAttribute('data-theme', next);
      localStorage.setItem('cp_theme', next);
      updateThemeButtonLabel();
    }

    function selectMainTab(tab, fromAutoRoute = false) {
      const canOpenSync = Boolean(latestReadiness.sync_tab_enabled);
      const canOpenRepair = Boolean(latestReadiness.targets_ready);
      const canOpenCleanup = Boolean(latestReadiness.delete_tab_enabled || latestReadiness.targets_ready);

      if (tab === 'sync' && !canOpenSync) return;
      if (tab === 'repair' && !canOpenRepair) return;
      if (tab === 'cleanup' && !canOpenCleanup) return;

      if (!fromAutoRoute) {
        initialRouteResolved = true;
      }
      currentTab = tab;
      const navMap = [
        ['sync', 'navTabSync', 'syncView'],
        ['repair', 'navTabRepair', 'repairView'],
        ['cleanup', 'navTabCleanup', 'cleanupView'],
        ['activity', 'navTabActivity', 'activityView'],
        ['settings', 'navTabSettings', 'settingsView']
      ];
      for (const [key, navId, viewId] of navMap) {
        const navEl = document.getElementById(navId);
        const viewEl = document.getElementById(viewId);
        const isActive = tab === key;
        if (navEl) {
          navEl.classList.toggle('active', isActive);
          if (isActive) navEl.setAttribute('aria-current', 'page');
          else navEl.removeAttribute('aria-current');
        }
        if (viewEl) viewEl.classList.toggle('active', isActive);
      }

      const workspaceCol = document.getElementById('workspaceColumn');
      if (workspaceCol) {
        workspaceCol.classList.toggle('activity-mode', tab === 'activity');
      }
      const mainScroll = document.querySelector('.workspace-main');
      if (mainScroll) mainScroll.scrollTop = 0;

      if (tab === 'activity' && activeViewerTab === 'runs') {
        fetchJobRuns();
      }
    }

    function selectSettingsSubtab(subtab) {
      const valid = (subtab === 'sources' || subtab === 'advanced') ? subtab : 'targets';
      currentSettingsSubtab = valid;
      storageSet('cp_settings_subtab', valid);
      const pairs = [
        ['targets', 'settingsSubtabTargets', 'settingsPanelTargets'],
        ['sources', 'settingsSubtabSources', 'settingsPanelSources'],
        ['advanced', 'settingsSubtabAdvanced', 'settingsPanelAdvanced']
      ];
      for (const [key, btnId, panelId] of pairs) {
        const btn = document.getElementById(btnId);
        const panel = document.getElementById(panelId);
        const active = valid === key;
        if (btn) {
          btn.classList.toggle('active', active);
          btn.setAttribute('aria-selected', active ? 'true' : 'false');
        }
        if (panel) panel.classList.toggle('active', active);
      }
      const nextStepBtn = document.getElementById('readinessNextStepBtn');
      if (nextStepBtn && readinessNextStepTarget) {
        nextStepBtn.style.display = (valid === readinessNextStepTarget) ? 'none' : 'inline-flex';
      }
    }

    function openSettingsSubtab(subtab) {
      selectMainTab('settings');
      selectSettingsSubtab(subtab);
    }

    function handleReadinessNextStep() {
      if (readinessNextStepTarget === 'targets' || readinessNextStepTarget === 'sources' || readinessNextStepTarget === 'advanced') {
        selectSettingsSubtab(readinessNextStepTarget);
      }
    }

    function toggleConsoleDrawer(forceOpen) {
      consoleDrawerOpen = typeof forceOpen === 'boolean' ? forceOpen : !consoleDrawerOpen;
      storageSet('cp_console_open', consoleDrawerOpen ? 'true' : 'false');
      const dock = document.getElementById('consoleDock');
      const btn = document.getElementById('consoleDrawerToggleBtn');
      if (dock) dock.classList.toggle('is-open', consoleDrawerOpen);
      if (btn) {
        btn.textContent = consoleDrawerOpen ? '콘솔 접기' : '콘솔 열기';
        btn.setAttribute('aria-expanded', consoleDrawerOpen ? 'true' : 'false');
      }
      if (consoleDrawerOpen && activeViewerTab === 'runs') {
        fetchJobRuns();
      }
    }

    function applyJobStateUi(state, source) {
      const st = state || 'idle';
      const dot = document.getElementById('jobStatusDot');
      const text = document.getElementById('jobStatusText');
      if (dot && text) {
        dot.className = 'dot';
        const activeSrc = SOURCE_NAMES[source] || source || '';
        if (st === 'idle') text.textContent = '대기 중';
        else if (st === 'scanning') { dot.classList.add('ok'); text.textContent = `${activeSrc} · 스캔 중`; }
        else if (st === 'syncing') { dot.classList.add('ok'); text.textContent = `${activeSrc} · 동기화 중`; }
        else if (st === 'deleting') { dot.classList.add('warn'); text.textContent = `${activeSrc} · 정리 중`; }
        else if (st === 'stopping') { dot.classList.add('warn'); text.textContent = '안전 정지 중'; }
      }

      const progressStrip = document.getElementById('globalProgressStrip');
      if (progressStrip) {
        progressStrip.classList.toggle('is-running', st !== 'idle');
        progressStrip.classList.toggle('is-deleting', st === 'deleting' || st === 'stopping');
      }

      const stopBtnLabel = st === 'stopping' ? '정지 중...' : '작업 일시정지';
      for (const stopBtnId of ['sidebarStopBtn', 'cleanupStopBtn']) {
        const btn = document.getElementById(stopBtnId);
        if (btn) {
          btn.style.display = st === 'idle' ? 'none' : 'inline-flex';
          btn.disabled = st === 'stopping';
          btn.textContent = stopBtnLabel;
        }
      }
    }

    function openConsoleTab(tab) {
      switchViewerTab(tab);
      if (currentTab !== 'activity') {
        toggleConsoleDrawer(true);
      }
    }

    function updateSampleLimitStyle() {
      const sel = document.getElementById('sampleLimitSelect');
      const hint = document.getElementById('sampleLimitHint');
      if (!sel) return;
      const val = Number(sel.value) || 0;
      sel.classList.toggle('is-limited', val > 0);
      if (hint) {
        hint.textContent = val > 0 ? `제한: ${val}개` : '전체';
        hint.style.color = val > 0 ? 'var(--warn)' : 'var(--subtle)';
      }
    }

    function updateConsolePreview(timeStr, msg, level) {
      const preview = document.getElementById('consoleLatestPreview');
      const dot = document.getElementById('consoleDrawerDot');
      if (preview && msg) {
        preview.textContent = timeStr ? `[${timeStr}] ${msg}` : msg;
      }
      if (dot) {
        dot.className = 'dot';
        if (level === 'error') dot.classList.add('err');
        else if (level === 'warn') dot.classList.add('warn');
        else dot.classList.add('ok');
      }
    }

    function toggleNextcloudFields() {
      const enabled = document.getElementById('cfgEnableNextcloud').checked;
      document.getElementById('nextcloudFieldsBody').style.display = enabled ? 'block' : 'none';
      document.getElementById('nextcloudDisabledNote').style.display = enabled ? 'none' : 'block';
      const btn = document.getElementById('saveNextcloudBtn');
      btn.textContent = enabled ? '저장 및 연결 확인' : '사용 안 함 저장';
      btn.classList.toggle('btn-primary', enabled);
    }

    function isImmichDbRenameEnabled() {
      return Boolean(latestConfigSummary && latestConfigSummary.enable_immich_db_rename);
    }

    function isImmichDbRenameBlocked() {
      const c = latestConfigSummary || {};
      const conn = latestConnections || {};
      return Boolean(c.enable_immich_db_rename && !(conn.immich_db && conn.immich_db.ok));
    }

    function toggleImmichDbFields() {
      const chk = document.getElementById('cfgEnableImmichDbRename');
      const enabled = Boolean(chk && chk.checked);
      const body = document.getElementById('immichDbFieldsBody');
      const note = document.getElementById('immichDbDisabledNote');
      const btn = document.getElementById('saveImmichDbBtn');
      if (body) body.style.display = enabled ? 'block' : 'none';
      if (note) note.style.display = enabled ? 'none' : 'block';
      if (btn) {
        btn.textContent = enabled ? '저장 및 DB 수정 권한 확인' : '비활성화 저장';
        btn.classList.toggle('btn-primary', enabled);
      }
    }

    async function clearImmichDbUrl() {
      if (!window.confirm('저장된 Immich PostgreSQL URL을 초기화하고 비공식 DB 파일명 흡수 기능을 비활성화할까요?')) return;
      const msgEl = document.getElementById('connMsgImmichDb');
      if (msgEl) {
        msgEl.style.color = 'var(--muted)';
        msgEl.textContent = '저장된 DB URL 초기화 중...';
      }
      const res = await fetch('/api/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ clear_immich_db_url: true })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        if (msgEl) {
          msgEl.style.color = 'var(--err)';
          msgEl.textContent = data.error || 'DB URL 초기화 실패';
        }
        return;
      }
      const urlInput = document.getElementById('cfgImmichDbUrl');
      if (urlInput) urlInput.value = '';
      const chk = document.getElementById('cfgEnableImmichDbRename');
      if (chk) chk.checked = false;
      toggleImmichDbFields();
      await fetchStatus(true);
    }

    function switchViewerTab(tab) {
      activeViewerTab = (tab === 'runs' || tab === 'failures') ? tab : 'logs';
      document.getElementById('tabLogsBtn').classList.toggle('active', activeViewerTab === 'logs');
      document.getElementById('tabRunsBtn').classList.toggle('active', activeViewerTab === 'runs');
      document.getElementById('tabFailuresBtn').classList.toggle('active', activeViewerTab === 'failures');
      document.getElementById('logConsole').style.display = activeViewerTab === 'logs' ? 'block' : 'none';
      document.getElementById('jobRunsView').style.display = activeViewerTab === 'runs' ? 'block' : 'none';
      document.getElementById('failureView').style.display = activeViewerTab === 'failures' ? 'block' : 'none';
      const toolbar = document.getElementById('logToolbar');
      if (toolbar) toolbar.style.display = activeViewerTab === 'logs' ? 'flex' : 'none';
      if (activeViewerTab === 'runs') {
        fetchJobRuns();
      }
    }

    function clearLogs() {
      const box = document.getElementById('logConsole');
      if (box) box.innerHTML = '';
      const preview = document.getElementById('consoleLatestPreview');
      if (preview) preview.textContent = '로그 화면을 비웠습니다.';
      const dot = document.getElementById('consoleDrawerDot');
      if (dot) dot.className = 'dot';
    }

    function formatLogTime(input) {
      if (input === null || input === undefined || input === '') return '';
      if (typeof input === 'string' && !/^\d{4}-\d{2}-\d{2}[T ]/.test(input)) {
        return input;
      }
      const d = input instanceof Date ? input : new Date(input);
      if (Number.isNaN(d.getTime())) {
        return String(input);
      }
      const pad = (n) => String(n).padStart(2, '0');
      const timeStr = `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
      const now = new Date();
      if (
        d.getFullYear() !== now.getFullYear() ||
        d.getMonth() !== now.getMonth() ||
        d.getDate() !== now.getDate()
      ) {
        return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${timeStr}`;
      }
      return timeStr;
    }

    function formatDuration(startedAt, finishedAt) {
      if (!finishedAt) return '진행 중';
      const startMs = new Date(startedAt).getTime();
      const endMs = new Date(finishedAt).getTime();
      if (Number.isNaN(startMs) || Number.isNaN(endMs)) return '-';
      const secs = Math.max(0, Math.round((endMs - startMs) / 1000));
      if (secs < 60) return `${secs}초`;
      if (secs < 3600) {
        const mins = Math.floor(secs / 60);
        const remSecs = secs % 60;
        return `${mins}분 ${remSecs}초`;
      }
      const hrs = Math.floor(secs / 3600);
      const mins = Math.floor((secs % 3600) / 60);
      return `${hrs}시간 ${mins}분`;
    }

    function escapeHtml(raw) {
      return String(raw ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    function formatBytes(bytes) {
      const b = Number(bytes) || 0;
      if (b <= 0) return '0 B';
      const units = ['B', 'KB', 'MB', 'GB', 'TB'];
      const i = Math.min(units.length - 1, Math.floor(Math.log(b) / Math.log(1024)));
      return `${(b / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
    }

    function formatEta(processed, total, speedFps) {
      const rem = (Number(total) || 0) - (Number(processed) || 0);
      const spd = Number(speedFps) || 0;
      if (rem <= 0 || spd <= 0.01) return '';
      const secs = Math.round(rem / spd);
      if (secs < 60) return ` · 남은 시간 ${secs}초`;
      const mins = Math.floor(secs / 60);
      const remSecs = secs % 60;
      return ` · 남은 시간 ${mins}분 ${remSecs}초`;
    }

    function toggleIncludeTargetDeleted(checked) {
      cleanupIncludeTargetDeleted = Boolean(checked);
      localStorage.setItem('cp_include_target_deleted', cleanupIncludeTargetDeleted ? 'true' : 'false');
    }

    function appendLog(timeOrIso, msg, level = 'info', logId = null) {
      const lvl = (level === 'warn' || level === 'error') ? level : 'info';
      if (logId !== null && logId !== undefined) {
        if (seenLogIds.has(logId)) return;
        seenLogIds.add(logId);
        if (logId > lastSeenLogId) lastSeenLogId = logId;
      }
      if (logLevelFilter === 'warn' && lvl === 'info') {
        return;
      }
      const box = document.getElementById('logConsole');
      if (!box) return;
      const emptyPlaceholder = box.querySelector('.log-empty-placeholder');
      if (emptyPlaceholder) emptyPlaceholder.remove();
      while (box.childElementCount >= 200) {
        box.removeChild(box.firstElementChild);
      }
      const div = document.createElement('div');
      div.className = 'log-line';
      div.dataset.level = lvl;
      const formattedTime = formatLogTime(timeOrIso);
      const timeSpan = document.createElement('span');
      timeSpan.className = 'log-time';
      timeSpan.textContent = `[${formattedTime}]`;
      div.appendChild(timeSpan);
      if (lvl === 'warn' || lvl === 'error') {
        const lvlSpan = document.createElement('span');
        lvlSpan.className = 'log-lvl';
        lvlSpan.textContent = lvl === 'error' ? '[ERROR]' : '[WARN]';
        div.appendChild(lvlSpan);
      }
      div.appendChild(document.createTextNode(msg || ''));
      box.appendChild(div);
      updateConsolePreview(formattedTime, msg || '', lvl);
      if (!logScrollPending) {
        logScrollPending = true;
        requestAnimationFrame(() => {
          logScrollPending = false;
          box.scrollTop = box.scrollHeight;
        });
      }
    }

    async function setLogLevelFilter(level) {
      logLevelFilter = (level === 'warn') ? 'warn' : 'all';
      const allBtn = document.getElementById('logFilterAllBtn');
      const warnBtn = document.getElementById('logFilterWarnBtn');
      if (allBtn) allBtn.classList.toggle('active', logLevelFilter === 'all');
      if (warnBtn) warnBtn.classList.toggle('active', logLevelFilter === 'warn');

      const requestedFilter = logLevelFilter;
      const reqSeq = ++logFilterSeq;
      try {
        const res = await fetch(`/api/logs?level=${encodeURIComponent(requestedFilter)}&limit=200`);
        if (!res.ok || reqSeq !== logFilterSeq) return;
        const data = await res.json();
        if (reqSeq !== logFilterSeq || logLevelFilter !== requestedFilter) return;
        const box = document.getElementById('logConsole');
        if (!box) return;
        box.innerHTML = '';
        seenLogIds = new Set();
        const logs = Array.isArray(data.logs) ? data.logs : [];
        if (logs.length === 0) {
          const emptyDiv = document.createElement('div');
          emptyDiv.className = 'log-line log-empty-placeholder';
          emptyDiv.dataset.level = 'info';
          const timeSpan = document.createElement('span');
          timeSpan.className = 'log-time';
          timeSpan.textContent = '[시스템]';
          emptyDiv.appendChild(timeSpan);
          emptyDiv.appendChild(document.createTextNode('표시할 로그가 없습니다.'));
          box.appendChild(emptyDiv);
          return;
        }
        for (const ev of logs) {
          appendLog(ev.timestamp, ev.message || '', ev.level || 'info', ev.id ?? null);
        }
      } catch (_) { }
    }

    function formatJobTypeLabel(jobType) {
      return JOB_TYPE_LABELS[jobType] || jobType || '-';
    }

    function formatTriggerLabel(trigger) {
      return TRIGGER_LABELS[trigger] || trigger || '-';
    }

    function formatRunSourceLabel(source) {
      if (source === 'system') return '시스템';
      return SOURCE_NAMES[source] || source || '-';
    }

    function renderRunLogLinesHtml(logs) {
      if (!Array.isArray(logs) || logs.length === 0) {
        return '<div class="empty-state" style="padding:8px 0;">이 작업에 기록된 로그가 없습니다.</div>';
      }
      return logs.map(ev => {
        const lvl = (ev.level === 'warn' || ev.level === 'error') ? ev.level : 'info';
        const lvlTag = lvl === 'error'
          ? '<span class="log-lvl">[ERROR]</span>'
          : (lvl === 'warn' ? '<span class="log-lvl">[WARN]</span>' : '');
        return `<div class="log-line" data-level="${escapeHtml(lvl)}"><span class="log-time">[${escapeHtml(formatLogTime(ev.timestamp))}]</span>${lvlTag}${escapeHtml(ev.message || '')}</div>`;
      }).join('');
    }

    function renderJobRuns() {
      const listEl = document.getElementById('jobRunsList');
      if (!listEl) return;
      if (!Array.isArray(latestJobRuns) || latestJobRuns.length === 0) {
        listEl.innerHTML = '<div class="empty-state">기록된 작업 이력이 없습니다.</div>';
        return;
      }

      listEl.innerHTML = latestJobRuns.map(r => {
        const runId = Number(r.id);
        const statusMeta = RUN_STATUS_META[r.status] || { label: r.status || '-', cls: 'muted' };
        const isExpanded = expandedRunIds.has(runId);
        const errCount = Number(r.error_count || 0);
        const procCount = Number(r.processed_count || 0);
        const dryBadge = r.dry_run ? '<span class="run-badge muted">Dry-Run</span>' : '';
        const errHtml = errCount > 0
          ? `<span style="color:var(--err);font-weight:600;">오류 ${errCount.toLocaleString()}건</span>`
          : `<span>오류 0건</span>`;
        const summaryHtml = r.summary
          ? `<div class="run-summary" title="${escapeHtml(r.summary)}">${escapeHtml(r.summary)}</div>`
          : '';
        const cachedEntry = runLogsCache.get(runId);
        const hasFreshCache = cachedEntry && cachedEntry.status === (r.status || '') && (r.status || '') !== 'running';
        const drawerInner = isExpanded
          ? (hasFreshCache
            ? renderRunLogLinesHtml(cachedEntry.logs)
            : '<div class="empty-state" style="padding:8px 0;">작업 로그를 불러오는 중...</div>')
          : '';

        return `
          <div class="run-row">
            <div class="run-head" data-run-id="${escapeHtml(runId)}" data-run-status="${escapeHtml(r.status || '')}" onclick="toggleRunLogs(this)">
              <div class="run-meta">
                <div class="run-meta-left">
                  <span class="num" style="color:var(--subtle);">${escapeHtml(formatLogTime(r.started_at))}</span>
                  <span class="num" style="color:var(--muted);">${escapeHtml(formatDuration(r.started_at, r.finished_at))}</span>
                  <span class="run-badge muted">${escapeHtml(formatTriggerLabel(r.trigger))}</span>
                  <span style="font-weight:600;color:var(--text);">${escapeHtml(formatJobTypeLabel(r.job_type))}</span>
                  ${dryBadge}
                  <span style="color:var(--muted);">${escapeHtml(formatRunSourceLabel(r.source))}</span>
                </div>
                <div class="run-meta-right">
                  <span class="num" style="color:var(--muted);">처리 ${procCount.toLocaleString()}건 · ${errHtml}</span>
                  <span class="run-badge ${escapeHtml(statusMeta.cls)}">${escapeHtml(statusMeta.label)}</span>
                </div>
              </div>
              ${summaryHtml}
            </div>
            <div class="run-logs-drawer mono" id="runDrawer-${escapeHtml(runId)}" style="display:${isExpanded ? 'block' : 'none'};">${drawerInner}</div>
          </div>
        `;
      }).join('');
    }

    async function fetchJobRuns() {
      const listEl = document.getElementById('jobRunsList');
      try {
        const res = await fetch('/api/job-runs?limit=50');
        if (!res.ok) {
          if (listEl) listEl.innerHTML = '<div class="empty-state">작업 이력을 불러오지 못했습니다.</div>';
          return;
        }
        const data = await res.json();
        latestJobRuns = Array.isArray(data.runs) ? data.runs : [];
        renderJobRuns();
        for (const runId of expandedRunIds) {
          const run = latestJobRuns.find(x => Number(x.id) === runId);
          const cached = runLogsCache.get(runId);
          if (run && (!cached || cached.status !== (run.status || '') || run.status === 'running')) {
            loadRunLogsIntoDrawer(runId, run.status || '');
          }
        }
      } catch (_) {
        if (listEl) listEl.innerHTML = '<div class="empty-state">작업 이력 조회 중 네트워크 오류가 발생했습니다.</div>';
      }
    }

    async function loadRunLogsIntoDrawer(runId, runStatus = '') {
      const drawer = document.getElementById(`runDrawer-${runId}`);
      if (!drawer) return;
      try {
        const res = await fetch(`/api/logs?run_id=${encodeURIComponent(runId)}&limit=200`);
        if (!res.ok) {
          drawer.innerHTML = '<div class="empty-state" style="padding:8px 0;">로그를 불러오지 못했습니다.</div>';
          return;
        }
        const data = await res.json();
        const logs = Array.isArray(data.logs) ? data.logs : [];
        if (runStatus && runStatus !== 'running') {
          runLogsCache.set(runId, { status: runStatus, logs });
        } else {
          runLogsCache.delete(runId);
        }
        if (expandedRunIds.has(runId)) {
          const currentDrawer = document.getElementById(`runDrawer-${runId}`);
          if (currentDrawer) {
            currentDrawer.innerHTML = renderRunLogLinesHtml(logs);
          }
        }
      } catch (_) {
        const currentDrawer = document.getElementById(`runDrawer-${runId}`);
        if (currentDrawer) {
          currentDrawer.innerHTML = '<div class="empty-state" style="padding:8px 0;">로그 조회 중 오류가 발생했습니다.</div>';
        }
      }
    }

    async function toggleRunLogs(el) {
      if (!el || !el.dataset) return;
      const runId = Number(el.dataset.runId);
      if (!Number.isFinite(runId)) return;
      const runStatus = el.dataset.runStatus || '';
      const drawer = document.getElementById(`runDrawer-${runId}`);
      if (!drawer) return;

      if (expandedRunIds.has(runId)) {
        expandedRunIds.delete(runId);
        drawer.style.display = 'none';
        return;
      }

      expandedRunIds.add(runId);
      drawer.style.display = 'block';
      const cached = runLogsCache.get(runId);
      if (cached && cached.status === runStatus && runStatus !== 'running') {
        drawer.innerHTML = renderRunLogLinesHtml(cached.logs);
        return;
      }
      drawer.innerHTML = '<div class="empty-state" style="padding:8px 0;">작업 로그를 불러오는 중...</div>';
      await loadRunLogsIntoDrawer(runId, runStatus);
    }

    async function verifyAllConnections() {
      try {
        const res = await fetch('/api/connections/test', { method: 'POST' });
        if (res.ok) {
          await fetchStatus(true);
        }
      } catch (_) {}
    }

    async function saveAndVerifyCard(service) {
      let payload = { verify_service: service };
      const msgElMap = {
        immich: 'connMsgImmich',
        immich_db: 'connMsgImmichDb',
        nextcloud: 'connMsgNextcloud',
        mybox: 'connMsgMybox',
        takeout: 'connMsgTakeout'
      };
      const msgEl = document.getElementById(msgElMap[service]);
      if (msgEl) {
        msgEl.style.color = 'var(--muted)';
        msgEl.textContent = '저장 및 연결 확인 중...';
      }

      try {
        if (service === 'immich') {
          payload.immich_url = document.getElementById('cfgImmichUrl').value;
          payload.immich_api_key = document.getElementById('cfgImmichApiKey').value;
        } else if (service === 'immich_db') {
          const enabled = document.getElementById('cfgEnableImmichDbRename').checked;
          payload.enable_immich_db_rename = enabled;
          if (enabled) {
            payload.immich_db_url = document.getElementById('cfgImmichDbUrl').value;
          }
        } else if (service === 'nextcloud') {
          const enabled = document.getElementById('cfgEnableNextcloud').checked;
          payload.enable_nextcloud = enabled;
          if (enabled) {
            payload.nextcloud_url = document.getElementById('cfgNextcloudUrl').value;
            payload.nextcloud_user = document.getElementById('cfgNextcloudUser').value;
            payload.nextcloud_app_password = document.getElementById('cfgNextcloudPassword').value;
            payload.nextcloud_base_dir = document.getElementById('cfgNextcloudBaseDir').value;
          }
        } else if (service === 'mybox') {
          payload.mybox_pat = document.getElementById('cfgMyboxPat').value;
          payload.mybox_api_base = document.getElementById('cfgMyboxApiBase').value;
        } else if (service === 'takeout') {
          const takeout_dir = (document.getElementById('cfgTakeoutDir').value || '').trim();
          const res = await fetch('/api/takeout/path', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ takeout_dir })
          });
          const data = await res.json().catch(() => ({}));
          if (!res.ok && msgEl) {
            msgEl.style.color = 'var(--err)';
            msgEl.textContent = data.error || `경로 저장 실패 (HTTP ${res.status})`;
            return;
          }
          await fetchStatus(true);
          return;
        }

        const res = await fetch('/api/settings', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          if (msgEl) {
            msgEl.style.color = 'var(--err)';
            msgEl.textContent = data.error || `설정 저장 실패 (HTTP ${res.status})`;
          }
          return;
        }

        const cs = data.config_summary || {};
        if (service === 'immich') {
          document.getElementById('cfgImmichApiKey').value = '';
          if (cs.immich_url) document.getElementById('cfgImmichUrl').value = cs.immich_url;
        }
        if (service === 'immich_db') {
          document.getElementById('cfgImmichDbUrl').value = '';
        }
        if (service === 'nextcloud') {
          document.getElementById('cfgNextcloudPassword').value = '';
          if (cs.nextcloud_url) document.getElementById('cfgNextcloudUrl').value = cs.nextcloud_url;
        }
        if (service === 'mybox') {
          document.getElementById('cfgMyboxPat').value = '';
          if (cs.mybox_api_base) document.getElementById('cfgMyboxApiBase').value = cs.mybox_api_base;
        }

        await fetchStatus(true);
      } catch (err) {
        if (msgEl) {
          msgEl.style.color = 'var(--err)';
          msgEl.textContent = `요청 중 네트워크 오류: ${(err && err.message) || err}`;
        }
      }
    }

    async function saveEngineOptions() {
      const msgEl = document.getElementById('connMsgEngine');
      const payload = {
        concurrency: Number(document.getElementById('cfgConcurrency').value) || 3,
        rate_limit_rps: Number(document.getElementById('cfgRateLimitRps').value) || 5.0,
        sync_interval_minutes: Number(document.getElementById('cfgSyncInterval').value) || 0
      };
      const res = await fetch('/api/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      if (res.ok) {
        msgEl.style.color = 'var(--ok)';
        msgEl.textContent = '실행 옵션이 저장되었습니다.';
        await fetchStatus();
      } else {
        msgEl.style.color = 'var(--err)';
        msgEl.textContent = '옵션 저장 실패';
      }
    }

    function uploadSingleZipWithProgress(file, index, total, statusEl, fillEl) {
      return new Promise((resolve, reject) => {
        const xhr = new XMLHttpRequest();
        xhr.open('POST', `/api/takeout/upload?filename=${encodeURIComponent(file.name)}`);
        xhr.upload.onprogress = (ev) => {
          if (ev.lengthComputable && ev.total > 0) {
            const pct = Math.min(100, Math.round((ev.loaded / ev.total) * 100));
            if (fillEl) fillEl.style.width = `${pct}%`;
            statusEl.textContent = `업로드 중 (${index + 1}/${total}): ${file.name} — ${pct}% (${formatBytes(ev.loaded)} / ${formatBytes(ev.total)})`;
          }
        };
        xhr.onload = () => {
          let data = {};
          try { data = JSON.parse(xhr.responseText || '{}'); } catch (_) { }
          if (xhr.status >= 200 && xhr.status < 300) {
            resolve(data);
          } else {
            reject(new Error(data.error || `HTTP ${xhr.status}`));
          }
        };
        xhr.onerror = () => reject(new Error('네트워크 전송 오류'));
        xhr.onabort = () => reject(new Error('업로드가 중단되었습니다'));
        xhr.send(file);
      });
    }

    async function handleZipFileSelect(fileList) {
      if (!fileList || fileList.length === 0) return;
      const statusEl = document.getElementById('zipUploadStatus');
      const trackEl = document.getElementById('zipUploadProgressTrack');
      const fillEl = document.getElementById('zipUploadProgressFill');
      if (trackEl) trackEl.style.display = 'block';
      for (let i = 0; i < fileList.length; i++) {
        const file = fileList[i];
        if (fillEl) fillEl.style.width = '0%';
        statusEl.textContent = `업로드 중 (${i + 1}/${fileList.length}): ${file.name} (${formatBytes(file.size)})...`;
        try {
          await uploadSingleZipWithProgress(file, i, fileList.length, statusEl, fillEl);
          if (fillEl) fillEl.style.width = '100%';
        } catch (err) {
          statusEl.textContent = `업로드 실패 (${file.name}): ${err.message || err}`;
          if (trackEl) trackEl.style.display = 'none';
          document.getElementById('zipFileInput').value = '';
          return;
        }
      }
      statusEl.textContent = `업로드 및 무결성 검증 완료 (${fileList.length}개 파일). 클릭하여 추가 업로드`;
      if (trackEl) trackEl.style.display = 'none';
      document.getElementById('zipFileInput').value = '';
      fetchStatus();
    }

    async function toggleTakeoutAutoDelete(enabled) {
      const msgEl = document.getElementById('connMsgTakeout');
      try {
        const res = await fetch('/api/settings', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ takeout_auto_delete_zips: Boolean(enabled) })
        });
        if (res.ok && msgEl) {
          msgEl.style.color = 'var(--ok)';
          msgEl.textContent = enabled
            ? '로컬 ZIP 자동 삭제가 활성화되었습니다 (검증 통과 시에만 삭제).'
            : '로컬 ZIP 자동 삭제가 꺼졌습니다 (완료 후 수동 정리).';
        }
        fetchStatus();
      } catch (_) { }
    }

    async function deleteTakeoutArchive(filename) {
      if (!confirm(`로컬 Takeout ZIP 파일을 삭제할까요?\n\n${filename}`)) return;
      const res = await fetch(`/api/takeout/archives/${encodeURIComponent(filename)}`, {
        method: 'DELETE'
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        appendLog(new Date(), `ZIP 삭제 실패: ${data.error || filename}`, 'error');
        return;
      }
      fetchStatus();
    }

    async function cleanupTakeoutArchives() {
      if (!confirm('Takeout 폴더의 모든 로컬 .zip 아카이브를 삭제할까요?\n(Immich/Nextcloud에 백업된 파일은 영향을 받지 않습니다.)')) return;
      const res = await fetch('/api/takeout/cleanup', { method: 'POST' });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        appendLog(new Date(), `ZIP 일괄 정리 실패: ${data.error || res.status}`, 'error');
        return;
      }
      fetchStatus();
    }

    const dropzone = document.getElementById('zipDropzone');
    if (dropzone) {
      dropzone.addEventListener('dragover', (e) => {
        e.preventDefault();
        dropzone.classList.add('dragover');
      });
      dropzone.addEventListener('dragleave', () => dropzone.classList.remove('dragover'));
      dropzone.addEventListener('drop', (e) => {
        e.preventDefault();
        dropzone.classList.remove('dragover');
        if (e.dataTransfer && e.dataTransfer.files) {
          handleZipFileSelect(e.dataTransfer.files);
        }
      });
    }

    function scheduleStatusRefresh(delayMs = 1200) {
      if (statusRefreshTimer) {
        clearTimeout(statusRefreshTimer);
      }
      statusRefreshTimer = setTimeout(() => {
        statusRefreshTimer = null;
        fetchStatus();
      }, delayMs);
    }

    function scheduleJobRunsRefresh(delayMs = 120) {
      if (jobRunsRefreshTimer) {
        clearTimeout(jobRunsRefreshTimer);
      }
      jobRunsRefreshTimer = setTimeout(() => {
        jobRunsRefreshTimer = null;
        fetchJobRuns();
      }, delayMs);
    }

    async function fetchStatus(force = false) {
      if (!force && statusFetchInFlight) return;
      const reqSeq = ++statusFetchSeq;
      statusFetchInFlight = true;
      try {
        const res = await fetch('/api/status');
        if (!res.ok) return;
        const d = await res.json();
        if (reqSeq >= latestAppliedStatusSeq) {
          latestAppliedStatusSeq = reqSeq;
          renderStatus(d);
        }
      } catch (_) {
      } finally {
        if (reqSeq === statusFetchSeq) {
          statusFetchInFlight = false;
        }
      }
    }

    function setInputIfUntouched(id, val) {
      const el = document.getElementById(id);
      if (!el || document.activeElement === el) return;
      if (!settingsFormInitialized || el.value === '') {
        el.value = val ?? '';
      }
    }

    function renderCardBadge(badgeId, msgId, configured, connObj, disabledMode) {
      const badge = document.getElementById(badgeId);
      const msgEl = document.getElementById(msgId);
      if (!badge) return;

      if (disabledMode) {
        badge.innerHTML = '<span class="dot"></span>비활성 (미사용)';
        if (msgEl) msgEl.textContent = '';
        return;
      }

      if (!configured) {
        badge.innerHTML = '<span class="dot"></span>미설정';
        if (msgEl && (!connObj || !connObj.verified)) msgEl.textContent = '';
        if (msgEl && connObj && connObj.verified && !connObj.ok) {
          msgEl.style.color = 'var(--err)';
          msgEl.textContent = connObj.message;
        }
        return;
      }

      if (connObj && connObj.verified) {
        if (connObj.ok) {
          badge.innerHTML = '<span class="dot ok"></span>연결 확인됨';
          if (msgEl) {
            msgEl.style.color = 'var(--ok)';
            msgEl.textContent = connObj.message;
          }
        } else {
          badge.innerHTML = '<span class="dot err"></span>연결 실패';
          if (msgEl) {
            msgEl.style.color = 'var(--err)';
            msgEl.textContent = connObj.message;
          }
        }
      } else {
        badge.innerHTML = '<span class="dot warn"></span>연결 확인 필요';
        if (msgEl) {
          msgEl.style.color = 'var(--muted)';
          msgEl.textContent = '저장 및 연결 확인 버튼을 눌러 연결을 검증하세요.';
        }
      }
    }

    function renderNavigationAndReadiness(d) {
      const r = d.readiness || {};
      latestReadiness = r;

      const syncTab = document.getElementById('navTabSync');
      const repairTab = document.getElementById('navTabRepair');
      const cleanupTab = document.getElementById('navTabCleanup');
      const syncBadge = document.getElementById('navSyncBadge');
      const repairBadge = document.getElementById('navRepairBadge');
      const cleanupBadge = document.getElementById('navCleanupBadge');
      const settingsBadge = document.getElementById('navSettingsBadge');

      const canOpenSync = Boolean(r.sync_tab_enabled);
      const canOpenRepair = Boolean(r.targets_ready);
      const canOpenCleanup = Boolean(r.delete_tab_enabled || r.targets_ready);
      const anomalyCount = (d.repair_info && d.repair_info.nextcloud_anomaly_count) || 0;

      if (syncTab) syncTab.disabled = !canOpenSync;
      if (repairTab) repairTab.disabled = !canOpenRepair;
      if (cleanupTab) cleanupTab.disabled = !canOpenCleanup;

      if (syncBadge) {
        syncBadge.className = 'nav-pill';
        if (canOpenSync) {
          syncBadge.textContent = `${(r.verified_sources || []).length}개`;
          syncBadge.classList.add('ready');
        } else {
          syncBadge.textContent = '잠김';
        }
      }

      if (repairBadge) {
        repairBadge.className = 'nav-pill';
        if (!canOpenRepair) {
          repairBadge.textContent = '잠김';
        } else if (anomalyCount > 0) {
          repairBadge.textContent = `${anomalyCount}건`;
          repairBadge.classList.add('warn');
        } else {
          repairBadge.textContent = '준비';
          repairBadge.classList.add('ready');
        }
      }

      if (cleanupBadge) {
        cleanupBadge.className = 'nav-pill';
        if (canOpenCleanup) {
          cleanupBadge.textContent = '주의';
          cleanupBadge.classList.add('warn');
        } else {
          cleanupBadge.textContent = '잠김';
        }
      }

      if (settingsBadge) {
        settingsBadge.className = 'nav-pill';
        if (r.sync_tab_enabled) {
          settingsBadge.textContent = '준비';
          settingsBadge.classList.add('ready');
        } else if (r.targets_ready) {
          settingsBadge.textContent = '소스 대기';
          settingsBadge.classList.add('warn');
        } else {
          settingsBadge.textContent = '설정 필요';
        }
      }

      if (!initialRouteResolved) {
        initialRouteResolved = true;
        selectMainTab(canOpenSync ? 'sync' : (canOpenRepair ? 'repair' : 'settings'), true);
      } else {
        if (currentTab === 'sync' && !canOpenSync) selectMainTab('settings', true);
        if (currentTab === 'repair' && !canOpenRepair) selectMainTab('settings', true);
        if (currentTab === 'cleanup' && !canOpenCleanup) selectMainTab('settings', true);
      }

      const headline = document.getElementById('readinessHeadline');
      const subline = document.getElementById('readinessSubline');
      const nextStepBtn = document.getElementById('readinessNextStepBtn');
      if (r.sync_tab_enabled) {
        const names = (r.verified_sources || []).map(s => SOURCE_NAMES[s] || s).join(', ');
        headline.textContent = '연동 검증 완료 — 모든 워크플로우가 활성화되었습니다';
        subline.textContent = `활성화된 데이터 소스: ${names}`;
        readinessNextStepTarget = null;
        if (nextStepBtn) nextStepBtn.style.display = 'none';
      } else if (!r.targets_ready) {
        headline.textContent = '1단계: 타겟 스토리지(Immich / Nextcloud) 연결 확인이 필요합니다';
        subline.textContent = '타겟 스토리지 탭에서 필수 항목을 입력하고 [저장 및 연결 확인]을 실행하세요.';
        readinessNextStepTarget = 'targets';
        if (nextStepBtn) {
          nextStepBtn.textContent = '타겟 스토리지로 이동';
          nextStepBtn.style.display = currentSettingsSubtab === 'targets' ? 'none' : 'inline-flex';
        }
      } else {
        headline.textContent = '2단계: 최소 1개 이상의 데이터 소스 연결 확인이 필요합니다';
        subline.textContent = '타겟 서버는 준비되었습니다. 네이버 MYBOX 또는 Google Takeout(포토·드라이브)의 연결을 확인하세요.';
        readinessNextStepTarget = 'sources';
        if (nextStepBtn) {
          nextStepBtn.textContent = '데이터 소스로 이동';
          nextStepBtn.style.display = currentSettingsSubtab === 'sources' ? 'none' : 'inline-flex';
        }
      }
    }

    function renderVerifiedSyncCards(d) {
      const container = document.getElementById('verifiedSourceList');
      const sources = (d.readiness && d.readiness.verified_sources) || [];
      const allStats = d.all_stats || {};
      const archivesCount = ((d.takeout_info || {}).archives || []).length;
      const isIdle = (d.state || 'idle') === 'idle';
      const disAttr = isIdle ? '' : 'disabled';

      const anomalyCount = (d.repair_info && d.repair_info.nextcloud_anomaly_count) || 0;
      const gdriveImmichCount = (d.repair_info && d.repair_info.gdrive_immich_count) || 0;
      const anomalyEl = document.getElementById('repairAnomalyCount');
      if (anomalyEl) anomalyEl.textContent = `${anomalyCount.toLocaleString()}건`;
      const btnAnomalies = document.getElementById('btnRepairAnomalies');
      const btnStageGdrive = document.getElementById('btnStageGdriveAlbum');
      const btnAlbum = document.getElementById('btnRepairAlbum');
      const btnAll = document.getElementById('btnRepairAll');
      const btnMergeDupDryRun = document.getElementById('btnMergeDupDryRun');
      const btnMergeDupExecute = document.getElementById('btnMergeDupExecute');
      const btnStackBurstsExecute = document.getElementById('btnStackBurstsExecute');
      const btnModalStackBursts = document.getElementById('btnModalStackBursts');
      const btnStackSimilarExecute = document.getElementById('btnStackSimilarExecute');
      const btnModalStackSimilar = document.getElementById('btnModalStackSimilar');
      const btnDismissDistinctExecute = document.getElementById('btnDismissDistinctExecute');
      const btnModalDismissDistinct = document.getElementById('btnModalDismissDistinct');
      const btnRepairBrokenDryRun = document.getElementById('btnRepairBrokenDryRun');
      const btnRepairBrokenExecute = document.getElementById('btnRepairBrokenExecute');
      const btnRestoreTrashedMovDryRun = document.getElementById('btnRestoreTrashedMovDryRun');
      const btnRestoreTrashedMovExecute = document.getElementById('btnRestoreTrashedMovExecute');
      const btnAuditTrashDryRun = document.getElementById('btnAuditTrashDryRun');
      const btnAuditTrashExecute = document.getElementById('btnAuditTrashExecute');
      const targetsReady = Boolean(d.readiness && d.readiness.targets_ready);
      if (btnStageGdrive) {
        btnStageGdrive.textContent = `1. 앨범에 담기 (${gdriveImmichCount.toLocaleString()}건)`;
        btnStageGdrive.disabled = !isIdle || !targetsReady;
      }
      if (btnAnomalies) btnAnomalies.disabled = !isIdle || !targetsReady;
      if (btnAlbum) btnAlbum.disabled = !isIdle || !targetsReady;
      if (btnAll) btnAll.disabled = !isIdle || !targetsReady;
      const dbRenameBlocked = isImmichDbRenameBlocked();
      if (btnMergeDupDryRun) btnMergeDupDryRun.disabled = !isIdle || !targetsReady || dbRenameBlocked;
      if (btnMergeDupExecute) btnMergeDupExecute.disabled = !isIdle || !targetsReady || dbRenameBlocked;
      if (btnStackBurstsExecute) btnStackBurstsExecute.disabled = !isIdle || !targetsReady;
      if (btnModalStackBursts) btnModalStackBursts.disabled = !isIdle || !targetsReady;
      if (btnStackSimilarExecute) btnStackSimilarExecute.disabled = !isIdle || !targetsReady;
      if (btnModalStackSimilar) btnModalStackSimilar.disabled = !isIdle || !targetsReady;
      if (btnDismissDistinctExecute) btnDismissDistinctExecute.disabled = !isIdle || !targetsReady;
      if (btnModalDismissDistinct) btnModalDismissDistinct.disabled = !isIdle || !targetsReady;
      renderDupMergeDbIndicator();
      if (btnRepairBrokenDryRun) btnRepairBrokenDryRun.disabled = !isIdle || !targetsReady;
      if (btnRepairBrokenExecute) btnRepairBrokenExecute.disabled = !isIdle || !targetsReady;
      if (btnRestoreTrashedMovDryRun) btnRestoreTrashedMovDryRun.disabled = !isIdle || !targetsReady;
      if (btnRestoreTrashedMovExecute) btnRestoreTrashedMovExecute.disabled = !isIdle || !targetsReady;
      if (btnAuditTrashDryRun) btnAuditTrashDryRun.disabled = !isIdle || !targetsReady;
      if (btnAuditTrashExecute) btnAuditTrashExecute.disabled = !isIdle || !targetsReady;

      syncTrashAuditFromStatus(d.repair_info || {}, isIdle);
      syncDupMergeFromStatus(d.repair_info || {}, isIdle);

      const globalBtn = document.getElementById('globalSyncBtn');
      if (!isIdle) {
        globalBtn.textContent = d.state === 'stopping' ? '정지 중...' : '일시정지';
        globalBtn.disabled = d.state === 'stopping';
      } else {
        globalBtn.disabled = sources.length === 0;
        globalBtn.textContent = sources.length > 1
          ? `연동된 소스 전체 순차 동기화 (${sources.length}개)`
          : '전체 스캔 + 동기화 시작';
      }

      if (sources.length === 0) {
        const emptyHtml = '<div class="empty-state">연결 확인된 데이터 소스가 없습니다.</div>';
        if (lastVerifiedSyncCardsHtml !== emptyHtml) {
          lastVerifiedSyncCardsHtml = emptyHtml;
          container.innerHTML = emptyHtml;
        }
        return;
      }

      const existingTakeoutDetails = document.getElementById('takeoutReconcileDetails');
      if (existingTakeoutDetails) {
        takeoutReconcileDetailsOpen = Boolean(existingTakeoutDetails.open);
      }

      const nextSyncHtml = sources.map(src => {
        const s = allStats[src] || {};
        const immichDone = (s.uploaded_immich_created || 0) + (s.uploaded_immich_duplicate || 0);
        const totalBackedBytes = (s.uploaded_bytes || 0) + (s.deleted_bytes || 0);
        const failed = s.failed_files || 0;
        const takeoutInfo = d.takeout_info || {};
        const autoDelLabel = takeoutInfo.auto_delete_zips ? '검증 후 자동 삭제' : '자동 삭제 꺼짐 (수동 정리)';
        const subInfo = src === 'takeout'
          ? `ZIP ${archivesCount}개 · ${autoDelLabel}`
          : `폴더 ${s.scanned_folders || 0}개 · ${formatBytes(s.pending_bytes)}`;

        const recSummary = src === 'takeout' ? takeoutInfo.reconcile_summary : null;
        const recIgnoreWinners = src === 'takeout' ? Boolean(takeoutInfo.reconcile_ignore_merged_winners) : false;
        const hasTakeoutHistory = src === 'takeout' && ((s.total_files || 0) > 0 || (s.deleted_files || 0) > 0);
        const takeoutReconcileFooter = src === 'takeout' ? `
          <div class="takeout-reconcile-band">
            <div class="takeout-reconcile-head">
              <span class="takeout-reconcile-title">Takeout 누락 점검 · 안전 보충</span>
              <label class="inline-check" style="color:var(--text);">
                <input id="chkTakeoutIgnoreMergedWinners" type="checkbox" ${takeoutReconcileIgnoreWinners ? 'checked' : ''} ${disAttr} onchange="setTakeoutReconcileIgnoreWinners(this.checked)">
                <span>이전 중복 승자 매핑 무시 (순수 실물 SHA-1 대조)</span>
              </label>
            </div>
            ${hasTakeoutHistory ? `<div style="font-size:12px;color:var(--warn);margin-bottom:10px;">이전 Takeout 이력이 있습니다. 재업로드·재처리 시 아래 <strong>[1. 누락 점검] &rarr; [2. 누락분 보충]</strong>을 권장합니다.</div>` : ''}
            <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
              <div style="display:flex;gap:8px;flex-wrap:wrap;">
                <button id="btnTakeoutReconcileDryRun" class="btn btn-sm" ${disAttr} onclick="startRepairJob('takeout_reconcile', true)">1. 누락 점검 (Dry-run)</button>
                <button id="btnTakeoutReconcileExecute" class="btn btn-primary btn-sm" ${disAttr} onclick="startRepairJob('takeout_reconcile', false)">2. 누락분만 안전 보충</button>
                <button id="btnOpenTakeoutReconcileModal" class="btn btn-sm" ${recSummary ? '' : 'disabled'} onclick="openTakeoutReconcileModal()">점검 리포트${recSummary ? ` (주의 ${(recSummary.missing_immich || 0) + (recSummary.missing_nextcloud || 0) + (recSummary.in_immich_trash || 0) + (recSummary.failed || 0)}건)` : ''}</button>
              </div>
              ${recSummary ? `
                <div class="num" style="font-size:11.5px;color:var(--muted);">
                  ${recIgnoreWinners ? '[순수 실물 대조] ' : ''}활성 ${recSummary.already_in_immich || 0} · 승자생존 ${recSummary.covered_by_merged_winner || 0} · 휴지통 주의 ${recSummary.in_immich_trash || 0} · 누락 ${(recSummary.missing_immich || 0) + (recSummary.missing_nextcloud || 0)} · 보충 ${(recSummary.uploaded_immich || 0) + (recSummary.uploaded_nextcloud || 0)}${(recSummary.failed || 0) > 0 ? ` · 실패 ${recSummary.failed}` : ''}
                </div>
              ` : '<div style="font-size:11.5px;color:var(--subtle);">ZIP SHA-1과 Immich 활성/휴지통·Nextcloud를 직접 대조합니다.</div>'}
            </div>
            <details id="takeoutReconcileDetails" class="detail-disclosure" style="margin-top:8px;" ${takeoutReconcileDetailsOpen ? 'open' : ''} ontoggle="takeoutReconcileDetailsOpen = this.open">
              <summary>순수 실물 SHA-1 대조 옵션 설명 보기</summary>
              <div class="detail-disclosure-body">
                체크 시 과거 DB의 중복 승자 기록을 신뢰하지 않고, Immich 활성 사진첩에 동일 SHA-1 실물이 없을 때만 누락으로 판정·재업로드합니다 (Nextcloud는 경로·크기 및 서버 제공 시 SHA-1 대조).
              </div>
            </details>
          </div>
        ` : '';

        return `
          <div class="source-card">
            <div class="source-card-header">
              <div class="source-card-title-wrap">
                <span class="source-card-title">${SOURCE_NAMES[src] || src}</span>
                <span class="verified-chip"><span class="dot ok"></span>연결 확인됨</span>
              </div>
              <div class="action-toolbar">
                <button class="btn btn-primary" ${disAttr} onclick="startSingleJob('${src}', 'auto', false)">스캔 + 동기화</button>
                <button class="btn" ${disAttr} onclick="startSingleJob('${src}', 'scan', false)">스캔만</button>
                <button class="btn" ${disAttr} onclick="startSingleJob('${src}', 'sync', false)">동기화만</button>
              </div>
            </div>
            <div class="source-metrics">
              <div class="s-metric">
                <div class="s-metric-label">대기 중 (Pending)</div>
                <div class="s-metric-val num">${(s.pending_files || 0).toLocaleString()}</div>
                <div class="s-metric-sub num">${subInfo}</div>
              </div>
              <div class="s-metric">
                <div class="s-metric-label">Immich 완료</div>
                <div class="s-metric-val num">${immichDone.toLocaleString()}</div>
                <div class="s-metric-sub num">신규 ${s.uploaded_immich_created || 0} · 중복 ${s.uploaded_immich_duplicate || 0}</div>
              </div>
              <div class="s-metric">
                <div class="s-metric-label">Nextcloud 완료</div>
                <div class="s-metric-val num">${(s.uploaded_nextcloud || 0).toLocaleString()}</div>
                <div class="s-metric-sub num">누적 ${formatBytes(totalBackedBytes)}</div>
              </div>
              <div class="s-metric">
                <div class="s-metric-label">실패 항목</div>
                <div class="s-metric-val num">${failed}</div>
                <div class="s-metric-sub">
                  <span>재시도 대기</span>
                  ${failed > 0 ? `<button class="link-btn" onclick="retryFailed('${src}')">재시도</button>` : ''}
                </div>
              </div>
            </div>
            ${takeoutReconcileFooter}
          </div>
        `;
      }).join('');
      if (lastVerifiedSyncCardsHtml !== nextSyncHtml) {
        lastVerifiedSyncCardsHtml = nextSyncHtml;
        container.innerHTML = nextSyncHtml;
      }
      syncTakeoutReconcileFromStatus(d.takeout_info || {}, isIdle);
    }

    function renderVerifiedCleanupCards(d) {
      const container = document.getElementById('verifiedCleanupList');
      const cloudSources = (d.readiness && d.readiness.verified_cloud_sources) || [];
      const allStats = d.all_stats || {};
      const isIdle = (d.state || 'idle') === 'idle';
      const disAttr = isIdle ? '' : 'disabled';

      const t = d.takeout_info || {};
      const archives = t.archives || [];
      const totalZipBytes = archives.reduce((acc, a) => acc + (Number(a.size_bytes) || 0), 0);
      const cleanupTakeoutSummary = document.getElementById('cleanupTakeoutSummary');
      if (cleanupTakeoutSummary) {
        cleanupTakeoutSummary.textContent = `${archives.length}개 · ${formatBytes(totalZipBytes)}`;
      }
      const cleanupTakeoutAuto = document.getElementById('cleanupTakeoutAutoStatus');
      if (cleanupTakeoutAuto) {
        const autoDel = Boolean(t.auto_delete_zips ?? (d.config_summary && d.config_summary.takeout_auto_delete_zips));
        cleanupTakeoutAuto.textContent = autoDel
          ? '자동 삭제 켜짐 — 동기화·검증 완료 시 로컬 ZIP을 자동 정리합니다. 원격 클라우드 삭제 대상에서는 제외됩니다.'
          : '자동 삭제 꺼짐(수동 정리) — 로컬 아카이브인 Google Takeout은 원격 클라우드 삭제 대상에서 자동 제외됩니다.';
      }
      const shortcutCleanupBtn = document.getElementById('btnCleanupTakeoutZipsShortcut');
      if (shortcutCleanupBtn) {
        shortcutCleanupBtn.disabled = !isIdle || archives.length === 0;
      }

      if (cloudSources.length === 0) {
        const emptyCleanupHtml = `
          <div class="tool-card">
            <div class="empty-state">
              연결 확인된 원격 클라우드 소스(MYBOX)가 없습니다.
              <button type="button" class="link-btn" style="margin-left:6px;" onclick="openSettingsSubtab('sources')">연동 설정 &gt; 데이터 소스로 이동</button>
            </div>
          </div>
        `;
        if (lastVerifiedCleanupCardsHtml !== emptyCleanupHtml) {
          lastVerifiedCleanupCardsHtml = emptyCleanupHtml;
          container.innerHTML = emptyCleanupHtml;
        }
        return;
      }

      const nextCleanupHtml = cloudSources.map(src => {
        const s = allStats[src] || {};
        const backedUpCount = (s.uploaded_immich_created || 0) + (s.uploaded_immich_duplicate || 0) + (s.uploaded_nextcloud || 0);

        return `
          <div class="source-card">
            <div class="source-card-header">
              <div class="source-card-title-wrap">
                <span class="source-card-title">${SOURCE_NAMES[src] || src}</span>
                <span class="verified-chip"><span class="dot ok"></span>연결 확인됨</span>
              </div>
              <div class="action-toolbar">
                <button class="btn" ${disAttr} onclick="startSingleJob('${src}', 'delete', true)">1. 삭제 미리보기 (Dry-run)</button>
                <button class="btn btn-danger-outline" ${disAttr} onclick="openDeleteModal('${src}')">2. 재검증 후 휴지통 이동</button>
              </div>
            </div>
            <div class="source-metrics cleanup-grid">
              <div class="s-metric">
                <div class="s-metric-label">정리 가능 대상 (NAS 백업 완료 파일)</div>
                <div class="s-metric-val num">${backedUpCount.toLocaleString()}건</div>
                <div class="s-metric-sub num">백업 누적 용량: ${formatBytes(s.uploaded_bytes)}</div>
              </div>
              <div class="s-metric">
                <div class="s-metric-label">누적 원격 휴지통 이동 완료</div>
                <div class="s-metric-val num">${(s.deleted_files || 0).toLocaleString()}건</div>
                <div class="s-metric-sub num">확보된 클라우드 용량: ${formatBytes(s.deleted_bytes)}</div>
              </div>
            </div>
          </div>
        `;
      }).join('');
      if (lastVerifiedCleanupCardsHtml !== nextCleanupHtml) {
        lastVerifiedCleanupCardsHtml = nextCleanupHtml;
        container.innerHTML = nextCleanupHtml;
      }
    }

    function renderImmichDbBadge(c, connObj) {
      const badge = document.getElementById('badgeImmichDb');
      const msgEl = document.getElementById('connMsgImmichDb');
      if (!badge) return;

      if (!c.enable_immich_db_rename) {
        badge.innerHTML = '<span class="dot"></span>비활성';
        if (msgEl) msgEl.textContent = '';
        return;
      }

      if (!c.immich_db_configured) {
        badge.innerHTML = '<span class="dot warn"></span>DB URL 미설정';
        if (msgEl) {
          if (connObj && connObj.verified && !connObj.ok) {
            msgEl.style.color = 'var(--err)';
            msgEl.textContent = connObj.message || '';
          } else {
            msgEl.style.color = 'var(--muted)';
            msgEl.textContent = 'PostgreSQL URL을 입력한 뒤 [저장 및 DB 수정 권한 확인]을 누르세요.';
          }
        }
        return;
      }

      if (connObj && connObj.verified) {
        if (connObj.ok) {
          badge.innerHTML = '<span class="dot ok"></span>DB 수정 가능';
          if (msgEl) {
            msgEl.style.color = 'var(--ok)';
            msgEl.textContent = connObj.message || '';
          }
        } else {
          badge.innerHTML = '<span class="dot err"></span>DB 접근 불가';
          if (msgEl) {
            msgEl.style.color = 'var(--err)';
            msgEl.textContent = connObj.message || '';
          }
        }
      } else {
        badge.innerHTML = '<span class="dot warn"></span>연결 확인 필요';
        if (msgEl) {
          msgEl.style.color = 'var(--muted)';
          msgEl.textContent = '저장 및 DB 수정 권한 확인 버튼을 눌러 권한과 Immich API 일치를 검증하세요.';
        }
      }
    }

    function renderSettingsCards(d) {
      const c = d.config_summary || {};
      const conn = d.connections || {};
      const t = d.takeout_info || {};
      const archives = t.archives || [];

      if (!settingsFormInitialized) {
        document.getElementById('cfgEnableNextcloud').checked = Boolean(c.enable_nextcloud);
        toggleNextcloudFields();
        const dbChk = document.getElementById('cfgEnableImmichDbRename');
        if (dbChk) {
          dbChk.checked = Boolean(c.enable_immich_db_rename);
          toggleImmichDbFields();
        }
      }

      renderCardBadge('badgeImmich', 'connMsgImmich', c.immich_configured, conn.immich, false);
      renderImmichDbBadge(c, conn.immich_db);
      renderCardBadge('badgeNextcloud', 'connMsgNextcloud', c.nextcloud_configured, conn.nextcloud, !c.enable_nextcloud);
      renderCardBadge('badgeMybox', 'connMsgMybox', c.mybox_configured, conn.mybox, false);

      const dotTargets = document.getElementById('subtabDotTargets');
      if (dotTargets) {
        dotTargets.className = 'dot';
        const immichFailed = Boolean(conn.immich && conn.immich.verified && !conn.immich.ok);
        const ncFailed = Boolean(c.enable_nextcloud && conn.nextcloud && conn.nextcloud.verified && !conn.nextcloud.ok);
        if (d.readiness && d.readiness.targets_ready) {
          dotTargets.classList.add('ok');
        } else if (immichFailed || ncFailed) {
          dotTargets.classList.add('err');
        } else if (c.immich_configured || (c.enable_nextcloud && c.nextcloud_configured)) {
          dotTargets.classList.add('warn');
        }
      }
      const dotSources = document.getElementById('subtabDotSources');
      if (dotSources) {
        dotSources.className = 'dot';
        const verifiedSources = (d.readiness && d.readiness.verified_sources) || [];
        if (verifiedSources.length > 0) dotSources.classList.add('ok');
        else if (c.mybox_configured || archives.length > 0) dotSources.classList.add('warn');
      }
      const dotAdvanced = document.getElementById('subtabDotAdvanced');
      if (dotAdvanced) {
        dotAdvanced.className = 'dot';
        if (c.enable_immich_db_rename) {
          dotAdvanced.classList.add(conn.immich_db && conn.immich_db.ok ? 'ok' : 'err');
        }
      }
      const takeoutCleanedCount = ((d.all_stats && d.all_stats.takeout && d.all_stats.takeout.deleted_files) || 0);
      if (archives.length === 0 && takeoutCleanedCount > 0) {
        const tBadge = document.getElementById('badgeTakeout');
        const tMsg = document.getElementById('connMsgTakeout');
        if (tBadge) tBadge.innerHTML = '<span class="dot ok"></span>정리 완료 (새 ZIP 대기)';
        if (tMsg) {
          tMsg.style.color = 'var(--ok)';
          tMsg.textContent = (conn.takeout && conn.takeout.message) || `동기화 완료 후 로컬 ZIP 자동 삭제됨 (누적 ${takeoutCleanedCount}건 이주 완료)`;
        }
      } else {
        renderCardBadge('badgeTakeout', 'connMsgTakeout', archives.length > 0, conn.takeout, false);
      }

      document.getElementById('cfgImmichApiKey').placeholder = c.immich_configured
        ? '•••••••• (저장됨 — 변경 시에만 입력)'
        : 'Immich API Key 입력';
      const immichDbInput = document.getElementById('cfgImmichDbUrl');
      if (immichDbInput) {
        immichDbInput.placeholder = c.immich_db_configured
          ? '•••••••• (저장됨 — 변경 시에만 입력)'
          : 'postgres://postgres:비밀번호@호스트:5432/immich?sslmode=disable';
      }
      const btnClearDb = document.getElementById('btnClearImmichDbUrl');
      if (btnClearDb) {
        btnClearDb.style.display = c.immich_db_configured ? 'inline-flex' : 'none';
      }
      const dbHintEl = document.getElementById('immichDbTargetHint');
      if (dbHintEl) {
        dbHintEl.textContent = (c.immich_db_configured && c.immich_db_target_hint)
          ? `대상: ${c.immich_db_target_hint}`
          : '';
      }
      document.getElementById('cfgNextcloudPassword').placeholder = c.nextcloud_configured
        ? '•••••••• (저장됨 — 변경 시에만 입력)'
        : 'Nextcloud 앱 비밀번호 입력';
      document.getElementById('cfgMyboxPat').placeholder = c.mybox_configured
        ? '•••••••• (저장됨 — 변경 시에만 입력)'
        : 'MYBOX PAT 토큰 입력';

      setInputIfUntouched('cfgImmichUrl', c.immich_url || '');
      setInputIfUntouched('cfgNextcloudUrl', c.nextcloud_url || '');
      setInputIfUntouched('cfgNextcloudBaseDir', c.nextcloud_base_dir || '/');
      setInputIfUntouched('cfgNextcloudUser', c.nextcloud_user || '');
      setInputIfUntouched('cfgMyboxApiBase', c.mybox_api_base || 'https://open-api.mybox.naver.com');
      setInputIfUntouched('cfgTakeoutDir', t.dir || c.takeout_dir || '/data/takeout');
      setInputIfUntouched('cfgConcurrency', c.concurrency || 3);
      setInputIfUntouched('cfgRateLimitRps', c.rate_limit_rps || 5);
      setInputIfUntouched('cfgSyncInterval', c.sync_interval_minutes ?? 0);

      settingsFormInitialized = true;

      const autoDelChk = document.getElementById('cfgTakeoutAutoDelete');
      if (autoDelChk && document.activeElement !== autoDelChk) {
        autoDelChk.checked = Boolean(t.auto_delete_zips ?? c.takeout_auto_delete_zips);
      }

      const warnBox = document.getElementById('takeoutWarningsBox');
      const warnings = t.warnings || [];
      if (warnBox) {
        if (warnings.length > 0) {
          warnBox.style.display = 'block';
          warnBox.innerHTML = warnings.map(w => `<div>${escapeHtml(w)}</div>`).join('');
        } else {
          warnBox.style.display = 'none';
          warnBox.innerHTML = '';
        }
      }

      const isIdleNow = currentJobState === 'idle';
      const cleanupBtn = document.getElementById('btnCleanupTakeoutZips');
      if (cleanupBtn) {
        cleanupBtn.disabled = !isIdleNow || archives.length === 0;
      }

      const totalZipBytes = archives.reduce((acc, a) => acc + (Number(a.size_bytes) || 0), 0);
      document.getElementById('takeoutArchiveSummary').textContent = `${archives.length}개 · ${formatBytes(totalZipBytes)}`;
      const archiveListEl = document.getElementById('takeoutArchiveList');
      if (archives.length > 0) {
        archiveListEl.innerHTML = archives.map(a => `
          <div class="archive-row" style="align-items:center;gap:8px;">
            <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(a.name)}</span>
            <span style="display:inline-flex;align-items:center;gap:8px;flex-shrink:0;">
              <span class="num" style="color:var(--muted);">${formatBytes(a.size_bytes)}</span>
              <button class="btn btn-ghost" style="padding:1px 6px;font-size:11px;color:var(--err);" ${isIdleNow ? '' : 'disabled'} data-filename="${escapeHtml(a.name)}" onclick="deleteTakeoutArchive(this.dataset.filename)">삭제</button>
            </span>
          </div>
        `).join('');
      } else {
        archiveListEl.innerHTML = '<div style="color:var(--subtle);padding:6px 0;">지정된 경로에 .zip 파일이 없습니다.</div>';
      }
    }

    function renderStatus(d) {
      const st = d.state || 'idle';
      currentJobState = st;
      latestConfigSummary = d.config_summary || {};
      latestConnections = d.connections || {};

      applyJobStateUi(st, d.active_source);

      renderNavigationAndReadiness(d);
      renderVerifiedSyncCards(d);
      renderVerifiedCleanupCards(d);
      renderSettingsCards(d);

      const allFailures = d.all_failures || [];
      const badge = document.getElementById('failureCountBadge');
      if (badge) {
        badge.textContent = allFailures.length;
        badge.classList.toggle('has-error', allFailures.length > 0);
      }
      const navActBadge = document.getElementById('navActivityBadge');
      if (navActBadge) {
        navActBadge.style.display = allFailures.length > 0 ? 'inline-flex' : 'none';
        navActBadge.textContent = allFailures.length;
        navActBadge.classList.toggle('err', allFailures.length > 0);
      }
      const drawerFailPill = document.getElementById('consoleDrawerFailPill');
      if (drawerFailPill) {
        drawerFailPill.style.display = allFailures.length > 0 ? 'inline-flex' : 'none';
        drawerFailPill.textContent = `실패 ${allFailures.length}`;
        drawerFailPill.classList.toggle('has-error', allFailures.length > 0);
      }

      const failureList = document.getElementById('failureList');
      if (allFailures.length > 0) {
        failureList.innerHTML = allFailures.map(f => `
          <div class="failure-row">
            <div>
              <div class="failure-path mono">[${escapeHtml(f.source)} → ${escapeHtml(f.target_type)}] ${escapeHtml(f.parent_path)}/${escapeHtml(f.name)}</div>
              <div class="failure-err mono">${escapeHtml(f.error_msg)}</div>
            </div>
            <div class="num" style="color:var(--subtle);font-size:11.5px;white-space:nowrap;">재시도 ${f.retry_count}회</div>
          </div>
        `).join('');
      } else {
        failureList.innerHTML = '<div class="empty-state">최근 실패한 항목이 없습니다.</div>';
      }

      if (!initialLogsLoaded && Array.isArray(d.recent_logs)) {
        initialLogsLoaded = true;
        for (const ev of d.recent_logs) {
          appendLog(ev.timestamp, ev.message || '', ev.level || 'info', ev.id ?? null);
        }
      }
    }

    function getSelectedSampleLimit() {
      const limitSelect = document.getElementById('sampleLimitSelect');
      const rawLimit = limitSelect ? Number(limitSelect.value) : 0;
      return rawLimit > 0 ? rawLimit : null;
    }

    function handleGlobalSyncAction() {
      if (currentJobState !== 'idle') {
        stopJob();
        return;
      }
      const sources = latestReadiness.verified_sources || [];
      if (sources.length === 0) return;
      startBatchJob(sources, 'auto', false);
    }

    async function startSingleJob(source, mode, dryRun) {
      await startBatchJob([source], mode, dryRun);
    }

    async function startBatchJob(sources, mode, dryRun) {
      const limit = mode === 'delete' ? null : getSelectedSampleLimit();
      const include_target_deleted = mode === 'delete' ? cleanupIncludeTargetDeleted : false;
      const res = await fetch('/api/jobs/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sources, mode, dry_run: dryRun, include_target_deleted, limit })
      });
      if (res.status === 409) {
        appendLog(new Date(), '이미 실행 중인 작업이 있습니다.', 'warn');
        return;
      }
      fetchStatus();
    }

    async function stopJob() {
      await fetch('/api/jobs/stop', { method: 'POST' });
      fetchStatus();
    }

    async function retryFailed(source) {
      await fetch('/api/jobs/retry-failed', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ source })
      });
      fetchStatus();
    }

    async function startRepairJob(mode, dryRun = false, overrideLimit = undefined, extraOptions = {}) {
      const albumInput = document.getElementById('repairAlbumInput');
      const album_name = (albumInput && albumInput.value ? albumInput.value.trim() : 'to-nextcloud') || 'to-nextcloud';
      const limit = overrideLimit !== undefined ? overrideLimit : getSelectedSampleLimit();
      const payload = { mode, album_name, dry_run: Boolean(dryRun), limit };
      if (mode === 'takeout_reconcile') {
        payload.ignore_merged_winners = (extraOptions && typeof extraOptions.ignore_merged_winners === 'boolean')
          ? extraOptions.ignore_merged_winners
          : Boolean(takeoutReconcileIgnoreWinners);
      }
      const res = await fetch('/api/jobs/repair', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        appendLog(new Date(), `사후 보정 시작 실패: ${data.error || res.statusText}`, 'error');
        fetchStatus(true);
        return;
      }
      fetchStatus();
    }
