    function openDeleteModal(source) {
      pendingDeleteSource = source;
      const name = SOURCE_NAMES[source] || source;
      document.getElementById('deleteModalTitle').textContent = `${name} 완료 항목 휴지통 이동`;
      const descEl = document.getElementById('deleteModalDesc');
      if (descEl) {
        descEl.textContent = cleanupIncludeTargetDeleted
          ? 'Immich 또는 Nextcloud로 백업이 완료(UPLOADED)된 파일 중 타겟에 보관 중이거나 사용자가 타겟에서 이미 직접 삭제한 항목을 원격 클라우드 휴지통으로 이동합니다. (통신 오류·크기 불일치·타겟 전량 유실 의심 시에는 자동 차단됩니다.) 계속하시겠습니까?'
          : 'Immich 또는 Nextcloud로 백업이 완료(UPLOADED)된 파일만 대상이 되며, 삭제 직전 타겟 서버에 파일 해시/크기가 존재하는지 100% 재검증한 뒤 원격 클라우드 휴지통으로 이동합니다. 계속하시겠습니까?';
      }
      document.getElementById('deleteModal').style.display = 'flex';
    }

    function closeDeleteModal() {
      pendingDeleteSource = null;
      document.getElementById('deleteModal').style.display = 'none';
    }

    function confirmDelete() {
      const src = pendingDeleteSource;
      closeDeleteModal();
      if (src) startSingleJob(src, 'delete', false);
    }

    function connectSSE() {
      const es = new EventSource('/api/events');
      es.onopen = async () => {
        if (sseConnectedOnce) {
          try {
            const url = lastSeenLogId > 0
              ? `/api/logs?after_id=${lastSeenLogId}&level=${encodeURIComponent(logLevelFilter)}&limit=200`
              : `/api/logs?level=${encodeURIComponent(logLevelFilter)}&limit=200`;
            const res = await fetch(url);
            if (res.ok) {
              const data = await res.json();
              for (const ev of (data.logs || [])) {
                appendLog(ev.timestamp, ev.message || '', ev.level || 'info', ev.id ?? null);
              }
            }
          } catch (_) { }
        }
        sseConnectedOnce = true;
      };
      es.onmessage = (e) => {
        try {
          const ev = JSON.parse(e.data);
          if (ev.kind !== 'progress') {
            appendLog(ev.timestamp, ev.message || '', ev.level || 'info', ev.id ?? null);
          }
          const isEmptyProgress = ev.kind === 'progress' && !ev.current_file && !ev.message;
          const labelText = ev.current_file ? `${ev.current_file}` : (ev.message || '대기 중');
          const curFileEl = document.getElementById('currentFileLabel');
          if (!isEmptyProgress && curFileEl) {
            curFileEl.textContent = labelText;
          }
          const pct = ev.total_files > 0
            ? Math.min(100, Math.round((ev.processed_files / ev.total_files) * 100))
            : 0;
          const eta = formatEta(ev.processed_files, ev.total_files, ev.speed_fps);
          const progBar = document.getElementById('progressBar');
          if (progBar) progBar.style.width = `${pct}%`;
          const progMeta = document.getElementById('progressMeta');
          if (progMeta) {
            progMeta.textContent = ev.state === 'deleting'
              ? `${pct}% (${ev.processed_files || 0}/${ev.total_files || 0}) · ${(ev.speed_fps || 0).toFixed(1)} 파일/초${eta}`
              : `${pct}% · ${(ev.speed_fps || 0).toFixed(1)} 파일/초${eta}`;
          }

          if (ev.state) {
            applyJobStateUi(ev.state, ev.source);
          }

          const prevState = currentJobState;
          if (ev.state === 'idle' || ev.state !== currentJobState) {
            currentJobState = ev.state || currentJobState;
            scheduleStatusRefresh(150);
          }
          if (ev.state === 'idle' && (prevState !== 'idle' || ev.run_id != null)) {
            runLogsCache.clear();
            if (activeViewerTab === 'runs') {
              scheduleJobRunsRefresh(80);
            }
          }

          latestJobBannerText = (ev.state && ev.state !== 'idle')
            ? `${ev.message || labelText}${ev.total_files > 0 ? ` (${pct}%)` : ''}`
            : '';
          if (trashAuditModalOpen) {
            renderTrashAuditModalJobBanner(currentJobState === 'idle');
          }
        } catch (_) { }
      };
    }

    const chkInclude = document.getElementById('chkIncludeTargetDeleted');
    if (chkInclude) chkInclude.checked = cleanupIncludeTargetDeleted;
    updateThemeButtonLabel();
    selectSettingsSubtab(currentSettingsSubtab);
    toggleConsoleDrawer(consoleDrawerOpen);
    updateSampleLimitStyle();
    fetchStatus();
    connectSSE();
    setInterval(fetchStatus, 3000);
