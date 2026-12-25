    const TRASH_AUDIT_PAGE_SIZE = 30;
    let trashAuditReport = null;
    let latestTrashAuditSummary = null;
    let latestTrashAuditGeneratedAt = '';
    let lastLoadedAuditGeneratedAt = '';
    let trashAuditSummaryKey = '';
    let trashAuditLoadedSummaryKey = '';
    let trashAuditFailedSummaryKey = '';
    let lastTrashAuditCardSummaryHtml = '';
    let trashAuditFilter = 'needs_review';
    let trashAuditFilterInitialized = false;
    let trashAuditPendingFilter = null;
    let trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
    let trashAuditLoading = false;
    let trashAuditLoadError = '';
    let trashAuditModalOpen = false;
    let trashAuditModalPrevFocus = null;
    let trashAuditBackdropMouseDown = false;
    let latestJobBannerText = '';

    function buildTrashAuditSummaryKey(genAt, summary) {
      if (!summary) return '';
      return `${genAt || ''}|${summary.deleted_count}|${summary.restored_count}|${summary.pending_safe_duplicate}|${summary.needs_review}|${summary.no_match}|${summary.total_trashed_images}|${summary.total_trashed_videos || 0}|${summary.restore_recommended || 0}|${summary.pending_restore_recommended || 0}`;
    }

    function formatAuditTimestamp(iso) {
      if (!iso) return '';
      const parsed = new Date(iso);
      if (!Number.isNaN(parsed.getTime())) {
        const pad = (n) => String(n).padStart(2, '0');
        return `스캔: ${parsed.getFullYear()}-${pad(parsed.getMonth() + 1)}-${pad(parsed.getDate())} ${pad(parsed.getHours())}:${pad(parsed.getMinutes())}:${pad(parsed.getSeconds())}`;
      }
      return `스캔: ${String(iso).slice(0, 19).replace('T', ' ')}`;
    }

    function formatFileSizeBytes(bytes) {
      if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) return '-';
      const n = Number(bytes);
      if (n < 1024) return `${n} B`;
      if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
      return `${(n / (1024 * 1024)).toFixed(2)} MB`;
    }

    function formatMatchSourceLabel(src) {
      if (src === 'checksum') return 'SHA-1 체크섬 일치';
      if (src === 'duplicate_id') return 'Immich 중복ID';
      if (src === 'smart_search') return 'Smart Search(CLIP)';
      if (src === 'filename_stem') return '파일명 일치';
      if (src === 'capture_time') return '동일 촬영시각';
      return '-';
    }

    function renderTrashAuditSummaryPills(s, clickable) {
      if (!s) return '';
      const totalImg = Number(s.total_trashed_images || 0);
      const totalVid = Number(s.total_trashed_videos || 0);
      const total = totalImg.toLocaleString();
      const totalVidStr = totalVid.toLocaleString();
      const safe = Number(s.safe_duplicate || 0).toLocaleString();
      const pendingSafe = Number(s.pending_safe_duplicate || 0).toLocaleString();
      const restoreRec = Number(s.restore_recommended || 0).toLocaleString();
      const pendingRestoreRec = Number(s.pending_restore_recommended || 0).toLocaleString();
      const needsReview = Number(s.needs_review || 0).toLocaleString();
      const noMatch = Number(s.no_match || 0).toLocaleString();
      const skippedOther = Number(s.skipped_videos || 0);
      const hits = Number(s.smart_search_hits || 0).toLocaleString();
      const fallback = Number(s.smart_search_fallback || 0).toLocaleString();

      const pill = (filterKey, cls, label, title) => clickable
        ? `<button type="button" class="audit-pill audit-pill-btn ${cls}" onclick="openTrashAuditModal('${filterKey}')" title="${escapeHtml(title)}">${escapeHtml(label)}</button>`
        : `<span class="audit-pill ${cls}">${escapeHtml(label)}</span>`;

      return `
        ${pill('all', 'num', `스캔 사진 ${total}건 · 동영상 ${totalVidStr}건`, '전체 비교 리포트 열기')}
        ${pill('restore_recommended', 'info num', `복원 권장 ${restoreRec}건 (대기 ${pendingRestoreRec}건)`, '복원 권장(삭제 금지) 목록 열기')}
        ${pill('safe_duplicate', 'ok num', `중복 확인 ${safe}건 (대기 ${pendingSafe}건)`, '중복 확인됨 목록 열기')}
        ${pill('needs_review', 'warn num', `확인 필요 ${needsReview}건`, '확인 필요 목록 열기')}
        ${pill('no_match', 'muted num', `유사본 없음(단독) ${noMatch}건`, '유사본 없음 목록 열기')}
        ${skippedOther > 0 ? `<span class="audit-pill muted num">기타 제외 ${skippedOther.toLocaleString()}건</span>` : ''}
        <span class="audit-pill muted num">CLIP 조회 ${hits}건 / 폴백 ${fallback}건</span>
        ${(s.deleted_count || 0) > 0 ? `<span class="audit-pill muted num">영구 삭제됨 ${Number(s.deleted_count).toLocaleString()}건</span>` : ''}
        ${(s.restored_count || 0) > 0 ? `<span class="audit-pill ok num">복원됨 ${Number(s.restored_count).toLocaleString()}건</span>` : ''}
      `;
    }

    function renderTrashAuditModalJobBanner(isIdle) {
      const banner = document.getElementById('trashAuditModalJobBanner');
      if (!banner) return;
      if (isIdle) {
        banner.style.display = 'none';
        banner.innerHTML = '';
        return;
      }
      const statusText = latestJobBannerText || '일괄 작업이 백그라운드에서 진행 중입니다. 완료 시 리포트가 자동으로 갱신됩니다.';
      banner.style.display = 'flex';
      banner.innerHTML = `<span><span class="dot warn" style="margin-right:6px;"></span>${escapeHtml(statusText)}</span>`;
    }

    function renderTrashAuditCardSummary(isIdle) {
      const summary = latestTrashAuditSummary;
      const targetsReady = Boolean(latestReadiness && latestReadiness.targets_ready);
      const pendingSafe = summary ? Number(summary.pending_safe_duplicate || 0) : 0;
      const pendingRestoreRec = summary ? Number(summary.pending_restore_recommended || 0) : 0;
      const execLabel = pendingSafe > 0
        ? `2. 중복 확인됨 ${pendingSafe.toLocaleString()}건 일괄 영구 삭제`
        : `2. 중복 확인됨 일괄 영구 삭제`;
      const restoreLabel = pendingRestoreRec > 0
        ? `복원 권장 ${pendingRestoreRec.toLocaleString()}건 일괄 복원`
        : `복원 권장 일괄 복원`;

      const btnRestore = document.getElementById('btnAuditTrashRestoreRecommended');
      if (btnRestore) {
        btnRestore.textContent = restoreLabel;
        btnRestore.disabled = !isIdle || !targetsReady || pendingRestoreRec === 0;
      }
      const btnModalRestore = document.getElementById('btnModalAuditTrashRestoreRecommended');
      if (btnModalRestore) {
        btnModalRestore.textContent = isIdle ? restoreLabel : '일괄 작업 진행 중...';
        btnModalRestore.disabled = !isIdle || !targetsReady || pendingRestoreRec === 0;
      }

      const btnExec = document.getElementById('btnAuditTrashExecute');
      if (btnExec) {
        btnExec.textContent = execLabel;
        btnExec.disabled = !isIdle || !targetsReady;
      }
      const btnModalExec = document.getElementById('btnModalAuditTrashExecute');
      if (btnModalExec) {
        btnModalExec.textContent = isIdle ? execLabel : '일괄 작업 진행 중...';
        btnModalExec.disabled = !isIdle || !targetsReady;
      }
      if (trashAuditModalOpen) {
        renderTrashAuditModalJobBanner(isIdle);
      }

      const btnOpen = document.getElementById('btnOpenTrashAuditModal');
      if (btnOpen) {
        if (summary) {
          const total = (Number(summary.total_trashed_images || 0) + Number(summary.total_trashed_videos || 0)).toLocaleString();
          btnOpen.disabled = false;
          btnOpen.textContent = `비교 리포트 열기 (${total}건)`;
        } else {
          btnOpen.disabled = true;
          btnOpen.textContent = '비교 리포트 열기';
        }
      }

      const summaryBar = document.getElementById('trashAuditSummaryBar');
      if (summaryBar) {
        if (summary) {
          summaryBar.style.display = 'flex';
          const nextHtml = renderTrashAuditSummaryPills(summary, true);
          if (nextHtml !== lastTrashAuditCardSummaryHtml) {
            summaryBar.innerHTML = nextHtml;
            lastTrashAuditCardSummaryHtml = nextHtml;
          }
        } else {
          summaryBar.style.display = 'none';
          if (lastTrashAuditCardSummaryHtml !== '') {
            summaryBar.innerHTML = '';
            lastTrashAuditCardSummaryHtml = '';
          }
        }
      }
    }

    function syncTrashAuditFromStatus(repairInfo, isIdle) {
      const summary = repairInfo.trash_audit_summary || null;
      const genAt = repairInfo.trash_audit_generated_at || '';
      latestTrashAuditSummary = summary;
      latestTrashAuditGeneratedAt = genAt;
      renderTrashAuditCardSummary(isIdle);

      if (!summary) {
        const hadState = Boolean(trashAuditReport || trashAuditSummaryKey || trashAuditLoadedSummaryKey);
        trashAuditReport = null;
        trashAuditSummaryKey = '';
        trashAuditLoadedSummaryKey = '';
        trashAuditFailedSummaryKey = '';
        trashAuditLoadError = '';
        if (trashAuditModalOpen && hadState) {
          renderTrashAuditModal();
        }
        return;
      }

      const nextKey = buildTrashAuditSummaryKey(genAt, summary);
      trashAuditSummaryKey = nextKey;

      if (!trashAuditModalOpen) {
        if (trashAuditReport && nextKey !== trashAuditLoadedSummaryKey) {
          trashAuditReport = null;
          trashAuditLoadedSummaryKey = '';
          trashAuditFailedSummaryKey = '';
          trashAuditLoadError = '';
        }
        return;
      }

      if (nextKey !== trashAuditLoadedSummaryKey && nextKey !== trashAuditFailedSummaryKey && !trashAuditLoading) {
        loadTrashAuditReport(false);
      } else if (trashAuditReport) {
        renderTrashAuditActionButtonsDisabled(!isIdle);
      }
    }

    function openTrashAuditModal(initialFilter) {
      if (!latestTrashAuditSummary && !trashAuditReport) return;
      const validFilters = ['restore_recommended', 'needs_review', 'no_match', 'safe_duplicate', 'all'];
      const hasExplicitFilter = Boolean(initialFilter && validFilters.includes(initialFilter));
      const needsFetch = !trashAuditReport || trashAuditLoadedSummaryKey !== trashAuditSummaryKey || Boolean(trashAuditLoadError);

      if (hasExplicitFilter) {
        trashAuditFilter = initialFilter;
        trashAuditFilterInitialized = true;
        trashAuditPendingFilter = needsFetch ? initialFilter : null;
        trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
      } else {
        trashAuditPendingFilter = null;
      }

      trashAuditFailedSummaryKey = '';
      trashAuditModalPrevFocus = document.activeElement;
      trashAuditModalOpen = true;
      const modal = document.getElementById('trashAuditModal');
      if (modal) modal.style.display = 'flex';
      document.body.style.overflow = 'hidden';

      const modalBody = document.getElementById('trashAuditModalBody');
      if (modalBody) modalBody.scrollTop = 0;

      const closeBtn = document.getElementById('btnCloseTrashAuditModal');
      if (closeBtn && typeof closeBtn.focus === 'function') {
        closeBtn.focus();
      }

      if (needsFetch) {
        if (!trashAuditLoading) {
          loadTrashAuditReport(false);
        } else {
          renderTrashAuditModal();
        }
      } else {
        renderTrashAuditModal();
      }
    }

    function closeTrashAuditModal() {
      trashAuditModalOpen = false;
      trashAuditPendingFilter = null;
      trashAuditBackdropMouseDown = false;
      const modal = document.getElementById('trashAuditModal');
      if (modal) modal.style.display = 'none';
      document.body.style.overflow = '';
      if (trashAuditModalPrevFocus && typeof trashAuditModalPrevFocus.focus === 'function') {
        try { trashAuditModalPrevFocus.focus(); } catch (_) { }
      }
      trashAuditModalPrevFocus = null;
    }

    function handleTrashAuditBackdropMouseDown(event) {
      trashAuditBackdropMouseDown = Boolean(event && event.target === event.currentTarget);
    }

    function handleTrashAuditBackdropClick(event) {
      if (trashAuditBackdropMouseDown && event && event.target === event.currentTarget) {
        closeTrashAuditModal();
      }
      trashAuditBackdropMouseDown = false;
    }

    function reloadTrashAuditReport() {
      trashAuditFailedSummaryKey = '';
      loadTrashAuditReport(true);
    }

    function retryLoadTrashAuditReport() {
      trashAuditFailedSummaryKey = '';
      loadTrashAuditReport(false);
    }

    function renderTrashAuditActionButtonsDisabled(disabled) {
      document.querySelectorAll('.audit-single-action-btn').forEach(btn => {
        btn.disabled = disabled || btn.dataset.busy === '1';
      });
    }

    function setTrashAuditAssetButtonsBusy(assetId, busy) {
      document.querySelectorAll('.audit-single-action-btn').forEach(btn => {
        if (btn.dataset.assetId === assetId) {
          btn.dataset.busy = busy ? '1' : '0';
          btn.disabled = busy || currentJobState !== 'idle';
        }
      });
    }

    async function loadTrashAuditReport(forceResetPage) {
      if (trashAuditLoading) return;
      trashAuditLoading = true;
      trashAuditLoadError = '';
      if (trashAuditModalOpen) {
        renderTrashAuditModal();
      }
      try {
        const res = await fetch('/api/trash-audit/report');
        if (!res.ok) {
          trashAuditLoadError = `HTTP ${res.status} ${res.statusText || ''}`.trim();
          trashAuditFailedSummaryKey = trashAuditSummaryKey || '__err__';
          return;
        }
        const data = await res.json();
        const prevGen = lastLoadedAuditGeneratedAt;
        trashAuditReport = data.report || null;
        trashAuditFailedSummaryKey = '';
        if (trashAuditReport) {
          const s = trashAuditReport.summary || {};
          latestTrashAuditSummary = s;
          latestTrashAuditGeneratedAt = trashAuditReport.generated_at || '';
          const loadedKey = buildTrashAuditSummaryKey(trashAuditReport.generated_at, s);
          trashAuditSummaryKey = loadedKey;
          trashAuditLoadedSummaryKey = loadedKey;

          if (trashAuditPendingFilter) {
            trashAuditFilter = trashAuditPendingFilter;
            trashAuditFilterInitialized = true;
            trashAuditPendingFilter = null;
            trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
          } else if (!trashAuditFilterInitialized || prevGen !== trashAuditReport.generated_at) {
            trashAuditFilterInitialized = true;
            if ((s.restore_recommended || 0) > 0) trashAuditFilter = 'restore_recommended';
            else if ((s.needs_review || 0) > 0) trashAuditFilter = 'needs_review';
            else if ((s.no_match || 0) > 0) trashAuditFilter = 'no_match';
            else trashAuditFilter = 'safe_duplicate';
            trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
          } else if (forceResetPage) {
            trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
          }
          lastLoadedAuditGeneratedAt = trashAuditReport.generated_at || '';
        } else {
          latestTrashAuditSummary = null;
          latestTrashAuditGeneratedAt = '';
          lastLoadedAuditGeneratedAt = '';
          trashAuditSummaryKey = '';
          trashAuditLoadedSummaryKey = '';
          trashAuditPendingFilter = null;
        }
      } catch (err) {
        trashAuditLoadError = String(err || '네트워크 오류');
        trashAuditFailedSummaryKey = trashAuditSummaryKey || '__err__';
      } finally {
        trashAuditLoading = false;
        renderTrashAuditCardSummary(currentJobState === 'idle');
        if (trashAuditModalOpen) {
          renderTrashAuditModal();
        }
      }
    }

    function confirmBulkTrashRestore() {
      const summary = latestTrashAuditSummary || (trashAuditReport && trashAuditReport.summary);
      const pendingRestore = summary ? Number(summary.pending_restore_recommended || 0) : 0;
      if (pendingRestore <= 0) return;
      const msg = `역검증에서 '복원 권장(라이브포토 연결 영상·원본 화질/용량 역전)'으로 판정된 휴지통 항목 ${pendingRestore.toLocaleString()}건을 사진첩으로 일괄 복원합니다.\n(비파괴 작업이며, 복원 직전 각 항목이 아직 휴지통에 있는지 재확인합니다.)\n계속하시겠습니까?`;
      if (!window.confirm(msg)) return;
      startRepairJob('restore_recommended_trash', false, null);
    }

    function confirmBulkTrashDelete() {
      const summary = latestTrashAuditSummary || (trashAuditReport && trashAuditReport.summary);
      const pendingSafe = summary ? Number(summary.pending_safe_duplicate || 0) : 0;
      const sampleLimit = getSelectedSampleLimit();
      const scanScopeLabel = sampleLimit ? `최대 ${sampleLimit.toLocaleString()}건 샘플 역검증 스캔` : '전체 역검증 스캔';
      const msg = pendingSafe > 0
        ? `역검증에서 '중복 확인됨'으로 판정된 휴지통 항목(사진·동영상) ${pendingSafe.toLocaleString()}건에 대해 매칭 보관본 생존을 최종 재확인한 뒤 영구 삭제(force: true)합니다.\n('복원 권장', '확인 필요', '유사본 없음' 항목은 자동 삭제에서 제외됩니다.)\n계속하시겠습니까?`
        : `저장된 리포트가 없거나 대기 중인 '중복 확인됨' 항목이 없어 ${scanScopeLabel} 후 '중복 확인됨' 항목(사진·동영상)만 최종 생존 재확인을 거쳐 영구 삭제합니다.\n계속하시겠습니까?`;
      if (!window.confirm(msg)) return;
      // When confirmed against an existing report's pending safe duplicates, pass limit=null so the backend reuses the exact reviewed report
      startRepairJob('audit_immich_trash', false, pendingSafe > 0 ? null : undefined);
    }

    function selectTrashAuditFilter(filter) {
      trashAuditFilter = filter;
      trashAuditPendingFilter = null;
      trashAuditVisibleLimit = TRASH_AUDIT_PAGE_SIZE;
      const modalBody = document.getElementById('trashAuditModalBody');
      if (modalBody) modalBody.scrollTop = 0;
      renderTrashAuditModal();
    }

    function loadMoreTrashAuditEntries() {
      trashAuditVisibleLimit += TRASH_AUDIT_PAGE_SIZE;
      renderTrashAuditModal();
    }

    function buildImmichPhotoLink(baseUrl, assetId) {
      const cleanBase = String(baseUrl || '').trim().replace(/\/+$/, '');
      if (!(cleanBase.startsWith('http://') || cleanBase.startsWith('https://'))) return '';
      return `${cleanBase}/photos/${encodeURIComponent(assetId)}`;
    }

    function renderAuditAssetSide(title, asset, immichUrl, emptyText) {
      if (!asset) {
        return `
          <div class="audit-side">
            <div class="audit-thumb-empty">보관본 없음</div>
            <div class="audit-meta">
              <div class="audit-side-tag">${escapeHtml(title)}</div>
              <div style="margin-top:4px; color:var(--muted);">${escapeHtml(emptyText)}</div>
            </div>
          </div>
        `;
      }
      const dims = (asset.width && asset.height) ? `${asset.width}×${asset.height}` : '해상도 미상';
      const dur = (asset.duration_secs !== null && asset.duration_secs !== undefined)
        ? ` · ${Number(asset.duration_secs).toFixed(1)}초`
        : '';
      const kindLabel = asset.media_kind || 'IMAGE';
      const sz = formatFileSizeBytes(asset.file_size);
      const dt = asset.capture_time ? String(asset.capture_time).slice(0, 19).replace('T', ' ') : '-';
      const link = buildImmichPhotoLink(immichUrl, asset.id);
      const thumbUrl = `/api/immich/thumbnail/${encodeURIComponent(asset.id)}`;
      return `
        <div class="audit-side">
          <img class="audit-thumb" loading="lazy" src="${escapeHtml(thumbUrl)}" alt="${escapeHtml(asset.original_file_name)}" onerror="this.style.opacity='0.25'" />
          <div class="audit-meta">
            <div class="audit-side-tag">${escapeHtml(title)} (${escapeHtml(kindLabel)})</div>
            <div class="audit-filename mono">${escapeHtml(asset.original_file_name || asset.id)}</div>
            <div class="num">${escapeHtml(dims)} · ${escapeHtml(sz)}${escapeHtml(dur)}</div>
            <div class="num">${escapeHtml(dt)}</div>
            ${link ? `<div style="margin-top:3px;"><a href="${escapeHtml(link)}" target="_blank" rel="noopener noreferrer" class="link-btn">Immich에서 보기</a></div>` : ''}
          </div>
        </div>
      `;
    }

    function renderTrashAuditModal() {
      const tsEl = document.getElementById('trashAuditModalTimestamp');
      const modalSummaryBar = document.getElementById('trashAuditModalSummaryBar');
      const errBanner = document.getElementById('trashAuditModalErrorBanner');
      const tabsEl = document.getElementById('trashAuditFilterTabs');
      const listEl = document.getElementById('trashAuditList');
      const pagerEl = document.getElementById('trashAuditPager');
      const reloadBtn = document.getElementById('btnReloadTrashReport');
      if (!modalSummaryBar || !tabsEl || !listEl || !pagerEl) return;

      if (reloadBtn) reloadBtn.disabled = trashAuditLoading;
      renderTrashAuditModalJobBanner(currentJobState === 'idle');

      const genAt = latestTrashAuditGeneratedAt || (trashAuditReport && trashAuditReport.generated_at);
      if (tsEl) tsEl.textContent = formatAuditTimestamp(genAt);

      const summary = latestTrashAuditSummary || (trashAuditReport && trashAuditReport.summary);
      if (summary) {
        modalSummaryBar.style.display = 'flex';
        modalSummaryBar.innerHTML = renderTrashAuditSummaryPills(summary, false);
      } else {
        modalSummaryBar.style.display = 'none';
        modalSummaryBar.innerHTML = '';
      }

      if (errBanner) {
        if (trashAuditLoadError && trashAuditReport) {
          errBanner.style.display = 'flex';
          errBanner.innerHTML = `
            <span>최신 리포트 갱신 실패: ${escapeHtml(trashAuditLoadError)}</span>
            <button class="btn" onclick="retryLoadTrashAuditReport()">다시 시도</button>
          `;
        } else {
          errBanner.style.display = 'none';
          errBanner.innerHTML = '';
        }
      }

      if (trashAuditLoading && !trashAuditReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = '<div class="empty-state">역검증 비교 리포트를 불러오는 중...</div>';
        pagerEl.style.display = 'none';
        return;
      }

      if (trashAuditLoadError && !trashAuditReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = `
          <div class="empty-state">
            <div>리포트를 불러오지 못했습니다: ${escapeHtml(trashAuditLoadError)}</div>
            <div style="margin-top:10px;"><button class="btn" onclick="retryLoadTrashAuditReport()">다시 시도</button></div>
          </div>
        `;
        pagerEl.style.display = 'none';
        return;
      }

      if (!trashAuditReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = '<div class="empty-state">표시할 역검증 리포트가 없습니다. 먼저 1단계 역검증 스캔을 실행하세요.</div>';
        pagerEl.style.display = 'none';
        return;
      }

      const s = trashAuditReport.summary || {};
      const entries = Array.isArray(trashAuditReport.entries) ? trashAuditReport.entries : [];
      const immichUrl = trashAuditReport.immich_url || '';

      const tabs = [
        { key: 'restore_recommended', label: `복원 권장 (${Number(s.restore_recommended || 0).toLocaleString()})` },
        { key: 'needs_review', label: `확인 필요 (${Number(s.needs_review || 0).toLocaleString()})` },
        { key: 'no_match', label: `유사본 없음 (${Number(s.no_match || 0).toLocaleString()})` },
        { key: 'safe_duplicate', label: `중복 확인됨 (${Number(s.safe_duplicate || 0).toLocaleString()})` },
        { key: 'all', label: `전체 (${entries.length.toLocaleString()})` }
      ];
      tabsEl.innerHTML = tabs.map(t => `
        <button class="audit-filter-btn ${trashAuditFilter === t.key ? 'active' : ''}" onclick="selectTrashAuditFilter('${t.key}')">${escapeHtml(t.label)}</button>
      `).join('');

      const filtered = trashAuditFilter === 'all'
        ? entries
        : entries.filter(e => e.verdict === trashAuditFilter);

      if (filtered.length === 0) {
        listEl.innerHTML = '<div class="empty-state">선택한 분류에 해당하는 항목이 없습니다.</div>';
        pagerEl.style.display = 'none';
        return;
      }

      const slice = filtered.slice(0, trashAuditVisibleLimit);
      const isBusyJob = currentJobState !== 'idle';

      listEl.innerHTML = slice.map(entry => {
        const verdictLabel = entry.verdict === 'safe_duplicate'
          ? '중복 확인됨'
          : (entry.verdict === 'restore_recommended'
            ? '복원 권장 · 삭제 금지'
            : (entry.verdict === 'needs_review' ? '확인 필요' : '유사본 없음 · 단독 삭제본'));
        const verdictClass = entry.verdict === 'safe_duplicate'
          ? 'ok'
          : (entry.verdict === 'restore_recommended'
            ? 'info'
            : (entry.verdict === 'needs_review' ? 'warn' : 'muted'));

        const metricParts = [];
        if (entry.similarity_score !== null && entry.similarity_score !== undefined) {
          metricParts.push(`유사도 ${(Number(entry.similarity_score) * 100).toFixed(1)}%`);
        }
        if (entry.dhash_distance !== null && entry.dhash_distance !== undefined) {
          metricParts.push(`dHash ${entry.dhash_distance}/64`);
        }
        if (entry.chroma_mae !== null && entry.chroma_mae !== undefined) {
          metricParts.push(`색상차 ${Number(entry.chroma_mae).toFixed(3)}`);
        }
        if (entry.max_patch_mae !== null && entry.max_patch_mae !== undefined) {
          metricParts.push(`국소차 ${(Number(entry.max_patch_mae) * 100).toFixed(1)}%`);
        }
        if (entry.p98_luma_diff !== null && entry.p98_luma_diff !== undefined) {
          metricParts.push(`상위2%차 ${(Number(entry.p98_luma_diff) * 100).toFixed(1)}%`);
        }
        if (entry.aspect_ratio_diff !== null && entry.aspect_ratio_diff !== undefined) {
          metricParts.push(`비율차 ${(Number(entry.aspect_ratio_diff) * 100).toFixed(1)}%`);
        }
        const sourceLabel = formatMatchSourceLabel(entry.match_source);
        const assetIdAttr = escapeHtml(entry.trashed.id);

        let actionHtml = '';
        if (entry.resolution === 'deleted') {
          actionHtml = '<span class="audit-pill muted">영구 삭제됨</span>';
        } else if (entry.resolution === 'restored') {
          actionHtml = '<span class="audit-pill ok">사진첩으로 복원됨</span>';
        } else {
          const dis = isBusyJob ? 'disabled' : '';
          actionHtml = `
            <button class="btn audit-single-action-btn" data-asset-id="${assetIdAttr}" onclick="executeTrashSingleAction(this.dataset.assetId, 'restore', this)" ${dis}>사진첩으로 복원</button>
            <button class="btn btn-danger-outline audit-single-action-btn" data-asset-id="${assetIdAttr}" onclick="executeTrashSingleAction(this.dataset.assetId, 'delete', this)" ${dis}>영구 삭제</button>
          `;
        }

        const isVideo = entry.trashed && entry.trashed.media_kind === 'VIDEO';
        const leftTitle = isVideo ? '휴지통 동영상 (좌)' : '휴지통 사진 (좌)';
        const rightTitle = isVideo ? '보관본 동영상 (우)' : '사진첩 보관본 (우)';
        const emptyRightText = isVideo
          ? '유사한 보관본 없음 — 직접 삭제한 단독 동영상일 수 있음'
          : '유사한 보관본 없음 — 직접 삭제한 단독 사진일 수 있음';

        return `
          <div class="audit-card">
            <div class="audit-grid">
              ${renderAuditAssetSide(leftTitle, entry.trashed, immichUrl, '')}
              <div class="audit-center">
                <div><span class="audit-pill ${verdictClass}">${escapeHtml(verdictLabel)}</span></div>
                <div class="audit-metrics num">${escapeHtml(metricParts.join(' · ') || '시각 지표 없음')}</div>
                <div class="audit-metrics">탐색 경로: ${escapeHtml(sourceLabel)}</div>
                <div class="audit-reason">${escapeHtml(entry.reason || '')}</div>
              </div>
              ${renderAuditAssetSide(rightTitle, entry.matched, immichUrl, emptyRightText)}
            </div>
            <div class="audit-actions">
              ${actionHtml}
            </div>
          </div>
        `;
      }).join('');

      if (filtered.length > slice.length) {
        pagerEl.style.display = 'block';
        const btnMore = document.getElementById('btnTrashAuditMore');
        if (btnMore) {
          btnMore.textContent = `더 보기 (${slice.length.toLocaleString()} / ${filtered.length.toLocaleString()}건)`;
        }
      } else {
        pagerEl.style.display = 'none';
      }
    }

    async function executeTrashSingleAction(assetId, action, _btnEl) {
      if (!assetId) return;
      if (action === 'delete') {
        const ok = window.confirm('이 휴지통 항목을 Immich에서 영구 삭제(force: true)합니다. 복구할 수 없습니다. 계속하시겠습니까?');
        if (!ok) return;
      }
      setTrashAuditAssetButtonsBusy(assetId, true);
      try {
        const res = await fetch('/api/trash-audit/action', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ asset_id: assetId, action })
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          appendLog(new Date(), `단건 처리 실패: ${data.error || res.statusText}`, 'error');
          setTrashAuditAssetButtonsBusy(assetId, false);
          return;
        }
        const restoredLivePhotoCompanion = action === 'restore'
          && Boolean(data.entry && data.entry.trashed && data.entry.trashed.live_photo_video_id);
        if (trashAuditReport) {
          if (data.entry && Array.isArray(trashAuditReport.entries)) {
            const idx = trashAuditReport.entries.findIndex(e => e.trashed && e.trashed.id === assetId);
            if (idx >= 0) trashAuditReport.entries[idx] = data.entry;
          }
          if (data.summary) {
            trashAuditReport.summary = data.summary;
            latestTrashAuditSummary = data.summary;
            const nextKey = buildTrashAuditSummaryKey(trashAuditReport.generated_at, data.summary);
            trashAuditSummaryKey = nextKey;
            if (!restoredLivePhotoCompanion) {
              trashAuditLoadedSummaryKey = nextKey;
            }
          }
          renderTrashAuditCardSummary(currentJobState === 'idle');
          if (trashAuditModalOpen) {
            renderTrashAuditModal();
          }
        }
        if (restoredLivePhotoCompanion) {
          await loadTrashAuditReport(false);
        }
        fetchStatus();
      } catch (err) {
        appendLog(new Date(), `단건 처리 오류: ${err}`, 'error');
        setTrashAuditAssetButtonsBusy(assetId, false);
      }
    }

    const DUP_MERGE_PAGE_SIZE = 30;
    let dupMergeReport = null;
    let latestDupMergeSummary = null;
    let latestDupMergeGeneratedAt = '';
    let lastLoadedDupMergeGeneratedAt = '';
    let dupMergeSummaryKey = '';
    let dupMergeLoadedSummaryKey = '';
    let dupMergeFailedSummaryKey = '';
    let lastDupMergeCardSummaryHtml = '';
    let dupMergeFilter = 'held_back';
    let dupMergeFilterInitialized = false;
    let dupMergePendingFilter = null;
    let dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
    let dupMergeLoading = false;
    let dupMergeLoadError = '';
    let dupMergeActionError = '';
    let dupMergeModalOpen = false;
    let dupMergeModalPrevFocus = null;
    let dupMergeBackdropMouseDown = false;

    function buildDupMergeSummaryKey(genAt, s) {
      if (!s) return '';
      return `${genAt || ''}|${s.total_groups}|${s.ready_groups}|${s.partial_hold_groups}|${s.held_back_groups}|${s.merged_groups}|${s.dismissed_groups}|${s.burst_candidate_groups || 0}|${s.pending_burst_groups || 0}|${s.stacked_groups || 0}|${s.similar_scene_groups || 0}|${s.pending_similar_scene_groups || 0}|${s.partial_stack_possible_groups || 0}|${s.partial_edit_groups || 0}|${s.distinct_candidate_groups || 0}|${s.pending_distinct_groups || 0}`;
    }

    function renderDupMergeSummaryPills(s, clickable) {
      if (!s) return '';
      const total = Number(s.total_groups || 0).toLocaleString();
      const held = Number((s.held_back_groups || 0) + (s.partial_hold_groups || 0)).toLocaleString();
      const ready = Number(s.ready_groups || 0).toLocaleString();
      const bursts = Number(s.burst_candidate_groups || 0).toLocaleString();
      const scenes = Number(s.similar_scene_groups || 0).toLocaleString();
      const merged = Number(s.merged_groups || 0).toLocaleString();
      const stacked = Number(s.stacked_groups || 0).toLocaleString();
      const dismissed = Number(s.dismissed_groups || 0).toLocaleString();
      const partialEdits = Number(s.partial_edit_groups || 0).toLocaleString();
      const distincts = Number(s.distinct_candidate_groups || 0).toLocaleString();
      const pill = (filterKey, cls, label, title) => clickable
        ? `<button type="button" class="audit-pill audit-pill-btn ${cls}" onclick="openDupMergeModal('${filterKey}')" title="${escapeHtml(title)}">${escapeHtml(label)}</button>`
        : `<span class="audit-pill ${cls}">${escapeHtml(label)}</span>`;
      return `
        ${pill('all', 'num', `분석 그룹 ${total}건`, '전체 중복 병합 리포트 열기')}
        ${pill('held_back', 'warn num', `보류/부분보류 ${held}건`, '분류되지 않은 수동 검토 그룹 목록 열기')}
        ${(s.partial_edit_groups || 0) > 0 ? pill('partial_edit', 'warn num', `부분 편집 의심 ${partialEdits}건`, '직접 비교가 필요한 부분 편집·가림 의심 그룹 목록 열기') : ''}
        ${(s.distinct_candidate_groups || 0) > 0 ? pill('distinct_candidate', 'muted num', `다른 사진 (해제 후보) ${distincts}건`, '다른 사진·캡처로 판별되어 중복 해제 가능한 그룹 목록 열기') : ''}
        ${(s.burst_candidate_groups || 0) > 0 ? pill('burst_candidate', 'ok num', `연사 후보 ${bursts}건`, '연사 후보 그룹 목록 열기') : ''}
        ${(s.similar_scene_groups || 0) > 0 ? pill('similar_scene', 'ok num', `유사 장면 ${scenes}건`, '유사 장면(재촬영) 스택 후보 목록 열기') : ''}
        ${(s.partial_stack_possible_groups || 0) > 0 ? `<span class="audit-pill muted num" title="보류된 3장 이상 그룹 중 일부 연속 프레임만 스택 기준을 충족하는 그룹 수 (진단용, 스택은 그룹 단위)">부분 스택 가능 ${Number(s.partial_stack_possible_groups).toLocaleString()}건</span>` : ''}
        ${pill('ready_to_merge', 'ok num', `통과 ${ready}건`, '검증 통과 그룹 목록 열기')}
        ${(s.merged_groups || 0) > 0 ? `<span class="audit-pill ok num">병합됨 ${merged}건</span>` : ''}
        ${(s.stacked_groups || 0) > 0 ? `<span class="audit-pill ok num">스택됨 ${stacked}건</span>` : ''}
        ${(s.dismissed_groups || 0) > 0 ? `<span class="audit-pill muted num">중복 해제 ${dismissed}건</span>` : ''}
      `;
    }

    function renderDupMergeCardSummary() {
      const s = latestDupMergeSummary;
      const btnOpen = document.getElementById('btnOpenDupMergeModal');
      if (btnOpen) {
        if (s) {
          btnOpen.disabled = false;
          btnOpen.textContent = `비교 리포트 열기 (${Number(s.total_groups || 0).toLocaleString()}건)`;
        } else {
          btnOpen.disabled = true;
          btnOpen.textContent = '비교 리포트 열기';
        }
      }
      const btnStack = document.getElementById('btnStackBurstsExecute');
      if (btnStack) {
        const pendingBursts = s ? Number(s.pending_burst_groups || 0) : 0;
        btnStack.textContent = pendingBursts > 0
          ? `연사 일괄 스택 (${pendingBursts.toLocaleString()}건)`
          : '연사 일괄 스택';
      }
      const btnStackSimilar = document.getElementById('btnStackSimilarExecute');
      if (btnStackSimilar) {
        const pendingScenes = s ? Number(s.pending_similar_scene_groups || 0) : 0;
        btnStackSimilar.textContent = pendingScenes > 0
          ? `유사 장면 일괄 스택 (${pendingScenes.toLocaleString()}건)`
          : '유사 장면 일괄 스택';
      }
      const btnDismissDistinct = document.getElementById('btnDismissDistinctExecute');
      if (btnDismissDistinct) {
        const pendingDistinct = s ? Number(s.pending_distinct_groups || 0) : 0;
        btnDismissDistinct.textContent = pendingDistinct > 0
          ? `다른 사진 일괄 해제 (${pendingDistinct.toLocaleString()}건)`
          : '다른 사진 일괄 해제';
      }
      const bar = document.getElementById('dupMergeSummaryBar');
      if (bar) {
        if (s) {
          bar.style.display = 'flex';
          const nextHtml = renderDupMergeSummaryPills(s, true);
          if (nextHtml !== lastDupMergeCardSummaryHtml) {
            bar.innerHTML = nextHtml;
            lastDupMergeCardSummaryHtml = nextHtml;
          }
        } else {
          bar.style.display = 'none';
          if (lastDupMergeCardSummaryHtml !== '') {
            bar.innerHTML = '';
            lastDupMergeCardSummaryHtml = '';
          }
        }
      }
    }

    function renderDupMergeDbIndicator() {
      const el = document.getElementById('dupMergeDbIndicator');
      if (!el) return;
      const c = latestConfigSummary || {};
      const conn = latestConnections || {};
      if (!c.enable_immich_db_rename) {
        el.style.display = 'none';
        el.innerHTML = '';
        return;
      }
      el.style.display = 'block';
      const dbConn = conn.immich_db;
      if (dbConn && dbConn.ok) {
        const hint = c.immich_db_target_hint ? `[${c.immich_db_target_hint}] ` : '';
        const msg = dbConn.message || 'DB 연결 및 UPDATE 권한 확인됨';
        el.innerHTML = `
          <div class="audit-summary-bar" style="margin-top:0; align-items:center; border-color:rgba(16,185,129,0.35); background:rgba(16,185,129,0.08);">
            <span class="verified-chip" style="border-color:var(--ok); color:var(--ok);"><span class="dot ok"></span>비공식 DB 파일명 흡수: 수정 가능</span>
            <span class="mono" style="font-size:11.5px; color:var(--muted);">${escapeHtml(hint + msg)}</span>
          </div>
        `;
      } else {
        const reason = (dbConn && dbConn.message)
          ? dbConn.message
          : (!c.immich_db_configured ? 'DB URL이 설정되지 않았습니다.' : '연결 및 권한 확인이 필요합니다.');
        el.innerHTML = `
          <div style="display:flex; align-items:center; justify-content:space-between; gap:8px; flex-wrap:wrap; padding:7px 10px; border-radius:6px; border:1px solid var(--warn); background:rgba(245,158,11,0.1); color:var(--warn); font-size:12px;">
            <span><span class="dot err" style="margin-right:6px;"></span><strong>비공식 DB 파일명 흡수: DB 접근 불가</strong> — 연동 설정에서 DB 수정 권한을 확인하거나 옵션을 꺼 주세요. <span class="mono" style="opacity:0.9;">(${escapeHtml(reason)})</span></span>
            <button type="button" class="link-btn" onclick="openSettingsSubtab('advanced')">고급 · 엔진 설정으로 이동</button>
          </div>
        `;
      }
    }

    function renderDupMergeModalDbBanner() {
      const banner = document.getElementById('dupMergeModalDbBanner');
      if (!banner) return;
      const c = latestConfigSummary || {};
      const conn = latestConnections || {};
      if (!c.enable_immich_db_rename) {
        const entries = dupMergeReport && Array.isArray(dupMergeReport.entries) ? dupMergeReport.entries : [];
        const hasPendingTargetNames = entries.some(e => e.target_file_name && !e.renamed_from && e.resolution !== 'merged' && e.resolution !== 'dismissed' && e.resolution !== 'stacked');
        if (hasPendingTargetNames) {
          banner.className = 'audit-modal-banner';
          banner.style.borderColor = '';
          banner.style.background = '';
          banner.style.color = '';
          banner.style.display = 'flex';
          banner.innerHTML = '<span><span class="dot" style="margin-right:6px;"></span><strong>비공식 DB 파일명 흡수: 비활성</strong> — 현재 옵션이 꺼져 있어 단건 병합 시 DB 파일명은 변경되지 않습니다.</span>';
        } else {
          banner.style.display = 'none';
          banner.innerHTML = '';
        }
        return;
      }

      const dbConn = conn.immich_db;
      banner.style.display = 'flex';
      if (dbConn && dbConn.ok) {
        banner.className = 'audit-modal-banner';
        banner.style.borderColor = 'rgba(16, 185, 129, 0.35)';
        banner.style.background = 'rgba(16, 185, 129, 0.08)';
        banner.style.color = 'var(--text)';
        banner.innerHTML = `<span><span class="dot ok" style="margin-right:6px;"></span><strong>비공식 DB 파일명 흡수 활성: 수정 가능</strong> — <span class="mono">${escapeHtml(dbConn.message || '')}</span></span>`;
      } else {
        const reason = (dbConn && dbConn.message)
          ? dbConn.message
          : (!c.immich_db_configured ? 'DB URL이 설정되지 않았습니다.' : '연결 및 권한 확인이 필요합니다.');
        banner.className = 'audit-modal-banner is-error';
        banner.style.borderColor = '';
        banner.style.background = '';
        banner.style.color = '';
        banner.innerHTML = `
          <span><span class="dot err" style="margin-right:6px;"></span><strong>비공식 DB 파일명 흡수 활성: DB 접근 불가</strong> — 단건 병합이 차단됩니다. (${escapeHtml(reason)}) [중복 아님] 해제 및 [스택으로 묶기]는 계속 가능합니다.</span>
          <button type="button" class="btn" onclick="closeDupMergeModal(); openSettingsSubtab('advanced');">고급 · 엔진 설정으로 이동</button>
        `;
      }
    }

    function syncDupMergeFromStatus(repairInfo, isIdle) {
      const s = repairInfo.duplicate_merge_summary || null;
      const genAt = repairInfo.duplicate_merge_generated_at || '';
      latestDupMergeSummary = s;
      latestDupMergeGeneratedAt = genAt;
      renderDupMergeCardSummary();

      if (!s) {
        dupMergeReport = null;
        dupMergeSummaryKey = '';
        dupMergeLoadedSummaryKey = '';
        dupMergeFailedSummaryKey = '';
        dupMergeLoadError = '';
        if (dupMergeModalOpen) renderDupMergeModal();
        return;
      }

      const nextKey = buildDupMergeSummaryKey(genAt, s);
      dupMergeSummaryKey = nextKey;

      if (!dupMergeModalOpen) {
        if (dupMergeReport && nextKey !== dupMergeLoadedSummaryKey) {
          dupMergeReport = null;
          dupMergeLoadedSummaryKey = '';
          dupMergeFailedSummaryKey = '';
          dupMergeLoadError = '';
        }
        return;
      }

      if (nextKey !== dupMergeLoadedSummaryKey && nextKey !== dupMergeFailedSummaryKey && !dupMergeLoading) {
        loadDupMergeReport(false);
      } else if (dupMergeReport) {
        renderDupMergeModalDbBanner();
        const dbRenameBlocked = isImmichDbRenameBlocked();
        document.querySelectorAll('.dup-single-action-btn').forEach(btn => {
          const isMergeBtn = btn.dataset.action === 'merge';
          const isStackBlocked = btn.dataset.action === 'stack' && btn.dataset.stackBlocked === '1';
          btn.disabled = !isIdle || btn.dataset.busy === '1' || (isMergeBtn && dbRenameBlocked) || isStackBlocked;
        });
      }
    }

    function openDupMergeModal(initialFilter) {
      if (!latestDupMergeSummary && !dupMergeReport) return;
      const validFilters = ['held_back', 'partial_edit', 'burst_candidate', 'similar_scene', 'ready_to_merge', 'all'];
      const needsFetch = !dupMergeReport || dupMergeLoadedSummaryKey !== dupMergeSummaryKey || Boolean(dupMergeLoadError);
      if (initialFilter && validFilters.includes(initialFilter)) {
        dupMergeFilter = initialFilter;
        dupMergeFilterInitialized = true;
        dupMergePendingFilter = needsFetch ? initialFilter : null;
        dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
      } else if (!needsFetch) {
        dupMergePendingFilter = null;
      }
      dupMergeFailedSummaryKey = '';
      dupMergeActionError = '';
      dupMergeModalPrevFocus = document.activeElement;
      dupMergeModalOpen = true;
      const modal = document.getElementById('dupMergeModal');
      if (modal) modal.style.display = 'flex';
      document.body.style.overflow = 'hidden';
      const body = document.getElementById('dupMergeModalBody');
      if (body) body.scrollTop = 0;
      if (needsFetch && !dupMergeLoading) {
        loadDupMergeReport(false);
      } else {
        renderDupMergeModal();
      }
    }

    function closeDupMergeModal() {
      dupMergeModalOpen = false;
      dupMergeBackdropMouseDown = false;
      const modal = document.getElementById('dupMergeModal');
      if (modal) modal.style.display = 'none';
      document.body.style.overflow = '';
      if (dupMergeModalPrevFocus && typeof dupMergeModalPrevFocus.focus === 'function') {
        try { dupMergeModalPrevFocus.focus(); } catch (_) { }
      }
      dupMergeModalPrevFocus = null;
    }

    function handleDupMergeBackdropMouseDown(event) {
      dupMergeBackdropMouseDown = Boolean(event && event.target === event.currentTarget);
    }

    function handleDupMergeBackdropClick(event) {
      if (dupMergeBackdropMouseDown && event && event.target === event.currentTarget) {
        closeDupMergeModal();
      }
      dupMergeBackdropMouseDown = false;
    }

    function reloadDupMergeReport() {
      dupMergeFailedSummaryKey = '';
      dupMergeActionError = '';
      loadDupMergeReport(true);
    }

    async function loadDupMergeReport(forceResetPage) {
      if (dupMergeLoading) return;
      dupMergeLoading = true;
      dupMergeLoadError = '';
      if (dupMergeModalOpen) renderDupMergeModal();
      try {
        const res = await fetch('/api/duplicate-merge/report');
        if (!res.ok) {
          dupMergeLoadError = `HTTP ${res.status} ${res.statusText || ''}`.trim();
          dupMergeFailedSummaryKey = dupMergeSummaryKey || '__err__';
          return;
        }
        const data = await res.json();
        const prevGen = lastLoadedDupMergeGeneratedAt;
        dupMergeReport = data.report || null;
        dupMergeFailedSummaryKey = '';
        if (dupMergeReport) {
          const s = dupMergeReport.summary || {};
          latestDupMergeSummary = s;
          latestDupMergeGeneratedAt = dupMergeReport.generated_at || '';
          const key = buildDupMergeSummaryKey(dupMergeReport.generated_at, s);
          dupMergeSummaryKey = key;
          dupMergeLoadedSummaryKey = key;
          if (dupMergePendingFilter) {
            dupMergeFilter = dupMergePendingFilter;
            dupMergePendingFilter = null;
            dupMergeFilterInitialized = true;
            dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
          } else if (!dupMergeFilterInitialized || prevGen !== dupMergeReport.generated_at) {
            dupMergeFilterInitialized = true;
            const heldTotal = (s.held_back_groups || 0) + (s.partial_hold_groups || 0);
            dupMergeFilter = heldTotal > 0
              ? 'held_back'
              : ((s.partial_edit_groups || 0) > 0
                ? 'partial_edit'
                : ((s.distinct_candidate_groups || 0) > 0
                  ? 'distinct_candidate'
                  : ((s.burst_candidate_groups || 0) > 0
                    ? 'burst_candidate'
                    : ((s.similar_scene_groups || 0) > 0 ? 'similar_scene' : 'all'))));
            dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
          } else if (forceResetPage) {
            dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
          }
          lastLoadedDupMergeGeneratedAt = dupMergeReport.generated_at || '';
        }
      } catch (err) {
        dupMergeLoadError = String(err || '네트워크 오류');
        dupMergeFailedSummaryKey = dupMergeSummaryKey || '__err__';
      } finally {
        dupMergeLoading = false;
        renderDupMergeCardSummary();
        if (dupMergeModalOpen) renderDupMergeModal();
      }
    }

    function selectDupMergeFilter(filter) {
      dupMergeFilter = filter;
      dupMergePendingFilter = null;
      dupMergeVisibleLimit = DUP_MERGE_PAGE_SIZE;
      const body = document.getElementById('dupMergeModalBody');
      if (body) body.scrollTop = 0;
      renderDupMergeModal();
    }

    function loadMoreDupMergeEntries() {
      dupMergeVisibleLimit += DUP_MERGE_PAGE_SIZE;
      renderDupMergeModal();
    }

    function renderDupMergeAssetBox(title, asset, immichUrl) {
      if (!asset) return '';
      const dims = (asset.width && asset.height) ? `${asset.width}×${asset.height}` : '해상도 미상';
      const sz = formatFileSizeBytes(asset.file_size);
      const dt = asset.capture_time ? String(asset.capture_time).slice(0, 19).replace('T', ' ') : '-';
      const dur = (asset.duration_secs !== null && asset.duration_secs !== undefined)
        ? ` · ${Number(asset.duration_secs).toFixed(1)}초`
        : '';
      const link = buildImmichPhotoLink(immichUrl, asset.id);
      const thumbUrl = `/api/immich/thumbnail/${encodeURIComponent(asset.id)}`;
      return `
        <div class="audit-side">
          <img class="audit-thumb" loading="lazy" src="${escapeHtml(thumbUrl)}" alt="${escapeHtml(asset.original_file_name)}" onerror="this.style.opacity='0.25'" />
          <div class="audit-meta">
            <div class="audit-side-tag">${escapeHtml(title)} (${escapeHtml(asset.media_kind || 'IMAGE')})</div>
            <div class="audit-filename mono">${escapeHtml(asset.original_file_name || asset.id)}</div>
            <div class="num">${escapeHtml(dims)} · ${escapeHtml(sz)}${escapeHtml(dur)}</div>
            <div class="num">${escapeHtml(dt)}</div>
            ${link ? `<div style="margin-top:3px;"><a href="${escapeHtml(link)}" target="_blank" rel="noopener noreferrer" class="link-btn">Immich에서 보기</a></div>` : ''}
          </div>
        </div>
      `;
    }

    function renderDupMergeModal() {
      const tsEl = document.getElementById('dupMergeModalTimestamp');
      const summaryBar = document.getElementById('dupMergeModalSummaryBar');
      const errBanner = document.getElementById('dupMergeModalErrorBanner');
      const tabsEl = document.getElementById('dupMergeFilterTabs');
      const listEl = document.getElementById('dupMergeList');
      const pagerEl = document.getElementById('dupMergePager');
      if (!summaryBar || !tabsEl || !listEl || !pagerEl) return;

      const genAt = latestDupMergeGeneratedAt || (dupMergeReport && dupMergeReport.generated_at);
      if (tsEl) {
        const modePrefix = dupMergeReport
          ? (dupMergeReport.dry_run ? '[Dry-Run] ' : '[실행 결과] ')
          : '';
        tsEl.textContent = genAt ? `${modePrefix}${formatAuditTimestamp(genAt)}` : '';
      }

      const s = latestDupMergeSummary || (dupMergeReport && dupMergeReport.summary);
      if (s) {
        summaryBar.style.display = 'flex';
        summaryBar.innerHTML = renderDupMergeSummaryPills(s, false);
      } else {
        summaryBar.style.display = 'none';
        summaryBar.innerHTML = '';
      }

      const btnModalStack = document.getElementById('btnModalStackBursts');
      const targetsReady = Boolean(latestReadiness && latestReadiness.targets_ready);
      if (btnModalStack) {
        const pendingBursts = s ? Number(s.pending_burst_groups || 0) : 0;
        if (pendingBursts > 0) {
          btnModalStack.style.display = 'inline-flex';
          btnModalStack.textContent = `연사 후보 일괄 스택 (${pendingBursts.toLocaleString()}건)`;
          btnModalStack.disabled = currentJobState !== 'idle' || !targetsReady;
        } else {
          btnModalStack.style.display = 'none';
        }
      }
      const btnModalStackSimilar = document.getElementById('btnModalStackSimilar');
      if (btnModalStackSimilar) {
        const pendingScenes = s ? Number(s.pending_similar_scene_groups || 0) : 0;
        if (pendingScenes > 0) {
          btnModalStackSimilar.style.display = 'inline-flex';
          btnModalStackSimilar.textContent = `유사 장면 일괄 스택 (${pendingScenes.toLocaleString()}건)`;
          btnModalStackSimilar.disabled = currentJobState !== 'idle' || !targetsReady;
        } else {
          btnModalStackSimilar.style.display = 'none';
        }
      }
      const btnModalDismissDistinct = document.getElementById('btnModalDismissDistinct');
      if (btnModalDismissDistinct) {
        const pendingDistinct = s ? Number(s.pending_distinct_groups || 0) : 0;
        if (pendingDistinct > 0) {
          btnModalDismissDistinct.style.display = 'inline-flex';
          btnModalDismissDistinct.textContent = `다른 사진 일괄 해제 (${pendingDistinct.toLocaleString()}건)`;
          btnModalDismissDistinct.disabled = currentJobState !== 'idle' || !targetsReady;
        } else {
          btnModalDismissDistinct.style.display = 'none';
        }
      }

      renderDupMergeModalDbBanner();

      if (errBanner) {
        const bannerMsg = dupMergeActionError || (dupMergeLoadError && dupMergeReport ? `리포트 조회 오류: ${dupMergeLoadError}` : '');
        if (bannerMsg) {
          errBanner.style.display = 'flex';
          errBanner.innerHTML = `<span>${escapeHtml(bannerMsg)}</span><button class="btn" onclick="reloadDupMergeReport()">새로고침</button>`;
        } else {
          errBanner.style.display = 'none';
          errBanner.innerHTML = '';
        }
      }

      if (dupMergeLoading && !dupMergeReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = '<div class="empty-state">중복 병합 비교 리포트를 불러오는 중...</div>';
        pagerEl.style.display = 'none';
        return;
      }

      if (dupMergeLoadError && !dupMergeReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = `
          <div class="empty-state">
            <div>리포트를 불러오지 못했습니다: ${escapeHtml(dupMergeLoadError)}</div>
            <div style="margin-top:10px;"><button class="btn" onclick="reloadDupMergeReport()">다시 시도</button></div>
          </div>
        `;
        pagerEl.style.display = 'none';
        return;
      }

      if (!dupMergeReport) {
        tabsEl.innerHTML = '';
        listEl.innerHTML = '<div class="empty-state">표시할 중복 병합 리포트가 없습니다. 먼저 1단계 Dry-run 또는 2단계 병합을 실행하세요.</div>';
        pagerEl.style.display = 'none';
        return;
      }

      const entries = Array.isArray(dupMergeReport.entries) ? dupMergeReport.entries : [];
      const immichUrl = dupMergeReport.immich_url || '';
      const isClassifiedSpecial = (e) => Boolean(
        e.burst_candidate || e.similar_scene_candidate || e.distinct_candidate || e.partial_edit_candidate
      );
      const isHeldEntry = (e) => (e.verdict === 'held_back' || e.verdict === 'partial_hold') && !isClassifiedSpecial(e);
      const heldCount = entries.filter(isHeldEntry).length;
      const partialEditCount = entries.filter(e => Boolean(e.partial_edit_candidate)).length;
      if (dupMergeFilter === 'partial_edit' && partialEditCount === 0) {
        dupMergeFilter = 'held_back';
      }
      const distinctCount = entries.filter(e => Boolean(e.distinct_candidate)).length;
      if (dupMergeFilter === 'distinct_candidate' && distinctCount === 0) {
        dupMergeFilter = 'held_back';
      }
      const burstCount = entries.filter(e => Boolean(e.burst_candidate)).length;
      const sceneCount = entries.filter(e => Boolean(e.similar_scene_candidate)).length;
      const readyCount = entries.filter(e => e.verdict === 'ready_to_merge').length;

      const tabs = [
        { key: 'held_back', label: `보류 · 검토 필요 (${heldCount.toLocaleString()})` },
        ...(partialEditCount > 0 ? [{ key: 'partial_edit', label: `부분 편집 의심 (${partialEditCount.toLocaleString()})` }] : []),
        ...(distinctCount > 0 ? [{ key: 'distinct_candidate', label: `다른 사진 · 해제 후보 (${distinctCount.toLocaleString()})` }] : []),
        { key: 'burst_candidate', label: `연사 후보 (${burstCount.toLocaleString()})` },
        { key: 'similar_scene', label: `유사 장면 후보 (${sceneCount.toLocaleString()})` },
        { key: 'ready_to_merge', label: `검증 통과 (${readyCount.toLocaleString()})` },
        { key: 'all', label: `전체 (${entries.length.toLocaleString()})` }
      ];
      tabsEl.innerHTML = tabs.map(t => `
        <button class="audit-filter-btn ${dupMergeFilter === t.key ? 'active' : ''}" onclick="selectDupMergeFilter('${t.key}')">${escapeHtml(t.label)}</button>
      `).join('');

      const filtered = dupMergeFilter === 'all'
        ? entries
        : (dupMergeFilter === 'held_back'
          ? entries.filter(isHeldEntry)
          : (dupMergeFilter === 'partial_edit'
            ? entries.filter(e => Boolean(e.partial_edit_candidate))
            : (dupMergeFilter === 'distinct_candidate'
              ? entries.filter(e => Boolean(e.distinct_candidate))
              : (dupMergeFilter === 'burst_candidate'
                ? entries.filter(e => Boolean(e.burst_candidate))
                : (dupMergeFilter === 'similar_scene'
                  ? entries.filter(e => Boolean(e.similar_scene_candidate))
                  : entries.filter(e => e.verdict === 'ready_to_merge'))))));

      if (filtered.length === 0) {
        listEl.innerHTML = '<div class="empty-state">선택한 분류에 해당하는 중복 그룹이 없습니다.</div>';
        pagerEl.style.display = 'none';
        return;
      }

      const slice = filtered.slice(0, dupMergeVisibleLimit);
      const isBusy = currentJobState !== 'idle';
      const dbRenameBlocked = isImmichDbRenameBlocked();

      const formatLoserMetrics = (l) => {
        const parts = [];
        if (l.similarity_score !== null && l.similarity_score !== undefined) {
          parts.push(`유사도 ${(Number(l.similarity_score) * 100).toFixed(1)}%`);
        }
        if (l.dhash_distance !== null && l.dhash_distance !== undefined) {
          parts.push(`dHash ${l.dhash_distance}/64`);
        }
        if (l.chroma_mae !== null && l.chroma_mae !== undefined) {
          parts.push(`색상차 ${Number(l.chroma_mae).toFixed(3)}`);
        }
        if (l.max_patch_chroma_mae !== null && l.max_patch_chroma_mae !== undefined) {
          parts.push(`국소색 ${Number(l.max_patch_chroma_mae).toFixed(2)}`);
        }
        if (l.max_patch_mae !== null && l.max_patch_mae !== undefined) {
          parts.push(`국소차 ${(Number(l.max_patch_mae) * 100).toFixed(1)}%`);
        }
        if (l.p98_luma_diff !== null && l.p98_luma_diff !== undefined) {
          parts.push(`상위2%차 ${(Number(l.p98_luma_diff) * 100).toFixed(1)}%`);
        }
        if (l.aspect_ratio_diff !== null && l.aspect_ratio_diff !== undefined) {
          parts.push(`비율차 ${(Number(l.aspect_ratio_diff) * 100).toFixed(1)}%`);
        }
        return parts.join(' · ') || '시각 지표 없음';
      };

      listEl.innerHTML = slice.map(entry => {
        const allLosers = Array.isArray(entry.losers) ? entry.losers : [];
        // Show held-back (unverified, not trashed) losers first so reviewers never miss a blocked asset
        const sortedLosers = [...allLosers].sort((a, b) => {
          const rank = (x) => (x.trashed ? 2 : (x.verified ? 1 : 0));
          return rank(a) - rank(b);
        });
        const remainingCount = allLosers.filter(l => !l.trashed).length;
        const stackKindLabel = entry.burst_candidate ? '연사 후보' : (entry.similar_scene_candidate ? '유사 장면 후보' : '');
        const isDistinct = Boolean(entry.distinct_candidate);
        const awaitsMergeBeforeStack = entry.verdict === 'partial_hold' && entry.resolution === 'pending';
        const verdictLabel = stackKindLabel
          ? (entry.verdict === 'partial_hold'
            ? (awaitsMergeBeforeStack ? `병합 후 ${stackKindLabel}(예상)` : `일부 병합 · ${stackKindLabel}`)
            : stackKindLabel)
          : (entry.partial_edit_candidate
            ? (entry.verdict === 'partial_hold'
              ? (awaitsMergeBeforeStack ? '병합 후 부분 편집 의심' : '일부 병합 · 부분 편집 의심')
              : '부분 편집 의심')
            : (isDistinct
              ? (entry.verdict === 'partial_hold'
                ? (awaitsMergeBeforeStack ? '병합 후 다른 사진(해제 예상)' : '일부 병합 · 다른 사진(해제 후보)')
                : '다른 사진 · 해제 후보')
              : (entry.verdict === 'ready_to_merge'
                ? '검증 통과'
                : (entry.verdict === 'partial_hold' ? '일부 보류' : '보호 가드 보류'))));
        const verdictClass = (entry.verdict === 'ready_to_merge' || stackKindLabel)
          ? 'ok'
          : (isDistinct && !entry.partial_edit_candidate ? 'muted' : 'warn');

        const dupIdAttr = escapeHtml(entry.duplicate_id || '');
        const verdictAttr = escapeHtml(entry.verdict || '');
        const pendingLosers = allLosers.filter(l => !l.trashed);
        const hasExistingStack = Boolean(entry.winner && entry.winner.stack_id)
          || pendingLosers.some(l => l.asset && l.asset.stack_id);
        let actionHtml = '';
        if (entry.resolution === 'merged') {
          actionHtml = '<span class="audit-pill ok">병합 완료 (중복본 휴지통 이동됨)</span>';
        } else if (entry.resolution === 'stacked') {
          const stackTip = entry.stacked_id ? `stackId: ${entry.stacked_id}` : '';
          if (entry.stack_dismiss_failed) {
            const disDismiss = isBusy ? 'disabled' : '';
            actionHtml = `
              <span class="audit-pill warn" style="margin-right:auto;" title="${escapeHtml(stackTip)}">스택 생성됨 · 중복 해제 재시도 필요</span>
              <button class="btn dup-single-action-btn" data-action="dismiss" data-dup-id="${dupIdAttr}" data-verdict="${verdictAttr}" onclick="executeDupMergeSingleAction(this.dataset.dupId, 'dismiss', this.dataset.verdict)" ${disDismiss}>중복 해제 재시도</button>
            `;
          } else {
            actionHtml = `<span class="audit-pill ok" title="${escapeHtml(stackTip)}">스택 묶음 완료 (중복 해제됨)</span>`;
          }
        } else if (entry.resolution === 'dismissed') {
          actionHtml = '<span class="audit-pill muted">Immich 중복 해제됨</span>';
        } else {
          const disDismiss = isBusy ? 'disabled' : '';
          const disMerge = (isBusy || dbRenameBlocked) ? 'disabled' : '';
          const disStack = (isBusy || hasExistingStack) ? 'disabled' : '';
          const stackPreferred = Boolean(stackKindLabel) && !awaitsMergeBeforeStack;
          const dismissPreferred = isDistinct && !entry.partial_edit_candidate && !awaitsMergeBeforeStack;
          const dismissBtnCls = dismissPreferred ? 'btn btn-primary dup-single-action-btn' : 'btn dup-single-action-btn';
          const stackBtnCls = stackPreferred ? 'btn btn-primary dup-single-action-btn' : 'btn dup-single-action-btn';
          const mergeBtnCls = (stackPreferred || dismissPreferred) ? 'btn dup-single-action-btn' : 'btn btn-primary dup-single-action-btn';
          const stackTitle = hasExistingStack
            ? '이미 다른 Immich 스택에 소속된 자산이 있어 스택 묶기가 차단되었습니다.'
            : 'Winner를 대표로 시간순 스택으로 묶고 Immich 중복 목록에서 해제합니다.';
          const partialBadge = entry.resolution === 'partially_merged'
            ? '<span class="audit-pill warn" style="margin-right:auto;">통과 항목만 병합됨 · 잔여 보류 항목 처리 필요</span>'
            : '';
          const mergeLabel = entry.resolution === 'partially_merged'
            ? `잔여 ${remainingCount}건 수동 강제 병합`
            : (entry.verdict === 'ready_to_merge'
              ? `이 그룹 병합 실행 (${remainingCount}건)`
              : `수동 강제 병합 (${remainingCount}건)`);
          actionHtml = `
            ${partialBadge}
            <button class="${dismissBtnCls}" data-action="dismiss" data-dup-id="${dupIdAttr}" data-verdict="${verdictAttr}" onclick="executeDupMergeSingleAction(this.dataset.dupId, 'dismiss', this.dataset.verdict)" ${disDismiss}>중복 아님 (Immich 해제)</button>
            <button class="${stackBtnCls}" data-action="stack" data-dup-id="${dupIdAttr}" data-verdict="${verdictAttr}" data-stack-blocked="${hasExistingStack ? '1' : '0'}" title="${escapeHtml(stackTitle)}" onclick="executeDupMergeSingleAction(this.dataset.dupId, 'stack', this.dataset.verdict)" ${disStack}>스택으로 묶기 (${1 + remainingCount}장)</button>
            <button class="${mergeBtnCls}" data-action="merge" data-dup-id="${dupIdAttr}" data-verdict="${verdictAttr}" onclick="executeDupMergeSingleAction(this.dataset.dupId, 'merge', this.dataset.verdict)" ${disMerge}>${escapeHtml(mergeLabel)}</button>
          `;
        }

        let winnerRenameHtml = '';
        if (entry.renamed_from) {
          const newName = entry.target_file_name || (entry.winner && entry.winner.original_file_name) || '';
          winnerRenameHtml = `<div class="audit-reason mono" style="margin-top:6px; border-color:rgba(16,185,129,0.35); color:var(--ok);">파일명 변경됨(비공식 DB): ${escapeHtml(entry.renamed_from)} → ${escapeHtml(newName)}</div>`;
        } else if (entry.resolution !== 'merged' && entry.resolution !== 'dismissed' && entry.resolution !== 'stacked' && entry.target_file_name) {
          const curName = (entry.winner && entry.winner.original_file_name) || '';
          if (isImmichDbRenameEnabled()) {
            winnerRenameHtml = `<div class="audit-reason mono" style="margin-top:6px; border-color:rgba(245,158,11,0.35); color:var(--warn);">파일명 변경 예정(비공식 DB): ${escapeHtml(curName)} → ${escapeHtml(entry.target_file_name)}</div>`;
          } else {
            winnerRenameHtml = `<div class="audit-reason mono" style="margin-top:6px; color:var(--muted);">파일명 변경 예정(현재 옵션 비활성): ${escapeHtml(curName)} → ${escapeHtml(entry.target_file_name)}</div>`;
          }
        }

        const losersStackHtml = sortedLosers.map((loser, idx) => {
          const statusTag = loser.trashed
            ? '휴지통 이동됨'
            : (loser.verified ? '검증 통과' : '보류됨');
          const statusCls = loser.trashed ? 'muted' : (loser.verified ? 'ok' : 'warn');
          return `
            <div style="${idx > 0 ? 'margin-top:8px; padding-top:8px; border-top:1px dashed var(--border);' : ''}">
              ${renderDupMergeAssetBox(`중복본 #${idx + 1} (${statusTag})`, loser.asset, immichUrl)}
              <div class="audit-metrics num" style="margin-top:4px;">
                <span class="audit-pill ${statusCls}" style="margin-right:6px;">${escapeHtml(statusTag)}</span>
                ${escapeHtml(formatLoserMetrics(loser))}
              </div>
              <div class="audit-reason" style="margin-top:2px;">${escapeHtml(loser.reason || '')}</div>
            </div>
          `;
        }).join('');

        return `
          <div class="audit-card">
            <div class="audit-grid">
              <div>
                ${renderDupMergeAssetBox('유지 원본 (Winner)', entry.winner, immichUrl)}
                ${winnerRenameHtml}
              </div>
              <div class="audit-center">
                <div>
                  <span class="audit-pill ${verdictClass}">${escapeHtml(verdictLabel)}</span>
                </div>
                <div class="audit-metrics num">중복본 총 ${allLosers.length}건 (잔여 ${remainingCount}건)</div>
                <div class="audit-metrics">${escapeHtml(entry.absorbed_summary || '')}</div>
                <div class="audit-reason">${escapeHtml(entry.reason || '')}</div>
                ${entry.partial_edit_candidate && entry.partial_edit_reason ? `<div class="audit-reason" style="border-color:rgba(245,158,11,0.45); color:var(--warn);">수동 검토 권장(자동 병합·스택 제외): ${escapeHtml(entry.partial_edit_reason)}</div>` : ''}
                ${isDistinct && entry.distinct_reason && entry.distinct_reason !== entry.reason ? `<div class="audit-reason" style="color:var(--muted);">해제 후보 사유: ${escapeHtml(entry.distinct_reason)}</div>` : ''}
                ${entry.burst_candidate && entry.burst_reason ? `<div class="audit-reason" style="border-color:rgba(16,185,129,0.35); color:var(--ok);">${escapeHtml(entry.burst_reason)}</div>` : ''}
                ${entry.similar_scene_candidate && entry.burst_reason ? `<div class="audit-reason" style="border-color:rgba(16,185,129,0.35); color:var(--ok);">${escapeHtml(entry.burst_reason)}</div>` : ''}
                ${awaitsMergeBeforeStack && stackKindLabel ? '<div class="audit-reason" style="color:var(--muted);">검증 통과한 완전 중복본을 먼저 병합하면, 남는 프레임을 스택으로 묶을 수 있습니다.</div>' : ''}
                ${awaitsMergeBeforeStack && isDistinct ? '<div class="audit-reason" style="color:var(--muted);">검증 통과한 완전 중복본을 먼저 병합하면, 남는 프레임을 일괄 중복 해제할 수 있습니다.</div>' : ''}
                ${!isClassifiedSpecial(entry) && entry.stack_reject_reason && entry.resolution === 'pending' ? `<div class="audit-reason" style="color:var(--muted);">스택 후보 제외 사유: ${escapeHtml(entry.stack_reject_reason)}</div>` : ''}
                ${!isClassifiedSpecial(entry) && entry.partial_stack_hint && entry.resolution === 'pending' ? `<div class="audit-reason" style="color:var(--muted);" title="진단용 정보입니다. 스택은 그룹 전체 단위로만 실행됩니다.">${escapeHtml(entry.partial_stack_hint)}</div>` : ''}
              </div>
              <div>
                ${losersStackHtml}
              </div>
            </div>
            <div class="audit-actions">
              ${actionHtml}
            </div>
          </div>
        `;
      }).join('');

      if (filtered.length > slice.length) {
        pagerEl.style.display = 'block';
        const btnMore = document.getElementById('btnDupMergeMore');
        if (btnMore) btnMore.textContent = `더 보기 (${slice.length.toLocaleString()} / ${filtered.length.toLocaleString()}건)`;
      } else {
        pagerEl.style.display = 'none';
      }
    }

    async function executeDupMergeSingleAction(duplicateId, action, verdict) {
      if (!duplicateId) return;
      const entry = dupMergeReport && Array.isArray(dupMergeReport.entries)
        ? dupMergeReport.entries.find(e => e.duplicate_id === duplicateId)
        : null;
      const pendingLosers = entry && Array.isArray(entry.losers)
        ? entry.losers.filter(l => !l.trashed)
        : [];
      if (action === 'merge' && verdict !== 'ready_to_merge') {
        const names = pendingLosers.map(l => l.asset && l.asset.original_file_name).filter(Boolean).join(', ');
        const ok = window.confirm(`보호 가드에서 보류된 그룹입니다.\n유지(Winner): ${(entry && entry.winner && entry.winner.original_file_name) || '-'}\n휴지통 이동 대상(${pendingLosers.length}건): ${names || '-'}\n\n우측의 모든 중복본을 직접 확인하셨고 메타데이터 병합 후 휴지통으로 이동하시겠습니까?`);
        if (!ok) return;
      } else if (action === 'stack' && !(entry && (entry.burst_candidate || entry.similar_scene_candidate) && !(entry.verdict === 'partial_hold' && entry.resolution === 'pending'))) {
        const names = pendingLosers.map(l => l.asset && l.asset.original_file_name).filter(Boolean).join(', ');
        const extraWarn = verdict === 'ready_to_merge'
          ? '이 그룹은 완전 중복(검증 통과)으로 판정된 항목입니다.\n'
          : (verdict === 'partial_hold' && entry && entry.resolution === 'pending'
            ? '이 그룹에는 아직 병합되지 않은 완전 중복본이 포함되어 있을 수 있습니다.\n'
            : '이 그룹은 자동 연사 후보 기준(촬영시각·연번 연속성 및 인접 프레임 유사성)을 충족하지 않았습니다.\n');
        const ok = window.confirm(`${extraWarn}\n대표(Winner): ${(entry && entry.winner && entry.winner.original_file_name) || '-'}\n스택 구성(${pendingLosers.length + 1}장): ${names || '-'}\n\n그래도 이 자산들을 Immich 스택으로 묶고 중복 목록에서 해제하시겠습니까?`);
        if (!ok) return;
      } else if (action === 'dismiss' && (verdict === 'ready_to_merge' || (verdict === 'partial_hold' && entry && entry.resolution === 'pending'))) {
        const extraWarn = verdict === 'ready_to_merge'
          ? '이 그룹은 완전 중복(검증 통과)으로 판정된 항목입니다.\n'
          : '이 그룹에는 아직 병합되지 않은 완전 중복본이 포함되어 있습니다.\n';
        const ok = window.confirm(`${extraWarn}\n대표(Winner): ${(entry && entry.winner && entry.winner.original_file_name) || '-'}\n남은 항목: ${pendingLosers.length}건\n\n그래도 그룹 전체를 Immich 중복 목록에서 해제하시겠습니까?`);
        if (!ok) return;
      }
      dupMergeActionError = '';
      document.querySelectorAll('.dup-single-action-btn').forEach(btn => {
        if (btn.dataset.dupId === duplicateId) {
          btn.dataset.busy = '1';
          btn.disabled = true;
        }
      });
      try {
        const payload = { duplicate_id: duplicateId, action };
        if ((action === 'merge' || action === 'stack') && entry && entry.winner && entry.winner.id) {
          payload.expected_winner_id = entry.winner.id;
          payload.expected_loser_ids = pendingLosers.map(l => l.asset && l.asset.id).filter(Boolean);
        }
        const res = await fetch('/api/duplicate-merge/action', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          const msg = `중복 단건 처리 실패: ${data.error || res.statusText}`;
          dupMergeActionError = msg;
          appendLog(new Date(), msg, 'error');
          await fetchStatus(true);
          renderDupMergeModal();
          return;
        }
        if (dupMergeReport) {
          if (data.entry && Array.isArray(dupMergeReport.entries)) {
            const idx = dupMergeReport.entries.findIndex(e => e.duplicate_id === duplicateId);
            if (idx >= 0) dupMergeReport.entries[idx] = data.entry;
          }
          if (data.summary) {
            dupMergeReport.summary = data.summary;
            latestDupMergeSummary = data.summary;
            const nextKey = buildDupMergeSummaryKey(dupMergeReport.generated_at, data.summary);
            dupMergeSummaryKey = nextKey;
            dupMergeLoadedSummaryKey = nextKey;
          }
          renderDupMergeCardSummary();
          if (dupMergeModalOpen) renderDupMergeModal();
        }
        await fetchStatus(true);
      } catch (err) {
        const msg = `중복 단건 처리 오류: ${err}`;
        dupMergeActionError = msg;
        appendLog(new Date(), msg, 'error');
        await fetchStatus(true);
        renderDupMergeModal();
      }
    }

    function confirmBulkBurstStack() {
      const summary = latestDupMergeSummary || (dupMergeReport && dupMergeReport.summary);
      const pendingBursts = summary ? Number(summary.pending_burst_groups || 0) : 0;
      const sampleLimit = getSelectedSampleLimit();
      const scanScopeLabel = sampleLimit ? `최대 ${sampleLimit.toLocaleString()}그룹 샘플 분석` : '전체 중복 그룹 분석';
      const msg = pendingBursts > 0
        ? `비교 리포트에서 판별된 '연사 후보' ${pendingBursts.toLocaleString()}개 그룹을 Immich 스택(Winner 대표, 시간순 정렬)으로 묶고 기존 중복 목록에서 해제합니다.\n(사진은 삭제되지 않으며, 완전 중복·일반 보류 그룹은 건드리지 않습니다.)\n계속하시겠습니까?`
        : `현재 리포트에 대기 중인 '연사 후보'가 없어 ${scanScopeLabel}(Dry-Run) 후 판별된 연사 후보만 Immich 스택으로 묶고 중복 목록에서 해제합니다.\n(사진은 삭제되지 않습니다.)\n계속하시겠습니까?`;
      if (!window.confirm(msg)) return;
      startRepairJob('immich_burst_stack', false, pendingBursts > 0 ? null : undefined);
    }

    function confirmBulkSimilarSceneStack() {
      const summary = latestDupMergeSummary || (dupMergeReport && dupMergeReport.summary);
      const pendingScenes = summary ? Number(summary.pending_similar_scene_groups || 0) : 0;
      const sampleLimit = getSelectedSampleLimit();
      const scanScopeLabel = sampleLimit ? `최대 ${sampleLimit.toLocaleString()}그룹 샘플 분석` : '전체 중복 그룹 분석';
      const msg = pendingScenes > 0
        ? `비교 리포트에서 판별된 '유사 장면 후보' ${pendingScenes.toLocaleString()}개 그룹을 Immich 스택(Winner 대표, 시간순 정렬)으로 묶고 기존 중복 목록에서 해제합니다.\n(사진은 삭제되지 않으며, 완전 중복·부분 편집 의심·다른 사진·보류 그룹은 건드리지 않습니다.)\n계속하시겠습니까?`
        : `현재 리포트에 대기 중인 '유사 장면 후보'가 없어 ${scanScopeLabel}(Dry-Run) 후 판별된 유사 장면 후보만 Immich 스택으로 묶고 중복 목록에서 해제합니다.\n(사진은 삭제되지 않습니다.)\n계속하시겠습니까?`;
      if (!window.confirm(msg)) return;
      startRepairJob('immich_similar_scene_stack', false, pendingScenes > 0 ? null : undefined);
    }

    function confirmBulkDistinctDismiss() {
      const summary = latestDupMergeSummary || (dupMergeReport && dupMergeReport.summary);
      const pendingDistinct = summary ? Number(summary.pending_distinct_groups || 0) : 0;
      const sampleLimit = getSelectedSampleLimit();
      const scanScopeLabel = sampleLimit ? `최대 ${sampleLimit.toLocaleString()}그룹 샘플 분석` : '전체 중복 그룹 분석';
      const msg = pendingDistinct > 0
        ? `비교 리포트에서 '다른 사진 · 해제 후보'로 판별된 ${pendingDistinct.toLocaleString()}개 그룹을 Immich 중복 목록에서 해제합니다.\n(사진은 삭제되지 않으며, 부분 편집 의심·보류·연사·유사 장면 그룹은 건드리지 않습니다.)\n계속하시겠습니까?`
        : `현재 리포트에 대기 중인 '다른 사진 · 해제 후보'가 없어 ${scanScopeLabel}(Dry-Run) 후 판별된 해제 후보만 Immich 중복 목록에서 해제합니다.\n(사진은 삭제되지 않습니다.)\n계속하시겠습니까?`;
      if (!window.confirm(msg)) return;
      startRepairJob('immich_distinct_dismiss', false, pendingDistinct > 0 ? null : undefined);
    }

    let takeoutReconcileModalOpen = false;
    let takeoutReconcileBackdropDown = false;
    let takeoutReconcileReport = null;
    let takeoutReconcileFilter = 'missing';
    let takeoutReconcileVisibleLimit = 200;
    let takeoutReconcileLastGenAt = '';
    let takeoutReconcileSummaryKey = '';
    let takeoutReconcileLoadedKey = '';
    let takeoutReconcileActionError = '';
    let takeoutReconcileIgnoreWinners = false;
    let takeoutReconcileIgnoreWinnersTouched = false;
    let takeoutReconcileReloading = false;

    function updateModalTakeoutExecButton(isIdle) {
      const execBtn = document.getElementById('btnModalTakeoutReconcileExec');
      if (execBtn) execBtn.disabled = !isIdle || takeoutReconcileReloading;
    }

    function setTakeoutReconcileIgnoreWinners(checked) {
      takeoutReconcileIgnoreWinners = Boolean(checked);
      takeoutReconcileIgnoreWinnersTouched = true;
    }

    function executeTakeoutReconcileFromModal() {
      if (takeoutReconcileReloading) return;
      const useIgnoreWinners = takeoutReconcileReport
        ? Boolean(takeoutReconcileReport.ignore_merged_winners)
        : Boolean(takeoutReconcileIgnoreWinners);
      startRepairJob('takeout_reconcile', false, undefined, { ignore_merged_winners: useIgnoreWinners });
    }

    function syncTakeoutReconcileFromStatus(takeoutInfo, isIdle) {
      const s = takeoutInfo.reconcile_summary;
      const genAt = takeoutInfo.reconcile_generated_at || '';
      const ignoreWinners = Boolean(takeoutInfo.reconcile_ignore_merged_winners);
      if (!takeoutReconcileIgnoreWinnersTouched && s) {
        takeoutReconcileIgnoreWinners = ignoreWinners;
        const chk = document.getElementById('chkTakeoutIgnoreMergedWinners');
        if (chk) chk.checked = takeoutReconcileIgnoreWinners;
      }
      const key = s ? `${genAt}|${ignoreWinners ? 1 : 0}|${s.missing_immich}|${s.missing_nextcloud}|${s.in_immich_trash}|${s.uploaded_immich}|${s.uploaded_nextcloud}|${s.restored_from_trash}|${s.failed}` : '';
      const changed = key && key !== takeoutReconcileSummaryKey;
      takeoutReconcileSummaryKey = key;
      updateModalTakeoutExecButton(isIdle);
      if (takeoutReconcileModalOpen && changed && key !== takeoutReconcileLoadedKey) {
        reloadTakeoutReconcileReport(true);
      }
    }

    function openTakeoutReconcileModal() {
      const modal = document.getElementById('takeoutReconcileModal');
      if (!modal) return;
      takeoutReconcileModalOpen = true;
      takeoutReconcileActionError = '';
      modal.style.display = 'flex';
      document.body.style.overflow = 'hidden';
      if (!takeoutReconcileReport || takeoutReconcileLoadedKey !== takeoutReconcileSummaryKey) {
        reloadTakeoutReconcileReport(false);
      } else {
        renderTakeoutReconcileModal();
      }
    }

    function closeTakeoutReconcileModal() {
      const modal = document.getElementById('takeoutReconcileModal');
      if (modal) modal.style.display = 'none';
      takeoutReconcileModalOpen = false;
      document.body.style.overflow = '';
    }

    function handleTakeoutReconcileBackdropMouseDown(ev) {
      takeoutReconcileBackdropDown = ev.target && ev.target.id === 'takeoutReconcileModal';
    }

    function handleTakeoutReconcileBackdropClick(ev) {
      if (takeoutReconcileBackdropDown && ev.target && ev.target.id === 'takeoutReconcileModal') {
        closeTakeoutReconcileModal();
      }
      takeoutReconcileBackdropDown = false;
    }

    async function reloadTakeoutReconcileReport(preserveFilter = false) {
      takeoutReconcileReloading = true;
      updateModalTakeoutExecButton(currentJobState === 'idle');
      try {
        const res = await fetch('/api/takeout/reconcile-report');
        if (!res.ok) return;
        const data = await res.json();
        takeoutReconcileReport = data.report || null;
        takeoutReconcileLoadedKey = takeoutReconcileSummaryKey;
        const newGenAt = (takeoutReconcileReport && takeoutReconcileReport.generated_at) || '';
        const isNewReport = newGenAt !== takeoutReconcileLastGenAt;
        if ((!preserveFilter || isNewReport) && takeoutReconcileReport && takeoutReconcileReport.summary) {
          const s = takeoutReconcileReport.summary;
          if ((s.missing_immich || 0) + (s.missing_nextcloud || 0) > 0) takeoutReconcileFilter = 'missing';
          else if ((s.in_immich_trash || 0) > 0) takeoutReconcileFilter = 'trash';
          else if ((s.failed || 0) > 0) takeoutReconcileFilter = 'failed';
          else takeoutReconcileFilter = 'all';
          takeoutReconcileVisibleLimit = 200;
        }
        takeoutReconcileLastGenAt = newGenAt;
        renderTakeoutReconcileModal();
      } catch (err) {
        takeoutReconcileActionError = `리포트 조회 오류: ${err}`;
        renderTakeoutReconcileModal();
      } finally {
        takeoutReconcileReloading = false;
        updateModalTakeoutExecButton(currentJobState === 'idle');
      }
    }

    function setTakeoutReconcileFilter(filter) {
      takeoutReconcileFilter = filter;
      takeoutReconcileVisibleLimit = 200;
      renderTakeoutReconcileModal();
    }

    function showMoreTakeoutReconcileItems() {
      takeoutReconcileVisibleLimit += 200;
      renderTakeoutReconcileModal();
    }

    async function restoreTakeoutTrashAsset(assetId) {
      if (!confirm('이 자산을 Immich 휴지통에서 사진첩으로 복원할까요?')) return;
      takeoutReconcileActionError = '';
      try {
        const res = await fetch('/api/takeout/reconcile-restore', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ asset_id: assetId })
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          takeoutReconcileActionError = data.error || `복원 실패 (HTTP ${res.status})`;
          renderTakeoutReconcileModal();
          return;
        }
        await reloadTakeoutReconcileReport(true);
        fetchStatus();
      } catch (err) {
        takeoutReconcileActionError = `복원 요청 오류: ${err}`;
        renderTakeoutReconcileModal();
      }
    }

    function renderTakeoutReconcileModal() {
      const tsEl = document.getElementById('takeoutReconcileModalTimestamp');
      const sumBar = document.getElementById('takeoutReconcileModalSummaryBar');
      const errBanner = document.getElementById('takeoutReconcileModalErrorBanner');
      const tabsEl = document.getElementById('takeoutReconcileFilterTabs');
      const listEl = document.getElementById('takeoutReconcileList');
      if (!listEl) return;

      if (errBanner) {
        errBanner.style.display = takeoutReconcileActionError ? 'block' : 'none';
        errBanner.textContent = takeoutReconcileActionError;
      }

      if (!takeoutReconcileReport) {
        if (tsEl) tsEl.textContent = '';
        if (sumBar) sumBar.style.display = 'none';
        if (tabsEl) tabsEl.innerHTML = '';
        listEl.innerHTML = '<div class="empty-state">저장된 Takeout 점검 리포트가 없습니다. 먼저 [1단계: 누락 점검 (Dry-Run)]을 실행해 주세요.</div>';
        return;
      }

      const rep = takeoutReconcileReport;
      const s = rep.summary || {};
      if (tsEl) tsEl.textContent = rep.generated_at ? rep.generated_at.replace('T', ' ').slice(0, 19) : '';
      if (sumBar) {
        sumBar.style.display = 'flex';
        sumBar.innerHTML = `
          <span class="verified-chip">${rep.ignore_merged_winners ? '순수 실물 대조 (승자 매핑 무시)' : '일반 누락 점검 (중복 승자 유지)'}</span>
          <span class="verified-chip num">스캔 ${s.total_scanned || 0}건 (앨범복사 통합 ${s.deduped_album_copies || 0} · 휴지통폴더 제외 ${s.skipped_trash_folder || 0})</span>
          <span class="verified-chip num"><span class="dot ok"></span>Immich 활성 ${s.already_in_immich || 0}</span>
          <span class="verified-chip num"><span class="dot ok"></span>중복 승자 생존 ${s.covered_by_merged_winner || 0}</span>
          <span class="verified-chip num">Nextcloud 존재 ${s.already_in_nextcloud || 0}</span>
          <span class="verified-chip num"><span class="dot warn"></span>Immich 휴지통 주의 ${s.in_immich_trash || 0}</span>
          <span class="verified-chip num"><span class="dot err"></span>누락 ${(s.missing_immich || 0) + (s.missing_nextcloud || 0)}</span>
          <span class="verified-chip num">보충 완료 ${(s.uploaded_immich || 0) + (s.uploaded_nextcloud || 0)} · 복원 ${s.restored_from_trash || 0}</span>
        `;
      }

      const entries = rep.entries || [];
      const missingList = entries.filter(e => e.verdict === 'missing_immich' || e.verdict === 'missing_nextcloud');
      const trashList = entries.filter(e => e.verdict === 'in_immich_trash');
      const failedList = entries.filter(e => e.verdict === 'failed' || e.resolution === 'failed');

      if (tabsEl) {
        const tabs = [
          { key: 'missing', label: `누락 파일 (${missingList.length})` },
          { key: 'trash', label: `Immich 휴지통 주의 (${trashList.length})` },
          { key: 'failed', label: `실패 (${failedList.length})` },
          { key: 'all', label: `전체 주의 항목 (${entries.length})` }
        ];
        tabsEl.innerHTML = tabs.map(t => `
          <button class="vtab-btn ${takeoutReconcileFilter === t.key ? 'active' : ''}" onclick="setTakeoutReconcileFilter('${t.key}')">${escapeHtml(t.label)}</button>
        `).join('');
      }

      const filtered = takeoutReconcileFilter === 'missing' ? missingList
        : takeoutReconcileFilter === 'trash' ? trashList
        : takeoutReconcileFilter === 'failed' ? failedList
        : entries;

      if (filtered.length === 0) {
        listEl.innerHTML = '<div class="empty-state">해당 분류의 항목이 없습니다.</div>';
        return;
      }

      const immichBase = (rep.immich_url || '').replace(/\/+$/, '');
      const isIdleNow = currentJobState === 'idle';

      const visibleItems = filtered.slice(0, takeoutReconcileVisibleLimit);
      const rowsHtml = visibleItems.map(e => {
        const isTrash = e.verdict === 'in_immich_trash';
        const isPending = e.resolution === 'pending';
        const statusLabel = e.resolution === 'uploaded' ? '보충 업로드 완료'
          : e.resolution === 'restored' ? '사진첩 복원 완료'
          : e.resolution === 'failed' ? '처리 실패'
          : isTrash ? 'Immich 휴지통 보관 중'
          : e.verdict === 'missing_nextcloud' ? 'Nextcloud 누락'
          : 'Immich 누락';
        const thumbHtml = (isTrash && e.immich_asset_id)
          ? `<img loading="lazy" src="/api/immich/thumbnail/${encodeURIComponent(e.immich_asset_id)}" alt="${escapeHtml(e.name)}" style="width:72px;height:72px;object-fit:cover;border-radius:4px;border:1px solid var(--border);flex-shrink:0;" />`
          : '';
        const linkHtml = (e.immich_asset_id && immichBase)
          ? `<a href="${escapeHtml(immichBase)}/photos/${encodeURIComponent(e.immich_asset_id)}" target="_blank" rel="noopener noreferrer" class="link-btn">Immich에서 보기</a>`
          : '';
        const restoreBtn = (isTrash && isPending && e.immich_asset_id)
          ? `<button class="btn btn-primary" style="padding:3px 10px;font-size:12px;" ${isIdleNow ? '' : 'disabled'} data-asset-id="${escapeHtml(e.immich_asset_id)}" onclick="restoreTakeoutTrashAsset(this.dataset.assetId)">사진첩으로 복원</button>`
          : '';

        return `
          <div style="display:flex;gap:12px;align-items:flex-start;justify-content:space-between;padding:10px 12px;border:1px solid var(--border);border-radius:6px;background:var(--surface);">
            <div style="display:flex;gap:12px;align-items:flex-start;min-width:0;flex:1;">
              ${thumbHtml}
              <div style="min-width:0;flex:1;">
                <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
                  <strong class="mono" style="word-break:break-all;">${escapeHtml(e.name)}</strong>
                  <span class="role-tag">${escapeHtml(statusLabel)}</span>
                  <span class="num" style="font-size:11.5px;color:var(--muted);">${formatBytes(e.size)}</span>
                </div>
                <div class="mono" style="font-size:11.5px;color:var(--muted);margin-top:2px;word-break:break-all;">${escapeHtml(e.resource_id)} (${escapeHtml(e.zip_name)})</div>
                <div style="font-size:12px;color:var(--subtle);margin-top:4px;">${escapeHtml(e.reason)}</div>
              </div>
            </div>
            <div style="display:flex;align-items:center;gap:8px;flex-shrink:0;">
              ${linkHtml}
              ${restoreBtn}
            </div>
          </div>
        `;
      }).join('');
      const moreHtml = filtered.length > visibleItems.length
        ? `<div style="display:flex;align-items:center;justify-content:space-between;padding:10px 12px;border:1px dashed var(--border);border-radius:6px;background:var(--surface-subtle);font-size:12px;color:var(--muted);">
             <span>전체 ${filtered.length.toLocaleString()}건 중 ${visibleItems.length.toLocaleString()}건 표시 중</span>
             <button class="btn" style="padding:3px 10px;font-size:12px;" onclick="showMoreTakeoutReconcileItems()">200건 더 보기</button>
           </div>`
        : '';
      listEl.innerHTML = rowsHtml + moreHtml;
    }

    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape') return;
      const delModal = document.getElementById('deleteModal');
      if (delModal && delModal.style.display === 'flex') {
        closeDeleteModal();
        return;
      }
      if (takeoutReconcileModalOpen) {
        closeTakeoutReconcileModal();
        return;
      }
      if (dupMergeModalOpen) {
        closeDupMergeModal();
        return;
      }
      if (trashAuditModalOpen) {
        closeTrashAuditModal();
      }
    });
