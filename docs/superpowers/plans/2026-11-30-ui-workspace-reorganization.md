# Cloud Prism 웹 UI 워크스페이스 재정비 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `src/ui.html`의 단일 컬럼 3탭 UI를 좌측 고정 사이드바 기반 5메뉴 워크스페이스(`동기화` · `보정 · 복구` · `정리 · 삭제` · `활동 · 로그` · `연동 설정`), 단일 전역 진행률 스트립, 하단 도킹 콘솔 드로어 및 3서브탭 설정 구조로 재정비한다.

**Architecture:** `src/web.rs`와 모든 백엔드 API 계약은 변경하지 않고, 단일 임베디드 파일 `src/ui.html`의 CSS·HTML·JS를 재구성한다. 데스크톱(`> 960px`)에서는 `100vh` 2단 flex 앱 셸을 사용해 좌측 사이드바와 우측 하단 `#consoleDock`이 본문 스크롤(`.workspace-main`)을 절대 가리지 않도록 구성하며, 단일 `#sharedViewerPanel` DOM을 `.activity-mode` 클래스 전환으로 드로어/전체화면 이중 모드로 공유한다.

**Tech Stack:** Vanilla HTML/CSS/JS embedded in Rust (`src/ui.html`), Axum integration tests (`tests/web_api_test.rs`), `cargo test`.

## Global Constraints

- **금지 토큰**: `src/ui.html` 내에 `linear-gradient(`, `📦`, `🚀`, `✅`, `⚠`가 절대 포함되지 않아야 한다 (`tests/web_api_test.rs` 강제).
- **백엔드 무수정**: `src/web.rs` 및 모든 `/api/*` 엔드포인트 계약은 그대로 유지한다.
- **기존 DOM ID·핸들러 100% 보존**: `tests/web_api_test.rs`가 단언하는 모든 기존 ID(`navTabSync`, `navTabCleanup`, `navTabSettings`, `syncView`, `cleanupView`, `settingsView`, `sharedViewerPanel`, `tabLogsBtn`, `tabRunsBtn`, `tabFailuresBtn`, `jobRunsView`, `jobRunsList`, `logToolbar`, `logFilterAllBtn`, `logFilterWarnBtn`, `sampleLimitSelect`, `btnRepairBrokenDryRun`, `btnRepairBrokenExecute`, `btnRestoreTrashedMovDryRun`, `btnRestoreTrashedMovExecute`, `btnAuditTrashDryRun`, `btnAuditTrashExecute`, `btnOpenTrashAuditModal`, `trashAuditModal`, `trashAuditPanel`, `btnModalAuditTrashExecute`, `btnCloseTrashAuditModal`, `trashAuditModalBody`, `takeoutReconcileModal`, `chkTakeoutIgnoreMergedWinners`, `chkIncludeTargetDeleted`, `zipDropzone`, `cfgTakeoutDir`, `cfgTakeoutAutoDelete`, `btnCleanupTakeoutZips`, `takeoutWarningsBox`, `cfgEnableImmichDbRename`, `badgeImmichDb`, `immichDbFieldsBody`, `cfgImmichDbUrl`, `btnClearImmichDbUrl`, `immichDbDisabledNote`, `connMsgImmichDb`, `saveImmichDbBtn`, `dupMergeDbIndicator`, `dupMergeModalDbBanner`)와 기존 JS 함수명/모달 구조를 그대로 유지한다.
- **테마·디자인 언어**: 기존 다크/라이트 CSS 변수(`--bg`, `--surface`, `--surface-subtle`, `--surface-hover`, `--border`, `--text`, `--muted`, `--subtle`, `--ok`, `--warn`, `--err`), `1px solid` 보더, 단색 표면, 고정폭 수치(`tabular-nums`)를 계승한다.

---

### File Structure Map

- **Modify**: `tests/web_api_test.rs` — 신규 워크스페이스 구조(5메뉴, 전역 진행률 스트립, 사이드바 전역 건수 제한, 콘솔 도크, 설정 3서브탭, 도구 배치 위치) 단언 테스트 추가
- **Modify**: `src/ui.html` — CSS(앱 셸·사이드바·전역 스트립·작업 카드·접이식 상세·설정 서브탭·콘솔 도크·반응형), HTML(`<body>` 5뷰 + 도크 구조), JS(5탭 라우팅·서브탭·드로어·전역 진행률·배지·크로스링크)

---

### Task 1: 신규 워크스페이스 구조 검증 테스트 작성 (TDD Red)

**Files:**
- Modify: `tests/web_api_test.rs` (파일 말미에 테스트 함수 추가)

**Interfaces:**
- Consumes: `mybox_immich_sync::web::build_router`, `AppConfig`, `CheckpointDB`, `AppState`
- Produces: `test_ui_html_workspace_reorganization_structure` 테스트

- [ ] **Step 1: `tests/web_api_test.rs`에 신규 구조 검증 테스트 추가**

`tests/web_api_test.rs` 끝부분에 아래 테스트를 추가한다:

```rust
#[tokio::test]
async fn test_ui_html_workspace_reorganization_structure() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("ui_workspace_test.db");

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state);

    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let html = String::from_utf8_lossy(&html_bytes);

    // 1. Existing 3-tab console + forbidden token constraints still hold
    assert_ui_3_tab_console_and_constraints(&html);

    // 2. App shell, 5-menu sidebar, global progress strip, console dock
    for required_id in [
        "id=\"appShell\"",
        "id=\"sidebarJobControls\"",
        "id=\"sidebarStopBtn\"",
        "id=\"globalProgressStrip\"",
        "id=\"navTabSync\"",
        "id=\"navTabRepair\"",
        "id=\"navTabCleanup\"",
        "id=\"navTabActivity\"",
        "id=\"navTabSettings\"",
        "id=\"syncView\"",
        "id=\"repairView\"",
        "id=\"cleanupView\"",
        "id=\"activityView\"",
        "id=\"settingsView\"",
        "id=\"consoleDock\"",
        "id=\"consoleDrawerBar\"",
        "id=\"consoleDrawerToggleBtn\"",
        "id=\"consoleLatestPreview\"",
        "id=\"settingsSubtabTargets\"",
        "id=\"settingsSubtabSources\"",
        "id=\"settingsSubtabAdvanced\"",
        "id=\"settingsPanelTargets\"",
        "id=\"settingsPanelSources\"",
        "id=\"settingsPanelAdvanced\"",
        "id=\"cleanupTakeoutSummary\"",
    ] {
        assert!(
            html.contains(required_id),
            "expected UI HTML to contain {required_id}"
        );
    }

    // 3. Structural placement checks (section boundaries)
    let sidebar_controls_pos = html.find("id=\"sidebarJobControls\"").unwrap();
    let sample_limit_pos = html.find("id=\"sampleLimitSelect\"").unwrap();
    let sync_view_pos = html.find("id=\"syncView\"").unwrap();
    let repair_view_pos = html.find("id=\"repairView\"").unwrap();
    let dup_merge_pos = html.find("id=\"duplicateMergeCard\"").unwrap();
    let cleanup_view_pos = html.find("id=\"cleanupView\"").unwrap();
    let trash_audit_pos = html.find("id=\"trashAuditCard\"").unwrap();
    let activity_view_pos = html.find("id=\"activityView\"").unwrap();
    let settings_view_pos = html.find("id=\"settingsView\"").unwrap();
    let advanced_panel_pos = html.find("id=\"settingsPanelAdvanced\"").unwrap();
    let db_rename_pos = html.find("id=\"cfgEnableImmichDbRename\"").unwrap();
    let console_dock_pos = html.find("id=\"consoleDock\"").unwrap();

    // Global sampleLimitSelect lives in sidebar before syncView
    assert!(sidebar_controls_pos < sample_limit_pos && sample_limit_pos < sync_view_pos);
    // Duplicate merge lives inside repairView (between repairView and cleanupView)
    assert!(repair_view_pos < dup_merge_pos && dup_merge_pos < cleanup_view_pos);
    // Trash audit permanent delete lives inside cleanupView (between cleanupView and activityView)
    assert!(cleanup_view_pos < trash_audit_pos && trash_audit_pos < activity_view_pos);
    // Unofficial Immich DB rename lives inside settingsPanelAdvanced (after settingsView, before consoleDock)
    assert!(settings_view_pos < advanced_panel_pos && advanced_panel_pos < db_rename_pos && db_rename_pos < console_dock_pos);

    // 4. Key new JS handlers present
    assert!(html.contains("function selectSettingsSubtab("));
    assert!(html.contains("function openSettingsSubtab("));
    assert!(html.contains("function toggleConsoleDrawer("));
}
```

- [ ] **Step 2: 테스트를 실행해 RED(실패) 상태 확인**

Run: `cargo test --test web_api_test test_ui_html_workspace_reorganization_structure`
Expected: FAIL (`expected UI HTML to contain id="appShell"`).

---

### Task 2: 앱 셸 · 작업 카드 · 설정 서브탭 · 콘솔 도크 CSS 개편 (`src/ui.html`)

**Files:**
- Modify: `src/ui.html:60-905` (`<style>` 내부 레이아웃 및 공통 컴포넌트 CSS 교체; 모달 CSS `900-1253`은 `.modal-backdrop`의 `z-index: 200`만 상향하고 유지)

**Interfaces:**
- Produces CSS classes consumed by Task 3 & Task 4:
  - App shell: `.app-shell`, `.sidebar`, `.sidebar-brand`, `.sidebar-nav`, `.nav-group-label`, `.nav-item`, `.nav-item.active`, `.sidebar-footer`, `.sample-limit-select.is-limited`
  - Workspace column: `.workspace-column`, `.workspace-column.activity-mode`, `.global-progress-strip`, `.global-progress-strip.is-running`, `.workspace-main`, `.workspace-inner`
  - Page & section hierarchy: `.page-header`, `.page-title`, `.page-subtitle`, `.section-block`, `.section-header`, `.section-title-group`, `.section-title`, `.tool-card`, `.tool-card.danger-accent`, `.tool-card-header`, `.tool-card-body`, `.tool-summary`, `.tool-actions`, `.tool-subrow`, `.tool-grid-2`, `.detail-disclosure`, `.risk-tag`, `.risk-tag.safe`, `.risk-tag.danger`, `.risk-tag.local`
  - Settings subtabs: `.subtab-nav`, `.subtab-btn`, `.subtab-btn.active`, `.subtab-panel`, `.subtab-panel.active`, `.card-crosslink`
  - Console dock: `.console-dock`, `.console-drawer-bar`, `.console-preview`, `.console-dock.is-open`, `.activity-mode .console-dock`

- [ ] **Step 1: `src/ui.html` `<style>`의 레이아웃 및 공통 컴포넌트 스타일 업데이트**

핵심 레이아웃 규칙:
- 데스크톱(`> 960px`): `body { padding: 0; height: 100vh; overflow: hidden; }`, `.app-shell { display: flex; height: 100vh; width: 100%; overflow: hidden; }`, `.sidebar { width: 244px; flex-shrink: 0; background: var(--surface); border-right: 1px solid var(--border); display: flex; flex-direction: column; overflow-y: auto; z-index: 30; }`, `.workspace-column { flex: 1; min-width: 0; display: flex; flex-direction: column; height: 100vh; overflow: hidden; }`, `.workspace-main { flex: 1; min-height: 0; overflow-y: auto; }`, `.console-dock { flex-shrink: 0; border-top: 1px solid var(--border); background: var(--surface); z-index: 40; }`
- 드로어 모드: `.console-dock .viewer-panel { display: none; margin: 0; border: none; border-radius: 0; border-top: 1px solid var(--border); }`, `.console-dock.is-open .viewer-panel { display: flex; flex-direction: column; }`, `.console-dock.is-open .viewer-body { height: 220px; }`
- 전체화면 모드(`.workspace-column.activity-mode`):
  - `.workspace-main { flex: 0 0 auto; overflow: visible; }`
  - `.workspace-inner { padding-bottom: 12px; }`
  - `.console-dock { flex: 1; min-height: 0; display: flex; flex-direction: column; border-top: none; background: transparent; padding: 0 32px 24px; }`
  - `.console-dock .console-drawer-bar { display: none; }`
  - `.console-dock .viewer-panel { display: flex; flex-direction: column; flex: 1; min-height: 0; max-width: 1120px; width: 100%; margin: 0 auto; border: 1px solid var(--border); border-radius: 8px; }`
  - `.console-dock .viewer-body { flex: 1; height: auto; min-height: 360px; }`
- 위험 액센트: `.tool-card.danger-accent { border-left: 3px solid var(--err); }`
- 접이식 상세: `.detail-disclosure { margin-top: 10px; font-size: 12px; color: var(--muted); }`, `.detail-disclosure summary { cursor: pointer; color: var(--subtle); font-weight: 500; user-select: none; list-style: none; display: inline-flex; align-items: center; gap: 6px; }`
- 반응형(`@media (max-width: 960px)`): `body`, `.app-shell`, `.workspace-column`을 `height: auto; overflow: visible; flex-direction: column`으로 전환하고 `.sidebar`를 상단 네비게이션 바로 전환, `.tool-grid-2`를 1열로 전환.
- 모달 z-index: `.modal-backdrop { z-index: 200; }`
- 금지 규칙 준수: `linear-gradient(` 미사용, 이모지 미사용.

---

### Task 3: 5뷰 워크스페이스 + 사이드바 + 콘솔 도크 HTML 마크업 재구성 (`src/ui.html`)

**Files:**
- Modify: `src/ui.html:1256-1706` (`<body>` 내부 마크업 전체를 `#appShell` 구조로 교체; `1708-1801` 모달 4종은 그대로 유지)

**Interfaces:**
- Consumes: Task 2 CSS classes
- Produces: Task 1의 모든 신규 ID 및 기존 테스트 필수 ID 100% 포함

- [ ] **Step 1: `#appShell` 좌측 사이드바 마크업 작성**
  - 브랜드 헤더 (`Cloud Prism` + `#themeToggleBtn`)
  - `워크플로우` 그룹: `#navTabSync` (`#navSyncBadge`), `#navTabRepair` (`#navRepairBadge`), `#navTabCleanup` (`#navCleanupBadge`)
  - `시스템` 그룹: `#navTabActivity` (`#navActivityBadge`), `#navTabSettings` (`#navSettingsBadge`)
  - 하단 `#sidebarJobControls`: `#jobStatusBadge` (`#jobStatusDot`, `#jobStatusText`), 전역 처리 범위 라벨 + `#sampleLimitSelect` (`onchange="updateSampleLimitStyle()"`), `#sidebarStopBtn` (`style="display:none;"`, `onclick="stopJob()"`)

- [ ] **Step 2: 우측 `.workspace-column` 상단 `#globalProgressStrip` 작성**
  - `#currentFileLabel` (`대기 중 — 실행할 작업을 선택하세요`), `#progressMeta` (`0% · 0.0 파일/초`), `.progress-track > #progressBar`

- [ ] **Step 3: `.workspace-main > .workspace-inner` 내 5개 뷰 마크업 작성**
  1. **`#syncView`**: 페이지 헤더(`동기화` + `#globalSyncBtn`) + `#verifiedSourceList` + 하단 소스 추가 안내(`openSettingsSubtab('sources')`)
  2. **`#repairView`**:
     - 페이지 헤더(`보정 · 복구`)
     - 소구획 A (`Immich 라이브러리 보정`):
       - `#duplicateMergeCard`: 제목 + `다음 단계: 휴지통 역검증` 버튼(`selectMainTab('cleanup')`) + `#dupMergeDbIndicator` + 요약 1줄 + 액션 바(`#btnMergeDupDryRun`, `#btnMergeDupExecute`, `#btnOpenDupMergeModal`) + `#dupMergeSummaryBar` + `<details class="detail-disclosure">`
       - 로딩 오류 · 위장 ZIP 라이브포토 복구 카드: 요약 1줄 + 액션 바(`#btnRepairBrokenDryRun`, `#btnRepairBrokenExecute`) + 구분선 보조 행(`#btnRestoreTrashedMovDryRun`, `#btnRestoreTrashedMovExecute`) + `<details class="detail-disclosure">`
     - 소구획 B (`Nextcloud · 앨범 이동 보정`, 헤더 우측에 `#btnRepairAll` `라이브포토 복구 + 앨범 이동 일괄 실행`):
       - `.tool-grid-2` 2열 카드: Nextcloud 라이브포토·(null) 복구(`#repairAnomalyCount`, `#btnRepairAnomalies`) + Immich 앨범→Nextcloud 이동(`#repairAlbumInput`, `#btnStageGdriveAlbum`, `#btnRepairAlbum`)
  3. **`#cleanupView`**:
     - 페이지 헤더(`정리 · 삭제` + `#cleanupStopBtn`)
     - 구획 A (`원격 클라우드 휴지통 이동`, `복구 가능 · 휴지통` 배지, 우측 `#chkIncludeTargetDeleted`) + `#verifiedCleanupList`
     - 구획 B (`Immich 휴지통 중복 패자 역검증 · 영구 삭제`, `주의 · 영구 삭제` 배지, `#trashAuditCard.tool-card.danger-accent`): 요약 1줄 + `#btnAuditTrashDryRun`, `#btnAuditTrashExecute`, `#btnOpenTrashAuditModal` + `#trashAuditSummaryBar` + `<details class="detail-disclosure">`
     - 구획 C (`Google Takeout 로컬 ZIP 보관 현황`, `로컬 파일` 배지): `#cleanupTakeoutSummary`, `#cleanupTakeoutAutoStatus`, `#btnCleanupTakeoutZipsShortcut` (`cleanupTakeoutArchives()`), `ZIP 관리 열기` (`openSettingsSubtab('sources')`)
  4. **`#activityView`**: 페이지 헤더(`활동 · 로그` + 부제)
  5. **`#settingsView`**:
     - 페이지 헤더(`연동 설정` + `설정된 항목 일괄 연결 확인`)
     - `.readiness-banner` (`#readinessHeadline`, `#readinessSubline`, `#readinessNextStepBtn`)
     - `.subtab-nav`: `#settingsSubtabTargets`(`#subtabDotTargets`), `#settingsSubtabSources`(`#subtabDotSources`), `#settingsSubtabAdvanced`(`#subtabDotAdvanced`)
     - `#settingsPanelTargets`: `Immich` 카드(하단에 `[고급 · 엔진] 탭에서 설정` 1줄 크로스링크 포함) + `Nextcloud` 카드
     - `#settingsPanelSources`: `네이버 MYBOX` 카드 + `Google 포토 · 드라이브 (Google Takeout)` 카드(상세 가이드는 `<details>`, 기존 모든 드롭존/경로/경고/아카이브/자동삭제 ID 유지)
     - `#settingsPanelAdvanced`: `파이프라인 실행 엔진` 카드 + 독립된 `Immich 아이폰 파일명 DB 직접 흡수` 카드(기존 모든 DB ID 유지)

- [ ] **Step 4: 하단 `#consoleDock` 작성**
  - `#consoleDrawerBar`: `#consoleDrawerDot`, `#consoleLatestPreview`, `#consoleDrawerFailPill`, `#consoleDrawerToggleBtn` (`onclick="toggleConsoleDrawer()"`), `전체 화면` 버튼 (`onclick="selectMainTab('activity')"`)
  - `#sharedViewerPanel` (기존 3탭 헤더 + `#logConsole` + `#jobRunsView` + `#failureView` ID 100% 보존)

---

### Task 4: JS 5탭 라우팅 · 서브탭 · 콘솔 드로어 · 전역 진행률 연동 (`src/ui.html`)

**Files:**
- Modify: `src/ui.html` (`<script>` 내 네비게이션, 설정 서브탭, 콘솔 드로어, 상태/진행률 렌더러, 크로스링크)

**Interfaces:**
- Produces: `selectMainTab(tab)`, `selectSettingsSubtab(subtab)`, `openSettingsSubtab(subtab)`, `toggleConsoleDrawer(forceOpen)`, `updateSampleLimitStyle()`, `updateConsolePreview(msg, level)`

- [ ] **Step 1: 네비게이션·서브탭·드로어·건수제한 상태 및 함수 구현**
  - `selectMainTab(tab)`:
    - 잠금 체크: `sync` → `!latestReadiness.sync_tab_enabled`, `repair` → `!latestReadiness.targets_ready`, `cleanup` → `!(latestReadiness.delete_tab_enabled || latestReadiness.targets_ready)`. (`activity`, `settings`는 항상 허용)
    - 5개 `navTab*` 버튼과 5개 `*View`의 `.active` 토글
    - `.workspace-column`에 `activity-mode` 클래스 토글 (`tab === 'activity'`)
    - `tab === 'activity' && activeViewerTab === 'runs'`일 때 `fetchJobRuns()` 갱신
  - `selectSettingsSubtab(subtab)`:
    - `'targets' | 'sources' | 'advanced'` 전환 + `localStorage.setItem('cp_settings_subtab', subtab)`
  - `openSettingsSubtab(subtab)`:
    - `selectMainTab('settings'); selectSettingsSubtab(subtab);`
  - `toggleConsoleDrawer(forceOpen)`:
    - `#consoleDock`의 `.is-open` 토글 + `#consoleDrawerToggleBtn` 텍스트(`콘솔 접기` / `콘솔 열기`) + `localStorage.setItem('cp_console_open', ...)`
    - 드로어가 열리고 `activeViewerTab === 'runs'`면 `fetchJobRuns()` 호출
  - `updateSampleLimitStyle()`:
    - `#sampleLimitSelect` 값이 `'0'`이 아니면 `.is-limited` 추가, `'0'`이면 제거

- [ ] **Step 2: `renderNavigationAndReadiness(d)` 5메뉴 규칙 및 준비 배너 다음 단계 버튼 갱신**
  - `navTabSync`: `r.sync_tab_enabled` → `{N}개` (`ready`) / `잠김`
  - `navTabRepair`: `r.targets_ready` → 이상 건수 > 0이면 `{N}건` (`warn`), 아니면 `준비` (`ready`) / `잠김`
  - `navTabCleanup`: `r.delete_tab_enabled || r.targets_ready` → 활성 시 `주의` (`warn`) / `잠김`
  - `navTabSettings`: `r.sync_tab_enabled` → `준비` (`ready`), 아니면 `설정 필요`
  - 초기 진입: `r.sync_tab_enabled ? 'sync' : (r.targets_ready ? 'repair' : 'settings')`
  - 잠금 후퇴: 현재 탭이 비활성화되면 `settings`로 전환
  - `#readinessNextStepBtn`: `!r.targets_ready`면 `타겟 스토리지 설정`(`selectSettingsSubtab('targets')`), `r.targets_ready && !r.sync_tab_enabled`면 `데이터 소스 연결하기`(`selectSettingsSubtab('sources')`), 완료 시 숨김.

- [ ] **Step 3: `renderSettingsCards(d)` 서브탭 상태 점 + `cleanupView` Takeout ZIP 요약 동기화**
  - `#subtabDotTargets`: Immich ok면 `dot ok`, 아니면 `dot warn`
  - `#subtabDotSources`: MYBOX ok 또는 Takeout archive > 0이면 `dot ok`, 아니면 `dot`
  - `#subtabDotAdvanced`: `enable_immich_db_rename`일 때 `immich_db.ok`면 `dot ok`, 아니면 `dot err`; 비활성이면 `dot`
  - `#cleanupTakeoutSummary`, `#cleanupTakeoutAutoStatus`, `#btnCleanupTakeoutZipsShortcut` 상태 갱신

- [ ] **Step 4: `renderVerifiedSyncCards(d)`, `renderVerifiedCleanupCards(d)`, `renderDupMergeDbIndicator()`, `renderDupMergeModalDbBanner()` 정돈**
  - `renderVerifiedSyncCards`: Takeout 하단 구획의 장문 설명을 `<details class="detail-disclosure">`로 간결화하고 버튼 라벨 통일 (`1. 누락 점검`, `2. 누락분 보충`, `점검 리포트`)
  - `renderVerifiedCleanupCards`: MYBOX 미연결 시 `연동 설정 > 데이터 소스` 이동 링크 제공, 버튼 라벨 통일 (`1. 삭제 미리보기`, `2. 재검증 후 휴지통 이동`); `trashAuditCard` 내부 버튼들도 `!latestReadiness.targets_ready || !isIdle`로 안전하게 비활성 제어
  - `renderDupMergeDbIndicator` / `renderDupMergeModalDbBanner`: `selectMainTab('settings')` 대신 `openSettingsSubtab('advanced')` 호출

- [ ] **Step 5: `renderStatus(d)`, `appendLog(...)`, SSE `es.onmessage`를 단일 전역 실행 스트립 & 콘솔 미리보기와 동기화**
  - `#sidebarStopBtn`: `st !== 'idle'`일 때 표시, `st === 'stopping'`이면 비활성 + `정지 중...`
  - `#globalProgressStrip`: `st !== 'idle'`일 때 `.is-running` 추가
  - `#navActivityBadge` & `#consoleDrawerFailPill`: `allFailures.length > 0`일 때 표시 및 `.has-error` 강조
  - `appendLog`: 최신 로그 1줄을 `#consoleLatestPreview`에 반영 (`[시간] 메시지`)
  - SSE `es.onmessage`: 제거된 중복 요소(`cleanupTaskLabel`, `cleanupProgressBar`, `cleanupProgressMeta`)를 참조해 예외가 나지 않도록 `#currentFileLabel`, `#progressBar`, `#progressMeta` 단일 스트립만 안전하게 갱신
  - 초기화: `localStorage('cp_settings_subtab')` 복원, `localStorage('cp_console_open')` 복원, `updateSampleLimitStyle()` 실행

- [ ] **Step 6: 전체 Rust 테스트 실행 (GREEN 확인)**

Run: `cargo test --test web_api_test`
Expected: ALL tests in `web_api_test` PASS (including `test_ui_html_workspace_reorganization_structure` and `test_ui_html_contains_3_tab_log_console_and_no_forbidden_tokens`).

Run: `cargo test`
Expected: ALL workspace tests PASS.

- [ ] **Step 7: 변경 커밋**

```bash
git add src/ui.html tests/web_api_test.rs
git commit -m "feat(ui): reorganize dashboard into 5-menu sidebar workspace with docked console"
```

---

### Task 5: 실제 브라우저 시각·인터랙션 검증 및 미세 폴리싱

**Files:**
- Verify: `src/ui.html` (실행 서버 렌더링 확인 후 필요 시 미세 스타일 보정)

- [ ] **Step 1: 로컬 서버 빌드 및 임시 DB로 기동 후 브라우저 검증**
  - 데스크톱(`1440×900`) 다크/라이트 테마 스크린샷 확인
  - 5개 메뉴 전환 (`연동 설정` 3개 서브탭, `활동 · 로그` 전체화면 콘솔, 드로어 열기/닫기, 테스트 건수 제한 강조 상태)
  - 좁은 화면(`820×900`) 반응형 전환 확인
- [ ] **Step 2: 발견된 시각 결함이 있으면 수정 후 `cargo test` 재검증 및 커밋**
