# Cloud Prism 웹 UI 워크스페이스 재정비 설계서

- **작성일**: 2026-11-30 (비판적 재검토 반영 v2)
- **대상 파일**: `src/ui.html`, `tests/web_api_test.rs`
- **비변경 범위**: `src/web.rs` 및 백엔드 API 계약 전체 (기존 엔드포인트·페이로드 그대로 사용)
- **목표**: 기능이 점진적으로 추가되며 과밀해진 단일 컬럼 3탭 UI를 **좌측 사이드바 기반 5메뉴 워크스페이스 + 단일 전역 실행 스트립 + 하단 접이식 콘솔 드로어**로 재정비한다. 기존 기능을 100% 유지하면서 구획 경계와 위험도를 명확히 분리하고, 텍스트·진행률 중복을 제거해 심미적 깔끔함과 작업 효율을 동시에 확보한다.

---

## 1. 문제 진단 및 설계 원칙

### 1.1 현재 구조의 문제
1. **`동기화` 탭 과밀**: 소스별 동기화 카드, Takeout 누락 점검·보충, 사후 보정·복구·중복 병합·휴지통 영구 삭제(1~5번)가 한 화면에 세로로 누적되어 기능 경계가 모호함.
2. **텍스트·컴포넌트 혼재**: KPI 숫자용 `.s-metric` 박스에 입력 폼, 다수 버튼, 4~5줄 기술 설명이 함께 들어가 스캔 속도가 저하됨.
3. **설정 화면 비대화**: `Immich` 기본 연동 카드 하단에 비공식 DB 파일명 흡수가 결합되어 있고, 타겟·소스·ZIP 관리·엔진 옵션이 한 스크롤에 펼쳐져 있음.
4. **콘솔 상시 점유**: 하단 3탭 콘솔(`실시간 로그 / 작업 이력 / 실패 항목`)이 설정 화면 포함 모든 페이지 하단을 고정 점유함.

### 1.2 핵심 설계 원칙
- **목적·위험도 기준 구획 분리**: 일반 이주(`동기화`), 비파괴 보정(`보정 · 복구`), 파괴적·공간 회수(`정리 · 삭제`), 모니터링(`활동 · 로그`), 구성(`연동 설정`)의 5개 메뉴로 역할을 명확히 분리한다.
- **전역 제어와 페이지 콘텐츠의 단일 책임**:
  - 모든 워크플로우(`동기화`·`보정 · 복구`·`정리 · 삭제`)에 공통 적용되는 `처리 건수 제한(#sampleLimitSelect)`과 `실행 상태·일시정지`는 사이드바 하단 전역 영역으로 승격한다.
  - 실시간 파일명·진행률 바는 우측 워크스페이스 상단 **단일 전역 실행 스트립 1곳**으로 통합해 화면 간 중복을 제거한다.
- **기존 미니멀 디자인 언어 계승**: Linear/Vercel 톤 유지 — 무채색 단색 표면, `1px solid` 보더, 다크/라이트 테마(`html[data-theme]`), 수치/경로 고정폭(`tabular-nums`), **이모지 및 `linear-gradient(` 완전 금지**.
- **점진적 공개(Progressive Disclosure)**: 각 도구는 핵심 1줄 요약과 표준화된 액션 버튼만 전면 노출하고, 가드 조건·상세 알고리즘·내보내기 가이드는 `<details>` 접이식으로 수납한다.
- **단일 콘솔 이중 모드**: `#sharedViewerPanel` DOM을 복제하지 않고, 데스크톱 `100vh` flex 앱 셸에서 본문 스크롤을 절대 가리지 않는 하단 도킹 드로어(`240px`)와 `활동 · 로그` 전체 화면 모드로 전환한다.
- **100% 기능·테스트 호환**: 기존 DOM ID·JS 핸들러·모달 동작·백엔드 API 호출을 유지한다.

---

## 2. 전체 앱 셸 및 네비게이션 구조

### 2.1 데스크톱 `100vh` 2단 워크스페이스 셸 (`#appShell`)
데스크톱(`min-width: 961px`)에서는 뷰포트 전체(`height: 100vh; overflow: hidden`)를 좌측 사이드바와 우측 워크스페이스 컬럼으로 분할한다.

- **좌측 고정 사이드바 (`width: 244px`, `flex-shrink: 0`, `--surface`, 우측 `1px solid var(--border)`, `display: flex; flex-direction: column; overflow-y: auto`)**:
  - **상단 브랜드 바**: `Cloud Prism` 워드마크 + 테마 전환 버튼(`#themeToggleBtn`)
  - **네비게이션 그룹 1 (`워크플로우`)**:
    - `동기화` (`#navTabSync`, 배지 `#navSyncBadge`)
    - `보정 · 복구` (`#navTabRepair`, 배지 `#navRepairBadge`)
    - `정리 · 삭제` (`#navTabCleanup`, 배지 `#navCleanupBadge`)
  - **네비게이션 그룹 2 (`시스템`)**:
    - `활동 · 로그` (`#navTabActivity`, 배지 `#navActivityBadge` — 실패 항목 수)
    - `연동 설정` (`#navTabSettings`, 배지 `#navSettingsBadge` — 준비/설정 필요 상태)
  - **하단 전역 실행 제어 영역 (`#sidebarJobControls`, `margin-top: auto`)**:
    - 작업 상태 배지 (`#jobStatusBadge`, `#jobStatusDot`, `#jobStatusText`)
    - **전역 처리 건수 제한 (`#sampleLimitSelect`)**: `동기화`·`보정 · 복구`·`정리 · 삭제` 모두에 공통 적용되는 `범위: 전체 파일 / 테스트: 1 / 5 / 20 / 100개만` 선택기. `0(전체)` 이외의 테스트 값이 선택되면 `.is-limited` 클래스(`border-color: var(--warn); color: var(--warn)`)로 시각 강조해 실수로 제한된 상태로 본 실행하는 문제를 방지한다.
    - 실행 중(`state !== 'idle'`)일 때만 표시되는 즉시 `일시정지` 버튼(`#sidebarStopBtn`, `stopJob()`)

- **우측 메인 컬럼 (`.workspace-column`, `flex: 1; min-width: 0; display: flex; flex-direction: column; height: 100vh; overflow: hidden`)**:
  1. **전역 실행 진행 스트립 (`#globalProgressStrip`, `flex-shrink: 0`)**:
     - 폭이 넓은 우측 상단에 단 한 곳만 배치해 긴 파일 경로와 ETA가 잘리지 않도록 한다.
     - 구성: `#currentFileLabel` (현재 파일/상태 1줄 말줄임) + `#progressMeta` (`0% · 0.0 파일/초 · ETA`) + 바닥 밀착 `3px` `#progressBar`
     - 대기 중(`idle`)에는 슬림하고 차분한 1줄 바, 실행 중에는 테두리/텍스트 강조(`.is-running`) 상태로 전환
  2. **메인 스크롤 영역 (`.workspace-main`, `flex: 1; min-height: 0; overflow-y: auto`)**:
     - 내부 컨테이너 `.workspace-inner` (`max-width: 1120px; margin: 0 auto; padding: 24px 32px 32px`)
     - `#syncView`, `#repairView`, `#cleanupView`, `#activityView`, `#settingsView` 5개 뷰를 포함
  3. **하단 도킹 콘솔 영역 (`#consoleDock`, `flex-shrink: 0`)**:
     - `position: sticky` 오버레이 대신 flex 컬럼의 하단 고정 영역으로 배치해, 드로어가 열려도 `.workspace-main`의 저장 버튼이나 카드를 절대 가리지 않는다.

### 2.2 반응형 대응 (`max-width: 960px`)
- `height: auto; overflow: visible` 일반 문서 스크롤로 전환된다.
- 사이드바가 상단 헤더(`Cloud Prism` + 상태 배지 + 테마 토글) + 가로 스크롤 네비게이션 바 + 컴팩트 전역 건수 제한 바로 재배치된다.
- 2열 그리드(`.tool-grid-2`, `.form-grid`, `.source-metrics`)가 1열/2열로 자동 축소된다.

### 2.3 메뉴 활성/잠금 및 초기 라우팅 규칙
| 메뉴 | ID | 활성 조건 | 배지 표시 |
|---|---|---|---|
| 동기화 | `navTabSync` | `readiness.sync_tab_enabled` | `{N}개` (`ready`) / `잠김` |
| 보정 · 복구 | `navTabRepair` | `readiness.targets_ready` | 이상 건수 > 0이면 `{N}건` (`warn`), 아니면 `준비` (`ready`) / `잠김` |
| 정리 · 삭제 | `navTabCleanup` | `readiness.delete_tab_enabled \|\| readiness.targets_ready` | 활성 시 `주의` (`warn`) / `잠김` |
| 활동 · 로그 | `navTabActivity` | 항상 활성 | 실패 > 0이면 `{N}` (`err`), 아니면 숨김 |
| 연동 설정 | `navTabSettings` | 항상 활성 | `준비` (`ready`) 또는 `설정 필요` |

- **초기 진입 화면**: `sync_tab_enabled` → `sync`, 아니면 `targets_ready` → `repair`, 둘 다 아니면 `settings`.
- **잠금 후퇴(Fallback)**: 상태 갱신으로 현재 열린 탭이 비활성화되면 자동으로 `settings`로 이동한다.

---

## 3. 단일 콘솔 이중 모드 (`#sharedViewerPanel`)

하나의 `#sharedViewerPanel`이 현재 탭에 따라 두 모드로 동작한다.

1. **도킹 드로어 모드 (`currentTab !== 'activity'`)**:
   - **미니 바 (`#consoleDrawerBar`, 높이 `38px`)**: 상태 점 + 최근 로그 1줄 요약(`#consoleLatestPreview`) + 실패 카운트 배지(`#consoleDrawerFailPill`, 1건 이상 시 강조) + `콘솔 열기 / 접기` 토글 버튼(`#consoleDrawerToggleBtn`) + `전체 화면으로 보기` 버튼(`selectMainTab('activity')`).
   - **기본 상태는 접힘** (`#sharedViewerPanel` 숨김). `콘솔 열기` 클릭 시 미니 바 바로 아래에 `#sharedViewerPanel`(본문 높이 `220px`, 전체 약 `260px`)이 노출되며 flex 레이아웃에 의해 본문 스크롤 영역만 자연스럽게 줄어들어 버튼을 가리지 않는다.
   - 펼침/접힘 상태는 `localStorage('cp_console_open')`에 저장한다.
2. **전체 화면 모드 (`currentTab === 'activity'`)**:
   - `.workspace-column`에 `.activity-mode` 클래스를 부여해 DOM 이동 없이 CSS 전환만으로 `#consoleDrawerBar`를 숨기고, `#activityView`의 컴팩트 페이지 헤더 바로 아래에서 `#consoleDock`이 `flex: 1; min-height: 0`으로 확장되며 `#sharedViewerPanel`이 가용 높이 전체를 채운다.
   - 모든 기존 ID(`tabLogsBtn`, `tabRunsBtn`, `tabFailuresBtn`, `failureCountBadge`, `logToolbar`, `logFilterAllBtn`, `logFilterWarnBtn`, `clearLogsBtn`, `logConsole`, `jobRunsView`, `jobRunsList`, `failureView`, `failureList`)를 그대로 유지한다.

---

## 4. 5개 화면별 상세 구획

### 4.1 `동기화` (`#syncView`)
- **페이지 헤더**: 제목 `동기화` + 부제(`연동된 소스에서 NAS(Immich · Nextcloud)로 파일 이주`) + 우측 주 실행 버튼(`#globalSyncBtn`: 전체 순차 동기화 / 일시정지)
- *(진행률 스트립은 상단 `#globalProgressStrip`으로 통합되어 중복 제거)*
- **소스 카드 목록 (`#verifiedSourceList`)**:
  - 각 소스 카드: 헤더(소스명 + 연결 확인됨 칩 / 우측 액션: `스캔 + 동기화`, `스캔만`, `동기화만`) + 4열 지표(`대기 중`, `Immich 완료`, `Nextcloud 완료`, `실패 항목` + 인라인 `재시도`)
  - **Google Takeout 카드 하단 구획 (`누락 점검 · 안전 보충`)**:
    - 이전 Takeout 이력이 있을 때만 컴팩트 1줄 경고 배너 표시
    - `#chkTakeoutIgnoreMergedWinners` 체크박스 + 핵심 라벨(`순수 실물 SHA-1 대조`) + 접이식 설명(`<details>`)
    - 액션 버튼 3종(`#btnTakeoutReconcileDryRun`: `1. 누락 점검`, `#btnTakeoutReconcileExecute`: `2. 누락분 보충`, `#btnOpenTakeoutReconcileModal`: `점검 리포트`) + 결과 요약 1줄
- **하단 안내**: 다른 소스 추가 시 `연동 설정 > 데이터 소스`로 바로 이동하는 인라인 링크(`openSettingsSubtab('sources')`)

### 4.2 `보정 · 복구` (`#repairView`)
- **페이지 헤더**: 제목 `보정 · 복구` + 부제(`마이그레이션 후 중복·오류·메타데이터 이상을 안전하게 복구합니다`)
- **소구획 A · Immich 라이브러리 보정** (풀폭 `.tool-card` 2개):
  1. **중복 사진 스마트 병합 (`#duplicateMergeCard`)**:
     - 헤더: 제목 + 태그(`Immich`) + 우측 `다음 단계: 휴지통 역검증 →`(`selectMainTab('cleanup')`) 링크
     - 비공식 DB 상태 인디케이터(`#dupMergeDbIndicator`, 문제 시 `openSettingsSubtab('advanced')` 직행 링크 제공)
     - 요약 1줄 + 액션 바(`#btnMergeDupDryRun`: `1. 미리보기 (Dry-run)`, `#btnMergeDupExecute`: `2. 병합 실행`, `#btnOpenDupMergeModal`: `비교 리포트`)
     - 결과 요약 바(`#dupMergeSummaryBar`)
     - `<details class="detail-disclosure">`: RAW 보호·포맷 등급·연사/패치/프리뷰 가드 상세 기준
  2. **로딩 오류 · 위장 ZIP 라이브포토 복구**:
     - 헤더: 제목 + 태그(`Immich`)
     - 요약 1줄 + 본 액션 바(`#btnRepairBrokenDryRun`: `1. 오류 진단 (Dry-run)`, `#btnRepairBrokenExecute`: `2. 복구 및 중복 정리`)
     - 구분선 하단 보조 행(**휴지통 `.MOV` 선별 복원**): 1줄 설명 + `#btnRestoreTrashedMovDryRun`(`미리보기`) + `#btnRestoreTrashedMovExecute`(`일괄 복원`)
     - `<details class="detail-disclosure">`: ZIP 위장 추출 및 `broken-assets` 격리 기준
- **소구획 B · Nextcloud · 앨범 이동 보정**:
  - **소구획 헤더 우측**: `#btnRepairAll` (`라이브포토 복구 + 앨범 이동 일괄 실행`) — 실제 실행 대상(`anomalies` + `album_to_nextcloud`)과 정확한 위치·라벨 일치
  - `.tool-grid-2` 2열 카드:
    3. **Nextcloud 라이브포토(.zip) · (null) 복구**: 감지 건수 KPI(`#repairAnomalyCount`) + 요약 1줄 + `#btnRepairAnomalies`(`복구 실행`)
    4. **Immich 앨범 → Nextcloud 핀포인트 이동**: 앨범명 입력(`#repairAlbumInput`) + `#btnStageGdriveAlbum`(`1. 앨범에 담기 (N건)`) + `#btnRepairAlbum`(`2. Nextcloud로 이동`) + 1줄 절차 안내

### 4.3 `정리 · 삭제` (`#cleanupView`)
- **페이지 헤더**: 제목 `정리 · 삭제` + 부제(`공간 회수 및 삭제 작업 전용 구획 — 모든 작업은 Dry-run 사전 확인 후 실행할 수 있습니다`) + 실행 중 `#cleanupStopBtn`(`일시정지`)
- *(중복 진행률 박스는 제거하고 상단 `#globalProgressStrip` 사용)*
- **구획 A · 원격 클라우드 휴지통 이동** (`복구 가능 · 휴지통` 배지):
  - 구획 헤더 우측에 `#chkIncludeTargetDeleted` (`타겟에서 이미 삭제한 항목도 함께 정리`) 배치
  - `#verifiedCleanupList`: 연결된 클라우드 소스(MYBOX) 카드 (`1. 삭제 미리보기`, `2. 재검증 후 휴지통 이동` + 2열 지표). 미연결 시 `연동 설정 > 데이터 소스` 이동 안내
- **구획 B · Immich 휴지통 중복 패자 역검증 · 영구 삭제 (`#trashAuditCard`)** (`주의 · 영구 삭제` 배지 + 좌측 `3px solid var(--err)` 위험 액센트 보더):
  - 요약 1줄 + 액션 바(`#btnAuditTrashDryRun`: `1. 역검증 스캔 (Dry-run)`, `#btnAuditTrashExecute`: `2. 중복 확인됨 일괄 영구 삭제`, `#btnOpenTrashAuditModal`: `비교 리포트`)
  - 결과 요약 바(`#trashAuditSummaryBar`) + `<details class="detail-disclosure">`(엄격 시각 기준·동영상 제외·복원 안내)
  - Immich 미연결 시 비활성 및 안내 문구 표시
- **구획 C · Google Takeout 로컬 ZIP 보관 현황** (`로컬 파일` 배지):
  - 현재 인식된 ZIP 개수·총 용량(`#cleanupTakeoutSummary`) + 자동 삭제 설정 상태(`#cleanupTakeoutAutoStatus`)
  - 우측 액션: `ZIP 전체 수동 정리`(`#btnCleanupTakeoutZipsShortcut`, `cleanupTakeoutArchives()` 호출) + `ZIP 관리 열기`(`openSettingsSubtab('sources')`)

### 4.4 `활동 · 로그` (`#activityView`)
- **페이지 헤더**: 제목 `활동 · 로그` + 부제(`실시간 이벤트 스트림, 과거 작업 실행 이력 및 실패 항목을 확인합니다`)
- 헤더 바로 아래에서 `#consoleDock`이 전체 화면 모드로 확장된다.

### 4.5 `연동 설정` (`#settingsView`)
- **페이지 헤더**: 제목 `연동 설정` + 우측 `설정된 항목 일괄 연결 확인`(`verifyAllConnections()`)
- **연동 준비 상태 배너 (`.readiness-banner`)**: `#readinessHeadline`, `#readinessSubline` + 현재 단계에 맞는 **다음 단계 서브탭 바로가기 버튼**(`#readinessNextStepBtn`: 타겟 미완료 시 `타겟 스토리지로 이동`, 타겟 완료 & 소스 미완료 시 `데이터 소스로 이동`)
- **내부 서브탭 바 (`.subtab-nav`)**: `localStorage('cp_settings_subtab')`에 마지막 선택 유지
  1. **`타겟 스토리지`** (`#settingsSubtabTargets`, 상태 점 `#subtabDotTargets`):
     - `Immich (사진·영상 스토리지)` 카드 (`필수 타겟`) — URL, API Key, 저장 및 연결 확인 + 카드 하단 1줄 크로스링크(`아이폰 파일명 DB 직접 흡수(비공식)는 [고급 · 엔진] 탭에서 설정 →`)
     - `Nextcloud (문서·일반 파일 스토리지)` 카드 (`선택 타겟`) — 사용함 토글, 4개 필드, 저장 및 연결 확인
  2. **`데이터 소스`** (`#settingsSubtabSources`, 상태 점 `#subtabDotSources`):
     - `네이버 MYBOX` 카드 (`원격 클라우드`) — PAT, API Base URL, 저장 및 연결 확인
     - `Google 포토 · 드라이브 (Google Takeout)` 카드 (`일회성 ZIP 이주`) — 1줄 요약 + `<details>` 내보내기 가이드, 드롭존(`#zipDropzone`), 보관 경로(`#cfgTakeoutDir`), 경고(`#takeoutWarningsBox`), 아카이브 목록(`#takeoutArchiveList` + `#btnCleanupTakeoutZips`), 자동 삭제 체크박스(`#cfgTakeoutAutoDelete`), 저장 및 확인
  3. **`고급 · 엔진`** (`#settingsSubtabAdvanced`, 상태 점 `#subtabDotAdvanced`):
     - `파이프라인 실행 엔진` 카드 (`동시성 · API 제한 · 자동 스케줄`) — `#cfgConcurrency`, `#cfgRateLimitRps`, `#cfgSyncInterval`, 옵션 저장
     - `Immich 아이폰 파일명 DB 직접 흡수` 카드 (`비공식 · 실험적`) — 독립 카드. `#cfgEnableImmichDbRename`, `#badgeImmichDb`, 경고 배너, `#cfgImmichDbUrl`, `#immichDbTargetHint`, `#btnClearImmichDbUrl`, `#immichDbDisabledNote`, `#connMsgImmichDb`, `#saveImmichDbBtn` 모두 유지

---

## 5. 모달, 상호작용 및 테스트 호환성

### 5.1 모달 4종
- `#deleteModal`, `#dupMergeModal`, `#trashAuditModal`, `#takeoutReconcileModal`의 HTML 구조·ID·JS 로직은 모두 보존한다.
- `#dupMergeModal`의 `연동 설정으로 이동` 버튼은 `closeDupMergeModal(); openSettingsSubtab('advanced');`로 연결해 비공식 DB 설정으로 직행한다.
- 모달 백드롭 `z-index: 200`으로 사이드바·콘솔 도크 위로 안정적으로 오버레이된다.

### 5.2 기존 테스트 및 추가 검증 계획
- **기존 테스트 100% 통과**: `tests/web_api_test.rs`의 모든 DOM ID·문자열 단언(`assert_ui_3_tab_console_and_constraints` 포함, 이모지 및 `linear-gradient(` 금지 규칙)을 유지한다.
- **신규 UI 구조 검증 테스트 추가** (`tests/web_api_test.rs`):
  - 5개 메인 네비게이션(`navTabSync`, `navTabRepair`, `navTabCleanup`, `navTabActivity`, `navTabSettings`) 및 대응 뷰(`syncView`, `repairView`, `cleanupView`, `activityView`, `settingsView`) 존재 확인
  - 전역 실행 스트립(`globalProgressStrip`), 설정 3서브탭(`settingsSubtabTargets`, `settingsSubtabSources`, `settingsSubtabAdvanced`), 콘솔 도크(`consoleDock`, `consoleDrawerBar`, `consoleDrawerToggleBtn`) 존재 확인
  - DOM 배치 검증: `#duplicateMergeCard`가 `#repairView` 내부에, `#trashAuditCard`가 `#cleanupView` 내부에, `#cfgEnableImmichDbRename`이 `#settingsPanelAdvanced` 내부에, `#sampleLimitSelect`가 사이드바(`#sidebarJobControls`) 내부에 위치하는지 확인
- **브라우저 시각/인터랙션 검증**: 로컬 서버 실행 후 데스크톱/모바일 뷰포트, 다크/라이트 테마, 5개 메뉴 전환, 설정 3서브탭 전환, 하단 콘솔 드로어 열기/닫기 및 `활동 · 로그` 전체화면 전환을 직접 확인한다.
