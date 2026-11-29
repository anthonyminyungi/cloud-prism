# Cloud Prism 웹 UI 워크스페이스 재정비 설계서

- **작성일**: 2026-11-30
- **대상 파일**: `src/ui.html`, `tests/web_api_test.rs`
- **비변경 범위**: `src/web.rs` 및 백엔드 API 계약 전체 (기존 엔드포인트·페이로드 그대로 사용)
- **목표**: 기능이 점진적으로 추가되며 과밀해진 단일 컬럼 3탭 UI를 **좌측 사이드바 기반 5메뉴 워크스페이스 + 하단 접이식 콘솔 드로어**로 재정비한다. 기존 기능을 100% 유지하면서 구획 경계와 위험도를 명확히 분리하고, 텍스트 밀도를 정돈해 심미적 깔끔함과 작업 효율을 동시에 확보한다.

---

## 1. 문제 진단 및 설계 원칙

### 1.1 현재 구조의 문제
1. **`동기화` 탭 과밀**: 소스별 동기화 카드, Takeout 누락 점검·보충, 사후 보정·복구·중복 병합·휴지통 영구 삭제(1~5번)가 한 화면에 세로로 누적되어 기능 경계가 모호함.
2. **텍스트·컴포넌트 혼재**: KPI 숫자용 `.s-metric` 박스에 입력 폼, 다수 버튼, 4~5줄 기술 설명이 함께 들어가 스캔 속도가 저하됨.
3. **설정 화면 비대화**: `Immich` 기본 연동 카드 하단에 비공식 DB 파일명 흡수가 결합되어 있고, 타겟·소스·ZIP 관리·엔진 옵션이 한 스크롤에 펼쳐져 있음.
4. **콘솔 상시 점유**: 하단 3탭 콘솔(`실시간 로그 / 작업 이력 / 실패 항목`)이 설정 화면 포함 모든 페이지 하단을 고정 점유함.

### 1.2 핵심 설계 원칙
- **목적·위험도 기준 구획 분리**: 일반 이주(`동기화`), 비파괴 보정(`보정 · 복구`), 파괴적·공간 회수(`정리 · 삭제`), 모니터링(`활동 · 로그`), 구성(`연동 설정`)의 5개 메뉴로 역할을 명확히 분리한다.
- **기존 미니멀 디자인 언어 계승**: Linear/Vercel 톤 유지 — 무채색 단색 표면, `1px solid` 보더, 다크/라이트 테마(`html[data-theme]`), 수치/경로 고정폭(`tabular-nums`), **이모지 및 `linear-gradient(` 완전 금지**.
- **점진적 공개(Progressive Disclosure)**: 각 도구는 핵심 1줄 요약과 표준화된 액션 버튼만 전면 노출하고, 가드 조건·상세 알고리즘·내보내기 가이드는 `<details>` 접이식으로 수납한다.
- **단일 콘솔 이중 모드**: `#sharedViewerPanel` DOM을 복제하지 않고, 일반 작업 페이지에서는 하단 접이식 드로어로, `활동 · 로그` 페이지에서는 전체 높이 본문 뷰로 전환한다.
- **100% 기능·테스트 호환**: 기존 DOM ID·JS 핸들러·모달 동작·백엔드 API 호출을 유지한다.

---

## 2. 전체 앱 셸 및 네비게이션 구조

### 2.1 2단 워크스페이스 셸 (`#appShell`)
- **좌측 고정 사이드바 (`width: 236px`, `--surface`, 우측 `1px solid var(--border)`)**:
  - **상단 브랜드 바**: `Cloud Prism` 워드마크 + 테마 전환 버튼(`#themeToggleBtn`)
  - **네비게이션 그룹 1 (`워크플로우`)**:
    - `동기화` (`#navTabSync`, 배지 `#navSyncBadge`)
    - `보정 · 복구` (`#navTabRepair`, 배지 `#navRepairBadge`)
    - `정리 · 삭제` (`#navTabCleanup`, 배지 `#navCleanupBadge`)
  - **네비게이션 그룹 2 (`시스템`)**:
    - `활동 · 로그` (`#navTabActivity`, 배지 `#navActivityBadge` — 실패 항목 수)
    - `연동 설정` (`#navTabSettings`, 배지 `#navSettingsBadge` — 준비/미설정 상태 점)
  - **하단 전역 실행 위젯 (`#sidebarJobWidget`)**:
    - 상태 배지 (`#jobStatusBadge`, `#jobStatusDot`, `#jobStatusText`)
    - 현재 작업 1줄 요약 (`#sidebarJobTask`) + 진행률 바(`3px`) + 수치(`#sidebarJobMeta`)
    - 실행 중(`state !== 'idle'`)일 때만 표시되는 즉시 `일시정지` 버튼(`#sidebarStopBtn`, `stopJob()`)
- **우측 메인 컬럼 (`flex: 1; min-width: 0; display: flex; flex-direction: column; min-height: 100vh`)**:
  - **메인 스크롤 영역 (`.workspace-main`)**: 내부 컨텐츠 `max-width: 1120px`, 넉넉한 패딩(`28px 32px`), 하단 콘솔 바를 가리지 않도록 하단 여백 확보
  - **하단 고정 콘솔 드로어 / 전체 콘솔 영역 (`#consoleDock`)**: `#sharedViewerPanel`을 포함

### 2.2 반응형 대응 (`max-width: 960px`)
- 사이드바가 상단 헤더(`Cloud Prism` + 전역 상태 배지 + 테마 토글) + 가로 스크롤 네비게이션 바로 전환된다.
- 2열 그리드 카드(`.tool-grid-2`, `.form-grid`, `.source-metrics`)가 1열 또는 2열로 자동 축소된다.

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

1. **드로어 모드 (`currentTab !== 'activity'`)**:
   - 우측 메인 하단에 고정(`position: sticky; bottom: 0; z-index: 40`).
   - **접힘 상태(기본값)**: `40px` 높이의 컴팩트 미니 바(`#consoleDrawerBar`)만 표시 — 상태 점 + 최근 로그 1줄 요약(`#consoleLatestPreview`) + 실패 카운트 배지 + `콘솔 열기` 토글 버튼(`#consoleDrawerToggleBtn`) + `전체 화면` 버튼(`selectMainTab('activity')`).
   - **펼침 상태**: 미니 바 아래에 기존 `#sharedViewerPanel`(`height: 300px`)이 노출되어 `실시간 로그` / `작업 이력` / `실패 항목` 3탭을 즉시 조작 가능.
   - 펼침/접힘 상태는 `localStorage('cp_console_open')`에 저장한다.
2. **전체 화면 모드 (`currentTab === 'activity'`)**:
   - `#consoleDock`은 `.workspace-column` 내에서 `.workspace-views` 바로 아래에 위치한다.
   - `currentTab === 'activity'`일 때 `.workspace-column`에 `.activity-mode` 클래스를 부여해 DOM 이동 없이 CSS 전환만으로 `#consoleDrawerBar`를 숨기고, `#activityView`의 페이지 헤더 아래에서 `#consoleDock`이 일반 플로우(`position: static`, `max-width: 1120px`, `flex: 1`)로 전환되며 `#sharedViewerPanel`이 `min-height: 460px; height: calc(100vh - 180px)`로 확장된다.
   - 모든 기존 ID(`tabLogsBtn`, `tabRunsBtn`, `tabFailuresBtn`, `failureCountBadge`, `logToolbar`, `logFilterAllBtn`, `logFilterWarnBtn`, `clearLogsBtn`, `logConsole`, `jobRunsView`, `jobRunsList`, `failureView`, `failureList`)를 그대로 유지한다.

---

## 4. 5개 화면별 상세 구획

### 4.1 `동기화` (`#syncView`)
- **페이지 헤더**: 제목 `동기화` + 부제(`연동된 소스에서 NAS(Immich · Nextcloud)로 파일 이주`) + 우측 툴바(`#sampleLimitSelect`, `#globalSyncBtn`)
- **진행률 스트립 (`.control-panel`)**: `#currentFileLabel`, `#progressMeta`, `#progressBar`
- **소스 카드 목록 (`#verifiedSourceList`)**:
  - 기존 소스 카드 구조(헤더 + 4열 지표: 대기 중 / Immich 완료 / Nextcloud 완료 / 실패 항목+재시도)를 깔끔한 여백과 타이포그래피로 정돈
  - **Google Takeout 카드 하단 구획 (`누락 점검 · 안전 보충`)**:
    - 이전 Takeout 이력이 있을 때만 컴팩트 1줄 경고 배너 표시
    - `#chkTakeoutIgnoreMergedWinners` 체크박스 + 핵심 라벨 (`순수 실물 SHA-1 대조`) + 접이식 도움말
    - 액션 버튼 3종(`#btnTakeoutReconcileDryRun`: `1. 누락 점검`, `#btnTakeoutReconcileExecute`: `2. 누락분 보충`, `#btnOpenTakeoutReconcileModal`: `점검 리포트`) + 결과 요약 1줄
- **하단 안내**: 다른 소스 추가 시 `연동 설정`으로 이동하는 인라인 링크

### 4.2 `보정 · 복구` (`#repairView`)
- **페이지 헤더**: 제목 `보정 · 복구` + 부제(`마이그레이션 후 중복·오류·메타데이터 이상을 안전하게 복구합니다`) + 우측 `1·2번 일괄 보정` (`#btnRepairAll`)
- **소구획 A · Immich 라이브러리 보정** (풀폭 `.tool-card` 2개):
  1. **중복 사진 스마트 병합 (`#duplicateMergeCard`)**:
     - 헤더: 제목 + 태그(`Immich`) + 우측 상태 인디케이터(`#dupMergeDbIndicator`, 클릭/안내 링크 시 `openSettingsSubtab('advanced')`로 바로 이동)
     - 요약 1줄 + 액션 바(`#btnMergeDupDryRun`: `1. 미리보기 (Dry-run)`, `#btnMergeDupExecute`: `2. 병합 실행`, `#btnOpenDupMergeModal`: `비교 리포트`)
     - 결과 요약 바(`#dupMergeSummaryBar`)
     - `<details class="detail-disclosure">`: RAW 보호·포맷 등급·연사/패치/프리뷰 가드 등 상세 기준
  2. **로딩 오류 · 위장 ZIP 라이브포토 복구**:
     - 헤더: 제목 + 태그(`Immich`)
     - 요약 1줄 + 본 액션 바(`#btnRepairBrokenDryRun`: `1. 오류 진단 (Dry-run)`, `#btnRepairBrokenExecute`: `2. 복구 및 중복 정리`)
     - 구분선 하단 보조 행(**휴지통 `.MOV` 선별 복원**): 1줄 설명 + `#btnRestoreTrashedMovDryRun`(`미리보기`) + `#btnRestoreTrashedMovExecute`(`일괄 복원`)
     - `<details class="detail-disclosure">`: ZIP 위장 추출 및 `broken-assets` 격리 기준
- **소구획 B · Nextcloud · 앨범 이동 보정** (`.tool-grid-2` 2열 카드):
  3. **Nextcloud 라이브포토(.zip) · (null) 복구**:
     - 헤더: 제목 + 태그(`Nextcloud`)
     - 감지 건수 KPI(`#repairAnomalyCount`) + 요약 1줄 + `#btnRepairAnomalies`(`복구 실행`)
  4. **Immich 앨범 → Nextcloud 핀포인트 이동**:
     - 헤더: 제목 + 태그(`Immich → Nextcloud`)
     - 앨범명 입력(`#repairAlbumInput`) + `#btnStageGdriveAlbum`(`1. 앨범에 담기 (N건)`) + `#btnRepairAlbum`(`2. Nextcloud로 이동`)
     - 1줄 사용 절차 안내

### 4.3 `정리 · 삭제` (`#cleanupView`)
- **페이지 헤더**: 제목 `정리 · 삭제` + 부제(`공간 회수 및 삭제 작업 전용 구획 — 모든 작업은 Dry-run 사전 확인을 지원합니다`) + 실행 중 `#cleanupStopBtn`(`일시정지`)
- **진행률 스트립**: `#cleanupTaskLabel`, `#cleanupProgressMeta`, `#cleanupProgressBar` (실행 중이거나 정리 작업 시 표시)
- **구획 A · 원격 클라우드 휴지통 이동** (`복구 가능 · 휴지통` 배지):
  - 구획 헤더 우측에 `#chkIncludeTargetDeleted` (`타겟에서 이미 삭제한 항목도 함께 정리`) 배치
  - `#verifiedCleanupList`: 연결된 클라우드 소스(MYBOX) 카드 (`1. 삭제 미리보기`, `2. 재검증 후 휴지통 이동` + 2열 지표). 미연결 시 `연동 설정 > 데이터 소스` 이동 안내
- **구획 B · Immich 휴지통 중복 패자 역검증 · 영구 삭제 (`#trashAuditCard`)** (`주의 · 영구 삭제` 배지):
  - 요약 1줄 + 액션 바(`#btnAuditTrashDryRun`: `1. 역검증 스캔 (Dry-run)`, `#btnAuditTrashExecute`: `2. 중복 확인됨 일괄 영구 삭제`, `#btnOpenTrashAuditModal`: `비교 리포트`)
  - 결과 요약 바(`#trashAuditSummaryBar`) + `<details class="detail-disclosure">`(엄격 시각 기준·동영상 제외·복원 안내)
  - Immich 미연결 시 비활성 및 안내 문구 표시
- **구획 C · Google Takeout 로컬 ZIP 보관 현황** (`로컬 파일` 배지):
  - 현재 인식된 ZIP 개수·총 용량(`#cleanupTakeoutSummary`) + 자동 삭제 설정 상태(`#cleanupTakeoutAutoStatus`)
  - 우측 액션: `ZIP 전체 수동 정리`(`#btnCleanupTakeoutZipsShortcut`, 기존 `cleanupTakeoutArchives()` 호출) + `ZIP 관리 열기`(`openSettingsSubtab('sources')`)

### 4.4 `활동 · 로그` (`#activityView`)
- **페이지 헤더**: 제목 `활동 · 로그` + 부제(`실시간 이벤트 스트림, 과거 작업 실행 이력 및 실패 항목을 확인합니다`)
- 본문 전체 영역에 `#sharedViewerPanel`이 확장 배치된다.

### 4.5 `연동 설정` (`#settingsView`)
- **페이지 헤더**: 제목 `연동 설정` + 우측 `설정된 항목 일괄 연결 확인`(`verifyAllConnections()`)
- **연동 준비 상태 배너 (`.readiness-banner`)**: `#readinessHeadline`, `#readinessSubline`
- **내부 서브탭 바 (`.subtab-nav`)**: `localStorage('cp_settings_subtab')`에 마지막 선택 유지
  1. **`타겟 스토리지`** (`data-subtab="targets"`, 상태 점 `#subtabDotTargets`):
     - `Immich (사진·영상 스토리지)` 카드 (`필수 타겟`) — URL, API Key, 저장 및 연결 확인 (비공식 DB 섹션 제거하여 깔끔히 독립)
     - `Nextcloud (문서·일반 파일 스토리지)` 카드 (`선택 타겟`) — 사용함 토글, 4개 필드, 저장 및 연결 확인
  2. **`데이터 소스`** (`data-subtab="sources"`, 상태 점 `#subtabDotSources`):
     - `네이버 MYBOX` 카드 (`원격 클라우드`) — PAT, API Base URL, 저장 및 연결 확인
     - `Google 포토 · 드라이브 (Google Takeout)` 카드 (`일회성 ZIP 이주`) — 1줄 안내 + `<details>` 내보내기 가이드, 드롭존(`#zipDropzone`), 보관 경로(`#cfgTakeoutDir`), 경고(`#takeoutWarningsBox`), 아카이브 목록(`#takeoutArchiveList` + `#btnCleanupTakeoutZips`), 자동 삭제 체크박스(`#cfgTakeoutAutoDelete`), 저장 및 확인
  3. **`고급 · 엔진`** (`data-subtab="advanced"`, 상태 점 `#subtabDotAdvanced`):
     - `파이프라인 실행 엔진` 카드 (`동시성 · API 제한 · 자동 스케줄`) — `#cfgConcurrency`, `#cfgRateLimitRps`, `#cfgSyncInterval`, 옵션 저장
     - `Immich 아이폰 파일명 DB 직접 흡수` 카드 (`비공식 · 실험적`) — 기존 Immich 카드에서 완전히 분리된 독립 카드. `#cfgEnableImmichDbRename`, `#badgeImmichDb`, 경고 배너, `#cfgImmichDbUrl`, `#immichDbTargetHint`, `#btnClearImmichDbUrl`, `#immichDbDisabledNote`, `#connMsgImmichDb`, `#saveImmichDbBtn` 모두 그대로 유지

---

## 5. 모달, 상호작용 및 테스트 호환성

### 5.1 모달 4종
- `#deleteModal`, `#dupMergeModal`, `#trashAuditModal`, `#takeoutReconcileModal`의 HTML 구조·ID·JS 로직은 모두 보존한다.
- 모달 백드롭의 `z-index`를 `100` 이상으로 유지해 사이드바(`z-index: 30`) 및 하단 콘솔 드로어(`z-index: 40`) 위로 정상 오버레이되도록 보장한다.

### 5.2 기존 테스트 및 추가 검증 계획
- **기존 테스트 100% 통과**: `tests/web_api_test.rs`의 모든 DOM ID·문자열 단언(`assert_ui_3_tab_console_and_constraints` 포함, 이모지 및 `linear-gradient(` 금지 규칙)을 깨지 않고 유지한다.
- **신규 UI 구조 검증 테스트 추가** (`tests/web_api_test.rs`):
  - 5개 메인 네비게이션(`navTabSync`, `navTabRepair`, `navTabCleanup`, `navTabActivity`, `navTabSettings`) 및 대응 뷰(`syncView`, `repairView`, `cleanupView`, `activityView`, `settingsView`) 존재 확인
  - 설정 3서브탭(`settingsSubtabTargets`, `settingsSubtabSources`, `settingsSubtabAdvanced`) 및 콘솔 드로어(`consoleDrawerBar`, `consoleDrawerToggleBtn`) 존재 확인
  - `#duplicateMergeCard`가 `#repairView` 내부에, `#trashAuditCard`가 `#cleanupView` 내부에, `#cfgEnableImmichDbRename`이 고급 설정 구획에 올바르게 배치되었는지 위치 검증
- **브라우저 시각/인터랙션 검증**: 로컬 서버 실행 후 데스크톱/모바일 뷰포트, 다크/라이트 테마, 5개 메뉴 전환, 설정 3서브탭 전환, 하단 콘솔 드로어 열기/닫기 및 `활동 · 로그` 전체화면 전환을 직접 확인한다.
