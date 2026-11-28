# Google Takeout 재처리 · 안전성 · 메타데이터 개선 구현 계획

> **For agentic workers:** Execute task-by-task using TDD (red → green → refactor) and verify with `cargo test` and `cargo clippy --all-targets -- -D warnings`.

**Goal:** Google Takeout 재업로드·재처리 시 무검증 스킵·ZIP 오삭제·중복 부활·휴지통 오판·Sidecar 매칭 누락·Drive JSON 유실·업로드 손상 문제를 전면 보완한다.

**Architecture:** 기존 일반 동기화 파이프라인을 해치지 않도록 `src/takeout_reconcile.rs`에 Takeout 전용 안전 재검증/누락 보충 엔진을 분리하고, `src/sources/takeout.rs`(파싱·Sidecar·필터·진단), `src/targets/immich.rs`(휴지통 O(1) 분리), `src/db.rs`·`src/config.rs`·`src/pipeline.rs`(ZIP 자동삭제 옵션화·스케줄러 격리), `src/web.rs`·`src/ui.html`(업로드 검증·진행률·ZIP 관리·Reconcile UI)를 단계적으로 보강한다.

**Tech Stack:** Rust (`tokio`, `axum`, `sea-orm`, `reqwest`, `zip`, `sha1`, `chrono`, `serde`), Vanilla HTML/JS (`src/ui.html`), `wiremock` integration tests.

## Global Constraints
- 기존 uncommitted `duplicate_merge` 작업 변경사항을 절대 훼손하지 않는다.
- `AppConfig.takeout_auto_delete_zips` 기본값은 `false`이며 `settings.json`에 영속화한다.
- Immich 휴지통 자산은 절대 `Present`로 오판하거나 자동 복원하지 않는다.
- 모든 새 UI 문자열은 `escapeHtml`로 이스케이프하고, 이모지/그라디언트 금지 규칙(기존 테스트 준수)을 지킨다.

---

### Task 1: Takeout 파서 · Sidecar 매칭 · 필터링 · 안전성 강화 (`src/sources/takeout.rs`, `src/sources/mod.rs`)
- **Files:** `src/sources/mod.rs`, `src/sources/takeout.rs`
- **Produces:**
  - `SidecarAssetMetadata` (`latitude`, `longitude`, `description`, `is_favorite`) on `DownloadedSourceFile`
  - `is_takeout_photos_entry`, `is_takeout_photos_trash_or_failed`, Drive `.json` 보존
  - `TakeoutSidecarInfo` 매칭: 46자 절단 + `(1)` 접미사 이동 + `-edited`/`-수정됨`/`-편집됨` + `title` 교차 검증 + `timestamp <= 315_619_200` 폴백
  - `bounded_temp_filename` (≤ 200 bytes), `validate_zip_file`, `inspect_takeout_archive_warnings`, `compute_zip_signatures`, `ZipSignatureDto`
- **TDD:** 단위 테스트 먼저 작성(실패 확인) → 구현 → `cargo test sources::takeout` 통과.

### Task 2: Immich 휴지통 O(1) 분리 검증 & DB/Config/Pipeline 안전화
- **Files:** `src/targets/immich.rs`, `src/db.rs`, `src/config.rs`, `src/pipeline.rs`, `tests/db_test.rs`, `tests/pipeline_integration_test.rs`
- **Produces:**
  - `ImmichTarget::fetch_trashed_asset_index()` + `inspect_exists_batch` 휴지통 분리(`TrashedOnTarget`) + `apply_sidecar_metadata_if_missing()`
  - `CheckpointDB::get_all_files_for_source`, `upsert_reconciled_file`, Nextcloud 전용 `disambiguate_filename`
  - `AppConfig.takeout_auto_delete_zips` (default `false`), `takeout_reconcile_report_path()`
  - `cleanup_takeout_archives_after_sync`의 `takeout_auto_delete_zips` & `!uploaded.is_empty()` 가드 + 신규 업로드 시 Sidecar 메타데이터 비파괴 반영
  - `spawn_auto_sync_scheduler`에서 `takeout` 제외
- **TDD:** 단위/통합 테스트 추가 → 실패 확인 → 구현 → 통과.

### Task 3: Takeout 재검증 · 누락 보충 엔진 (`src/takeout_reconcile.rs`, `src/lib.rs`, `src/state.rs`, `src/main.rs`)
- **Files:** `src/takeout_reconcile.rs` (신규), `src/lib.rs`, `src/state.rs`, `src/main.rs`
- **Produces:**
  - `TakeoutReconcileSummary`, `TakeoutReconcileVerdict`, `TakeoutReconcileResolution`, `TakeoutReconcileEntry`, `TakeoutReconcileReport`
  - `load_takeout_reconcile_report`, `save_takeout_reconcile_report`
  - `run_takeout_reconcile_with_limit(state, config, dry_run, limit)`:
    - ZIP별 1회 오픈 순차 스트리밍 SHA-1, 앨범 복사본 동일 SHA-1 사전 중복제거
    - `fetch_trashed_asset_index` + 500건 배치 `check_bulk_hashes` + `accept` 중 DB `remote_target_id` 승자 생존 확인
    - Nextcloud 재분류 이력 보존 및 존재 확인
    - 2단계(`dry_run: false`) 실행 시 ZIP 시그니처 일치하면 저장 리포트 누락 목록만 즉시 추출·업로드
  - `execute_single_takeout_trash_restore(state, asset_id)`
- **TDD:** 통합 테스트(`tests/pipeline_integration_test.rs`) 작성 → 구현 → 통과.

### Task 4: 업로드 무결성 · ZIP 관리 · Reconcile API (`src/web.rs`, `tests/web_api_test.rs`)
- **Files:** `src/web.rs`, `tests/web_api_test.rs`
- **Produces:**
  - `POST /api/takeout/upload` `Idle` 잠금(`409`) + `validate_zip_file` 무결성 검증(`400`)
  - `POST /api/takeout/fetch-url` 완료 후 `validate_zip_file` 검증
  - `DELETE /api/takeout/archives/:filename` + `POST /api/takeout/cleanup`
  - `RepairMode::TakeoutReconcile` (`takeout_reconcile`), `GET /api/takeout/reconcile-report`, `POST /api/takeout/reconcile-restore`
  - `GET /api/status`의 `takeout_info` 확장 (`warnings`, `auto_delete_zips`, `reconcile_summary`, `reconcile_generated_at`)
- **TDD:** `tests/web_api_test.rs`에 API 테스트 추가 → 구현 → 통과.

### Task 5: 웹 대시보드 UI 개선 (`src/ui.html`, `tests/web_api_test.rs`)
- **Files:** `src/ui.html`, `tests/web_api_test.rs`
- **Produces:**
  - 설정 탭 Takeout 카드: XHR 업로드 진행률(%), 분할 누락 경고 배너, ZIP 개별 `[삭제]`, `[ZIP 전체 수동 정리]`, `[동기화 완료 시 ZIP 자동 삭제]` 체크박스
  - 동기화 탭 Takeout 카드: 기존 이력 안내 배너, `[1단계: 누락 점검 (Dry-Run)]`, `[2단계: 누락분만 안전 보충]`, `[점검 리포트 열기]`, 요약 바
  - Takeout 점검 리포트 모달(`#takeoutReconcileModal`): 필터 탭 + 휴지통 항목 썸네일/링크/단건 `[사진첩으로 복원]` 버튼.

### Task 6: 전체 테스트 · Clippy 검증
- `cargo test` 및 `cargo clippy --all-targets -- -D warnings` 실행 후 모든 경고/오류 0건 확인.
