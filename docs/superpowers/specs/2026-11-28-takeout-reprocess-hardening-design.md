# Google Takeout 재처리 · 안전성 · 메타데이터 전면 개선 설계서

- **작성일**: 2026-11-28
- **대상 모듈**: `src/sources/takeout.rs`, `src/sources/mod.rs`, `src/takeout_reconcile.rs` (신규), `src/targets/immich.rs`, `src/db.rs`, `src/config.rs`, `src/state.rs`, `src/pipeline.rs`, `src/web.rs`, `src/ui.html`, `src/lib.rs`, `src/main.rs`
- **목표**: 이미 1차 마이그레이션과 중복제거를 완료한 상태에서 Google Takeout ZIP을 다시 업로드·재처리할 때 발생하는 **무검증 스킵·ZIP 오삭제·중복 부활·휴지통 오판·Sidecar 매칭 누락·Drive JSON 유실·업로드 손상** 문제를 근본적으로 해결한다.

---

## 1. 핵심 설계 원칙

1. **기존 `DELETED` 체크포인트 비의존 · 실제 타겟 상태 대조 (Reconcile)**
   - 재업로드·재처리 시 기존 SQLite `files.status = 'DELETED'` 상태에 속지 않고, ZIP 내 모든 유효 파일의 실제 SHA-1과 현재 Immich(활성 라이브러리 vs 휴지통) 및 Nextcloud 상태를 직접 대조한다.
2. **중복 부활 방지 (Merged Winner 생존 확인)**
   - 이전 중복 병합에서 저화질 패자(Takeout)가 삭제되고 고화질 승자(MYBOX/iCloud 등)가 활성 Immich에 살아있는 경우(`remote_target_id` 생존), 패자를 재업로드하지 않고 `covered_by_merged_winner`로 안전 스킵한다. 승자마저 사라졌다면 진짜 누락(`missing_immich`)으로 판정해 보충한다.
3. **휴지통 자산 오판 금지 · 비자동 복원**
   - `bulk-upload-check`가 휴지통 자산에 대해 `reject`를 반환하더라도 `search_trashed_assets_page`로 사전 수집한 휴지통 ID/해시 셋과 O(1) 교차 대조해 `TrashedOnTarget` / `in_immich_trash`로 분리한다.
   - 휴지통 자산은 자동 복원하지 않고 리포트에 경고·썸네일·단건 `[사진첩으로 복원]` 버튼으로 제공한다.
4. **로컬 ZIP 자동 삭제 기본 OFF · 스케줄러 격리**
   - `AppConfig.takeout_auto_delete_zips` 기본값을 `false`로 변경하고, 수동 개별/전체 정리 API와 UI를 제공한다.
   - 자동 삭제를 켜더라도 검증 대상 `uploaded.is_empty()`이면 절대 삭제하지 않는다.
   - `spawn_auto_sync_scheduler` 대상에서 `takeout`을 제외한다.
5. **YAGNI 경계**
   - Google 포토 사용자 앨범 자동 생성 및 Takeout 내 개별 `.HEIC`+`.MOV` 강제 라이브포토 결합(일반 영상 오결합 위험)은 범위에서 제외한다.

---

## 2. 모듈별 상세 설계

### 2.1 Takeout 파서 · Sidecar · 필터링 · 안전성 (`src/sources/takeout.rs`, `src/sources/mod.rs`)

1. **서비스 경로 판별 및 필터링 정교화**
   - `is_takeout_photos_entry(entry_name)`: `Takeout/` 제거 후 첫 세그먼트가 `google 포토 | google photos | photos`인 경우 `true`.
   - `is_takeout_gdrive_entry(entry_name)`: 기존 `드라이브 | drive | 내 드라이브 | my drive | google 드라이브 | google drive` 유지.
   - `is_takeout_photos_trash_or_failed(entry_name)`: Google 포토 하위 첫 폴더가 `휴지통 | trash | bin | 실패한 동영상 | failed videos`인 경우 `true` → 스캔·동기화·재처리에서 제외(카운트 기록).
   - `is_takeout_system_entry(entry_name, filename)`:
     - `__MACOSX/` 경로, `.DS_Store`, `Thumbs.db`, `._*`, `archive_browser.html`, `아카이브_브라우저.html` 제외.
     - `.json` 제외는 **Google Drive 하위(`is_takeout_gdrive_entry`)가 아닐 때만** 적용 → Google Drive 내 사용자 `.json` 파일 보존, Google 포토 sidecar 및 루트 메타 `.json`은 정상 제외.

2. **Sidecar JSON 매칭 강화 (`TakeoutSidecarInfo`)**
   - 파싱 모델 확장:
     - `title: Option<String>`
     - `photo_taken_time`, `creation_time`: `timestamp` 파싱 시 `secs > 315_619_200` (1980-01-02 초과)인 유효 타임스탬프만 채택(`"0"` 등 무효 값은 무시하고 다음 후보로 폴백).
     - `geo_data`, `geo_data_exif`: `(lat, lon)` 중 `geo_data` 우선, 없으면 `geo_data_exif` 사용. `(-90..=90, -180..=180)` 범위이면서 `(lat.abs() > 1e-6 || lon.abs() > 1e-6)`일 때만 유효 GPS로 채택.
     - `description: Option<String>` (비어있지 않을 때만).
     - `favorited: Option<bool>` (`Some(true)`일 때만).
   - 디렉터리 단위 sidecar 인덱스(`dir_sidecars: HashMap<String, Vec<(String, PathBuf)>>`)를 `TakeoutArchiveIndex`에 1회 구축.
   - 매칭 우선순위 (같은 디렉터리, 같은 ZIP 우선 → sibling ZIP 폴백):
     1. 정확 일치: `{name}.supplemental-metadata.json`, `{name}.json`, `{stem}.supplemental-metadata.json`, `{stem}.json`
     2. 중복 번호 `(N)` 위치 이동: `{base}({N}).{ext}` → `{base}.{ext}.supplemental-metadata({N}).json`, `{base}.{ext}({N}).json`, `{base}.supplemental-metadata({N}).json`, `{base}({N}).json`
     3. 46자 절단(truncation): 동일 디렉터리 내 `.json` 파일 중 `(N)` 접미사가 일치하고, 접두사가 `{name}.supplemental-metadata` 또는 `{name}`의 앞부분과 일치(길이 ≥ 35자 또는 정확 46자 절단)하는 후보를 조회하여 JSON 내 `title`이 있으면 `title` 교차 검증 후 채택.
     4. 편집본 폴백: `-edited`, `-수정됨`, `-편집됨` 접미사를 제거한 원본 파일명으로 1~3 재시도.
   - `DownloadedSourceFile`에 `sidecar_metadata: Option<SidecarAssetMetadata>` (`latitude`, `longitude`, `description`, `is_favorite`) 추가.
   - Immich 신규 업로드(`SyncResultKind::Created`) 직후 `sidecar_metadata`가 존재하면 `get_asset_detail`로 기존 EXIF 유무를 확인해 **누락된 GPS / 설명 / 즐겨찾기만 비파괴 보강** (`dateTimeOriginal`은 덮어쓰지 않아 EXIF 타임존을 보존).

3. **안전성 · 진단 · 성능**
   - 임시파일명 바이트 길이 제한(`bounded_temp_filename`, ≤ 200 bytes, 확장자 유지)으로 긴 한글 파일명 `ENAMETOOLONG` 방지.
   - `inspect_takeout_archive_warnings(archives)` 추가: 분할 ZIP 번호 패턴(`-001.zip`, `-003.zip`)에서 누락 번호(`002`)가 있으면 경고 메시지 생성.
   - `validate_zip_file(path)`: `ZipArchive::new(File::open(path)?)`로 실제 Central Directory 유효성 검증.
   - ZIP별 순차 스트리밍 해싱 헬퍼 제공: Reconcile Dry-Run에서 각 ZIP을 **단 1회만 오픈**해 64KB 버퍼로 순차 SHA-1 계산(임시파일 쓰기 0).

---

### 2.2 Immich 휴지통 분리 검증 (`src/targets/immich.rs`)

1. **`fetch_trashed_asset_index()` 추가**
   - 기존 `search_trashed_assets_page`를 `visibility: None` + `visibility: Some("archive")`로 순회해 `(trashed_ids: HashSet<String>, trashed_by_sha1: HashMap<String, ImmichDuplicateAssetDto>)`를 1~수 회 호출로 구축.
2. **`inspect_exists_batch` 버그 수정**
   - `check_bulk_hashes` 결과를 판정하기 전에 `fetch_trashed_asset_index()`를 1회 호출(통신 실패 시 보수적으로 기존 동작 폴백).
   - `check_bulk_hashes`에서 `reject(asset_id)`가 오더라도 `trashed_ids.contains(asset_id)` 또는 `trashed_by_sha1.contains_key(sha1)`이면 `VerifyStatus::Present`가 아닌 **`VerifyStatus::TrashedOnTarget`** 반환.
   - 파일 3만 건 기준 추가 API 호출은 O(휴지통 건수 / 500)회로 성능 저하 없음.

---

### 2.3 DB & 설정 안전화 (`src/db.rs`, `src/config.rs`, `src/pipeline.rs`)

1. **`src/db.rs`**:
   - `upsert_files`의 동일 `(source_type, parent_path, name)` 충돌 검사(`disambiguate_filename`)를 `f.target_type == TargetType::Nextcloud.as_str()`인 경우로 한정(Immich 자산은 폴더 경로 기반 저장이 아니므로 Google 포토와 드라이브 간 경로 겹침으로 파일명이 오염되지 않음).
   - `get_all_files_for_source(source_type)` 조회 메서드 추가(Reconcile 시 `takeout` 기존 DB 레코드 맵 1회 로드용).
   - `upsert_reconciled_file(...)` 추가: Reconcile에서 업로드/보정된 항목의 `status = UPLOADED`, `sha1_hash`, `remote_target_id`, `sync_result`, `target_type`, `size`를 안전하게 갱신.
2. **`src/config.rs`**:
   - `AppConfig` / `RuntimeConfigSummary` / `SettingsUpdateRequest`에 `#[serde(default)] pub takeout_auto_delete_zips: bool` (기본값 `false`) 추가 및 `settings.json` 영속화.
3. **`src/pipeline.rs`**:
   - `cleanup_takeout_archives_after_sync`:
     - `!self.config.takeout_auto_delete_zips`이면 자동 삭제 스킵 로그만 남기고 보존.
     - `uploaded.is_empty()`이면 절대 ZIP을 삭제하지 않도록 가드 추가.
   - `spawn_auto_sync_scheduler`: `sources` 목록에서 `"takeout"`을 명시적으로 제외.

---

### 2.4 Takeout 재처리 · 누락 보충 엔진 (`src/takeout_reconcile.rs` 신규)

1. **데이터 모델 및 영속화 (`/data/takeout_reconcile_report.json`)**
   - `TakeoutReconcileSummary`: `total_scanned`, `unique_media`, `deduped_album_copies`, `skipped_trash_folder`, `already_in_immich`, `covered_by_merged_winner`, `already_in_nextcloud`, `in_immich_trash`, `missing_immich`, `missing_nextcloud`, `uploaded_immich`, `uploaded_nextcloud`, `restored_from_trash`, `failed`
   - `TakeoutReconcileVerdict`: `missing_immich` | `missing_nextcloud` | `in_immich_trash` | `failed`
   - `TakeoutReconcileEntry`: `resource_id`, `zip_name`, `name`, `parent_path`, `size`, `sha1_hash`, `target_type`, `verdict`, `resolution` (`pending` | `uploaded` | `restored` | `failed`), `immich_asset_id: Option<String>`, `reason: String`
   - `TakeoutReconcileReport`: `generated_at`, `immich_url`, `zip_signatures: Vec<ZipSignatureDto>`, `summary`, `entries` (주의/누락/실패 항목만 저장해 경량 유지)

2. **Dry-Run (`dry_run: true`) 실행 흐름**
   1. ZIP 시그니처 수집 + `TakeoutArchiveIndex` 구축 + DB `takeout` 전체 레코드 맵 로드 + Immich `fetch_trashed_asset_index()` 호출.
   2. ZIP별 1회 오픈으로 순차 스트리밍 순회(`state.is_stopping()` 및 진행률 이벤트 발행):
      - 시스템/구글포토 휴지통 항목 스킵(`skipped_trash_folder`).
      - **대상 결정**: 기존 DB 레코드가 `target_type == "nextcloud"`이면 `Nextcloud` 보존, 아니면 `TargetRouter::classify(&filename, config.enable_nextcloud)`.
      - **Nextcloud 대상**: `NextcloudTarget::inspect_exists_batch`로 존재 확인 → 존재 시 `already_in_nextcloud`, 미존재 시 `missing_nextcloud`.
      - **Immich 대상**: ZIP 스트림에서 바로 SHA-1 계산 → **동일 SHA-1 중복 복사본(앨범 복사본 등) 사전 통합** (`deduped_album_copies` 카운트, 연도 폴더 및 sidecar 보유 항목 우선).
   3. 고유 Immich 미디어 목록을 500건 배치로 `ImmichTarget::check_bulk_hashes` 조회:
      - `reject(asset_id)` & `!trashed`: `already_in_immich` (DB `remote_target_id`/`sha1_hash` 보정).
      - `reject(asset_id)` & `trashed`: `in_immich_trash` (경고 목록에 `immich_asset_id` 포함해 기록, 자동 복원 금지).
      - `accept` (동일 SHA-1 없음):
        - 기존 DB 레코드(또는 같은 그룹의 중복 경로 중 하나)에 유효한 Immich `remote_target_id`가 있으면 `GET /api/assets/{winner_id}` 조회(동시성 8, ID 캐시):
          - `Present` (`!is_trashed`) → `covered_by_merged_winner` (스킵, 중복 부활 방지!).
          - `TrashedOnTarget` → `in_immich_trash` (경고 목록 기록).
          - `MissingOnTarget` → `missing_immich` (진짜 누락!).
        - DB 매핑 없음 → `missing_immich`.
   4. `TakeoutReconcileReport`를 메모리(`AppState.takeout_reconcile_report`) 및 디스크(`/data/takeout_reconcile_report.json`)에 원자적 저장.

3. **안전 보충 실행 (`dry_run: false`) 실행 흐름**
   - 저장된 리포트가 있고 현재 `zip_signatures`가 리포트와 일치하며 `limit` 미지정이면 **250GB 재해싱 없이** 리포트의 `resolution == pending && verdict in (missing_immich, missing_nextcloud)` 항목만 바로 추출·업로드한다.
   - 리포트가 없거나 ZIP이 변경되었으면 먼저 Dry-Run 스캔을 수행한 뒤 누락 항목을 업로드한다.
   - 업로드 성공 시 DB 반영(`upsert_reconciled_file`) + Immich 신규 자산 Sidecar 메타데이터(GPS/설명/즐겨찾기) 비파괴 보강 + 리포트 `resolution = uploaded` 및 `summary` 실시간 갱신.

4. **휴지통 단건 복원 (`POST /api/takeout/reconcile-restore`)**
   - `JobState::Idle` 및 `trash_action_lock` 잠금 하에 `ImmichTarget::restore_trashed_assets(&[asset_id])` 호출 후 리포트 해당 항목 `resolution = restored` 및 `summary.restored_from_trash += 1` 갱신.

---

### 2.5 API 및 웹 UI (`src/web.rs`, `src/ui.html`)

1. **API 변경 및 추가 (`src/web.rs`)**
   - `POST /api/takeout/upload`: `JobState::Idle` 체크(`409 Conflict`) + `.part` 쓰기 완료 후 `validate_zip_file` 검증 실패 시 `.part` 삭제 및 `400 Bad Request`.
   - `POST /api/takeout/fetch-url`: 다운로드 완료 후 동일하게 `validate_zip_file` 무결성 검증.
   - `DELETE /api/takeout/archives/:filename`: 경로 탈출 차단 + `Idle` 체크 + 개별 ZIP 삭제.
   - `POST /api/takeout/cleanup`: `Idle` 체크 + Takeout 폴더 내 모든 `.zip` 수동 삭제.
   - `GET /api/status`: `takeout_info`에 `warnings: Vec<String>`, `auto_delete_zips: bool`, `reconcile_summary`, `reconcile_generated_at` 추가.
   - `POST /api/jobs/repair`: `RepairMode::TakeoutReconcile` (`"takeout_reconcile"`) 추가.
   - `GET /api/takeout/reconcile-report`: 최신 `TakeoutReconcileReport` 반환.
   - `POST /api/takeout/reconcile-restore`: `{ "asset_id": "<uuid>" }` 단건 휴지통 복원.

2. **웹 대시보드 (`src/ui.html`)**
   - **설정 탭 Takeout 카드**:
     - `XMLHttpRequest` 업로드 진행률(%)·용량 표시.
     - 분할 ZIP 누락 경고 배너(`takeout_info.warnings`).
     - ZIP 행별 `[삭제]` 버튼 + `[ZIP 전체 수동 정리]` 버튼 + `[동기화 완료 시 ZIP 자동 삭제]` 체크박스(기본 OFF).
   - **동기화 탭 Takeout 카드**:
     - 기존 DB 이력이 있으면 재처리 권장 안내 배너 표시.
     - **`[1단계: 누락 점검 (Dry-Run)]`**, **`[2단계: 누락분만 안전 보충]`**, **`[점검 리포트 열기]`** 버튼 추가.
     - 점검 결과 요약 바 + 리포트 모달(필터: `누락 파일`, `휴지통 보관 중`, `실패`, `전체` · 휴지통 항목은 썸네일 + Immich 링크 + 단건 `[사진첩으로 복원]` 버튼 제공).

---

## 3. 테스트 및 검증 계획

1. **단위 테스트 (`src/sources/takeout.rs`)**:
   - 46자 절단, `(1)` 접미사 이동, `-edited`/`-수정됨` 편집본, `title` 교차 검증, `timestamp: "0"` 폴백, GPS/설명/즐겨찾기 파싱.
   - Google Drive `.json` 보존 vs Google 포토 `.json` 스킵, `휴지통`/`Trash`/`Failed Videos` 제외.
   - 분할 ZIP 번호 누락 경고, 긴 한글 임시파일명 ≤ 200B, 손상 ZIP 검증 실패.
2. **DB / Target 테스트 (`src/db.rs`, `src/targets/immich.rs`, `tests/db_test.rs`)**:
   - `inspect_exists_batch`가 `bulk-upload-check` `reject` 응답 중 휴지통 자산을 `TrashedOnTarget`으로 정확히 분리하는지 검증.
   - `upsert_files`가 Immich 대상 파일에 대해 동일 `parent_path`+`name` 충돌로 파일명을 변형하지 않는지 검증.
3. **통합 테스트 (`tests/pipeline_integration_test.rs`, `tests/web_api_test.rs`)**:
   - Takeout Reconcile 전체 시나리오: 활성 존재 + 중복 병합 승자 생존(스킵) + 휴지통 존재(경고·미복원·단건복원) + Nextcloud 재분류 보존 + 앨범 복사본 중복제거 + 진짜 누락분만 2단계 업로드(재해싱 생략) + 신규 자산 Sidecar GPS/설명/즐겨찾기 반영.
   - `takeout_auto_delete_zips: false`(기본 보존) 및 `true`(검증 통과 시 삭제, `uploaded.is_empty()`일 때 삭제 금지).
   - 손상 ZIP 업로드 `400`, 작업 중 업로드 `409`, 개별/전체 ZIP 삭제 API, `reconcile-report`/`reconcile-restore` API 및 UI 요소 존재 검증.
4. **최종 검증**: `cargo test` 전체 통과 및 `cargo clippy --all-targets -- -D warnings` 통과.
