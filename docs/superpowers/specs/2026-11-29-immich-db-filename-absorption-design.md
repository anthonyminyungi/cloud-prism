# 3단계 중복 병합 비공식 Immich DB 아이폰 파일명 흡수 설계서

- **작성일**: 2026-11-29 (비판적 리뷰 반영 v2)
- **대상 모듈**: `Cargo.toml`, `src/immich_db.rs` (신규), `src/config.rs`, `src/state.rs`, `src/targets/immich.rs`, `src/pipeline.rs`, `src/duplicate_merge.rs`, `src/web.rs`, `src/ui.html`, `src/lib.rs`, `README.md`, `tests/pipeline_integration_test.rs`, `tests/web_api_test.rs`
- **목표**: 3단계 Immich 중복 사진 스마트 병합에서 **화질 우선 원본(Winner) 보존 원칙은 유지**하면서, 경합하는 검증 통과 패자(Loser) 중 아이폰 원본 파일명(`IMG_<4~5자리>`)이 존재할 때 **파일명도 메타데이터처럼 Winner에 흡수**할 수 있는 **비공식 Opt-in PostgreSQL 직접 업데이트 기능**과 **사전 접근·권한·DB 일치 검증 인디케이터 및 실행 차단 가드**를 구현한다.

---

## 1. 배경 및 핵심 설계 원칙

### 1.1 문제 배경
- 마이그레이션 환경에서 MYBOX 백업본(`P20251222_155528312_<UUID>.JPG`, `P20190422_...PNG`)은 원본 화질·무손실 포맷을 유지하는 반면, Google Takeout 등 다른 소스의 사본(`IMG_3434.JPG`, `IMG_0208.jpeg`)은 아이폰 원본 파일명을 유지하되 재압축·포맷 변환되어 용량이 작거나 품질 등급이 낮은 경우가 빈번하다.
- Immich 공식 REST API(`PUT /api/assets`, `PUT /api/assets/{id}`)는 `originalFileName`을 불변(read-only) 필드로 취급해 파일명만 수정할 수 없으며, `replaceAsset` 엔드포인트도 제거되었다.
- API 우회(다운로드 → 영구 삭제 → 재업로드)는 영구 삭제 위험, 자산 UUID 변경, 공유 링크·수동 인물 태그·댓글 유실, 대용량 ML 재연산 부하가 크므로, **PostgreSQL `originalFileName` 컬럼만 단일 `UPDATE`하는 비공식 Opt-in 경로**가 실질적 안전성과 롤백 가능성 면에서 우월하다.

### 1.2 핵심 설계 원칙
1. **비공식 Opt-in & 명시적 UI 고지**
   - 기본값은 `false`(비활성)이며, 사용자가 `[연동 설정]`의 Immich 카드 내 **비공식·실험적** 섹션에서 명시적으로 활성화하고 DB 연결·권한·인스턴스 일치 확인을 통과한 경우에만 동작한다.
   - UI 곳곳(연동 설정, 3단계 병합 카드, 비교 리포트 모달)에 비공식 기능임과 동작 범위(`originalFileName` 및 선택적 `updatedAt`만 수정, `originalPath` 미수정)를 명확히 표기한다.
2. **화질 우선 원칙 불변 + Winner 확장자 보존 + `IMG_` 대문자 정규화**
   - Winner 선정 기준(`RAW > HEIC > PNG > JPG`, 해상도, 카메라 EXIF, 5% 이내 동급 시 아이폰 파일명 우선)은 그대로 유지한다.
   - 파일명 흡수 시 패자의 아이폰 파일명 **stem**(`img_3434` → `IMG_3434` 대문자 정규화)만 취하고, **확장자는 반드시 Winner의 실제 포맷 확장자**를 유지한다(예: `P20190422_...PNG` + `IMG_0208.jpeg` → `IMG_0208.PNG`).
3. **사전 권한·인스턴스 교차 검증 · 실시간 인디케이터 · 실행 전 차단**
   - 단순 TCP 접속이 아닌 `pg_is_in_recovery() = false`, `transaction_read_only = off`, `pg_class`/`pg_attribute` 기반 컬럼 `UPDATE` 권한, 그리고 **Immich HTTP API 자산과 연결된 Postgres DB 간 `(id, checksum)` 교차 신원 검증**까지 통과해야 `DB 수정 가능(ok: true)` 상태가 된다.
   - 비공식 옵션이 켜져 있는데 DB가 미확인 또는 접근 불가 상태이면 UI에서 3단계 실행 버튼(Dry-run, 일괄 병합, 단건 수동 병합)을 사전 비활성화하고(단, DB를 쓰지 않는 `[Immich 중복 해제(Dismiss)]`는 유지), 백엔드에서도 동기 Preflight로 차단한다.
   - `immich_db`는 선택적 비공식 기능이므로 전체 `[동기화]` 탭 진입 조건(`readiness`)은 막지 않는다.
4. **Fail-Closed · Circuit-Breaker · 멱등성 · 롤백 로그**
   - 행 단위 불일치(`rows_affected == 0`) 시 해당 그룹만 패자 휴지통 이동을 보류(Fail-Closed)하고 다음 그룹으로 진행한다.
   - DB 연결 단절·타임아웃·권한 상실 등 **인프라 오류** 발생 시 즉시 일괄 병합을 중단(Circuit-Breaker)하고 `connection_status["immich_db"]`를 `ok = false`로 전환해 수백 건의 연쇄 오류·오분류를 방지한다.
   - 모든 변경 성공 내역은 `/data/immich_filename_rollback.jsonl`에 즉시 append 기록해 언제든 원복할 수 있게 한다.
5. **명시적 범위 경계 (YAGNI & 비변경 대상)**
   - **5단계 휴지통 역검증 소급 적용**: 이번 범위에서 제외하고, 3단계 검증 완료 후 필요 시 별도 단계로 확장한다.
   - **디스크 경로(`originalPath`) & Storage Template**: 자동 수정·호출하지 않는다(필요 시 사용자가 Immich 관리자 메뉴에서 Storage Template Migration을 직접 실행).
   - **로컬 SQLite `files.name`**: 원격 소스(MYBOX/Takeout) 파일명 대조에 사용되므로 의도적으로 수정하지 않는다.
   - **Live Photo 동반 `.MOV`**: 이미지 자산의 `originalFileName`만 흡수하며 동반 `.MOV` 파일명은 변경하지 않는다(Immich Live Photo 연결은 `livePhotoVideoId` UUID 기반이라 정상 유지됨; Storage Template Migration 시 이미지·영상 파일명이 달라질 수 있음을 운영 안내에 명시).

---

## 2. 모듈별 상세 설계

### 2.1 의존성 추가 (`Cargo.toml`)
현재 `Cargo.lock`은 `rustls 0.23` + `ring` + `rustls-webpki` 조합을 사용하며 `Dockerfile`에 `aws-lc-rs` 빌드 도구(`cmake`/`clang`)가 없으므로, `sqlx 0.8`의 레거시 `tls-rustls` 대신 **`tls-rustls-ring-webpki`**를 명시해 빌드 충돌과 C 도구체인 의존을 원천 차단한다.

```toml
sqlx = { version = "0.8", features = ["runtime-tokio", "sqlite", "postgres", "tls-rustls-ring-webpki"] }
```

### 2.2 Immich PostgreSQL 전용 격리 모듈 (`src/immich_db.rs`, 신규)

외부 모듈이 PostgreSQL 세부 구현에 직접 의존하지 않도록 트레이트와 클라이언트로 캡슐화한다.

#### 1) 핵심 타입 · 오류 분류 · 트레이트
```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImmichAssetTableSchema {
    /// 화이트리스트 검증된 테이블명 ("asset" 또는 "assets")
    pub table_name: String,
    /// DB `"originalFileName"` 컬럼이 확장자를 포함하는지 여부
    /// - true: "IMG_3434.JPG"
    /// - false: "IMG_3434"
    pub stores_extension: bool,
    /// `"updatedAt"` 컬럼 존재 및 UPDATE 권한 보유 여부 (구버전 모바일 동기화 캐시 무효화용)
    pub can_update_updated_at: bool,
    /// `checksum` 컬럼 타입이 bytea인지 여부 (교차 신원 검증용)
    pub checksum_is_bytea: bool,
}

#[derive(Debug, Clone)]
pub enum ImmichDbRenameError {
    /// 대상 행의 현재 `"originalFileName"`이 예상과 달라 수정하지 않음 (그룹 단위 Fail-Closed)
    RowMismatch {
        asset_id: String,
        expected_db_value: String,
    },
    /// DB 연결 단절·타임아웃·권한 오류 등 인프라 장애 (배치 Circuit-Breaker 대상)
    Infrastructure(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImmichFilenameRollbackRecord {
    pub timestamp: String,
    pub duplicate_id: String,
    pub asset_id: String,
    pub table_name: String,
    pub stores_extension: bool,
    pub old_db_value: String,
    pub new_db_value: String,
    pub old_api_file_name: String,
    pub new_api_file_name: String,
}

#[async_trait]
pub trait ImmichFilenameUpdater: Send + Sync {
    async fn rename_asset_original_file_name(
        &self,
        duplicate_id: &str,
        asset_id: &str,
        expected_api_old_name: &str,
        new_api_name: &str,
    ) -> std::result::Result<(), ImmichDbRenameError>;

    fn schema(&self) -> &ImmichAssetTableSchema;
}
```

#### 2) 연결 · 권한 · 스키마 · 인스턴스 교차 검증 (`ImmichDbClient::connect_and_verify`)
연결 풀은 보수적으로 구성한다(`max_connections = 2`, `acquire_timeout = 5s`). URL 파싱 실패 시 `sqlx` 원문 에러를 노출하지 않고 안전한 고정 안내 메시지로 치환하며, 모든 DB 오류 문자열은 `redact_sensitive_urls`를 통과시킨다.

1. **URL 기본 검증**: `postgres://` 또는 `postgresql://` 스킴 확인 및 `PgConnectOptions::from_str` 파싱.
2. **쓰기 가능 인스턴스 확인**:
   - `SELECT pg_is_in_recovery()` → `false`여야 함(`true`면 읽기 전용 스탠바이 복제본으로 거부).
   - `SHOW transaction_read_only` → `"off"`여야 함.
3. **테이블·컬럼 감지 (`information_schema.columns`, `table_schema = 'public'`)**:
   - 화이트리스트 `('asset', 'assets')` 중 `id`, `originalFileName`, `originalPath` 3개 컬럼을 모두 보유한 테이블 탐색 (`asset` 우선).
   - 선택 컬럼 `updatedAt`, `createdAt`, `checksum`(및 `data_type = 'bytea'` 여부) 존재 여부도 함께 확인.
4. **OID 기반 컬럼 권한 확인 (`pg_class` / `pg_namespace` / `pg_attribute`)**:
   - `c.oid`와 `a.attnum`으로 직접 조회해 대소문자·스키마 파싱 함정을 배제한다:
     - `has_table_privilege(current_user, c.oid, 'SELECT')`
     - `has_column_privilege(current_user, c.oid, orig_fn_attnum, 'UPDATE')`
     - `updatedAt` 컬럼이 있으면 `has_column_privilege(current_user, c.oid, updated_at_attnum, 'UPDATE')` → `can_update_updated_at` 설정.
   - `SELECT` 또는 `originalFileName` `UPDATE` 권한이 `false`이면 즉시 실패: `"Immich DB 계정에 originalFileName 수정(UPDATE) 권한이 없습니다."`
5. **결정적 샘플링으로 `stores_extension` 판별**:
   - 정렬 기준: `createdAt` 컬럼이 있으면 `ORDER BY "createdAt" DESC`, 없으면 `ORDER BY id DESC`로 `LIMIT 20` 조회.
   - `SELECT "originalFileName", "originalPath" FROM "public"."<table_name>" WHERE "originalFileName" IS NOT NULL AND "originalFileName" <> '' AND "originalPath" IS NOT NULL ORDER BY ... LIMIT 20`
   - `originalPath`에 확장자(`path_ext`)가 있는 샘플들에 대해:
     - `originalFileName`의 확장자(`name_ext`)가 `path_ext`와 동등(`jpg↔jpeg`, `tif↔tiff`, `heic↔heif` 포함, 대소문자 무시)하면 `with_ext += 1`
     - `originalFileName`에 확장자가 없으면 `without_ext += 1`
   - `with_ext + without_ext == 0`이면 추측하지 않고 실패: `"Immich DB에 확장자 형식을 판별할 수 있는 자산 레코드가 없습니다."`
   - `with_ext >= without_ext`이면 `stores_extension = true`, 아니면 `stores_extension = false`.
6. **Immich API ↔ Postgres DB 교차 신원 검증 (`verify_matches_immich_api`)**:
   - 설정된 `ImmichTarget`에서 최근 활성 자산 1건(또는 첫 중복 그룹의 활성 자산 1건)의 `(id, checksum)`을 조회한다.
   - 연결된 Postgres DB에서 해당 `id::uuid`를 조회해 존재 여부 및(양쪽 checksum 존재 시) SHA-1 hex 일치 여부를 대조한다.
   - Immich API에 자산이 1건 이상 존재하는데 Postgres DB에 해당 자산이 없거나 checksum이 불일치하면 **즉시 실패**:
     `"연결된 PostgreSQL DB가 현재 Immich 서버의 DB와 일치하지 않습니다(다른 인스턴스 또는 복제 스냅샷 DB 의심)."`
   - 모든 검증 통과 시 요약 문자열 반환 (예: `"DB 수정 가능 (public.asset · 확장자 포함 · UPDATE 권한 · API 일치 확인)"`).

#### 3) 안전 업데이트 & 롤백 로그 기록
- `format_db_filename_value(api_filename: &str, stores_extension: bool) -> Result<String>`:
  - `stores_extension == true`: `api_filename.trim()` 그대로 반환.
  - `stores_extension == false`: 유효 미디어 확장자(`is_known_media_extension`)가 붙어 있으면 제거한 stem 반환, 이미 stem-only면 그대로 반환(비어 있으면 에러).
- **업데이트 SQL** (단일 트랜잭션):
  - `can_update_updated_at == true`:
    ```sql
    UPDATE "public"."<table_name>"
    SET "originalFileName" = $1, "updatedAt" = NOW()
    WHERE id = $2::uuid
      AND "originalFileName" = $3
    ```
  - `can_update_updated_at == false`:
    ```sql
    UPDATE "public"."<table_name>"
    SET "originalFileName" = $1
    WHERE id = $2::uuid
      AND "originalFileName" = $3
    ```
  - 최신 Immich(Sync v2)에서는 `BEFORE UPDATE` 트리거가 `"updatedAt"`과 `"updateId"`를 자동 갱신하므로 호환되며, 트리거가 없는 구버전에서도 `"updatedAt" = NOW()`로 모바일 앱 동기화 캐시가 정상 무효화된다.
  - `rows_affected == 0`이면 롤백 후 `ImmichDbRenameError::RowMismatch` 반환(그룹 단위 Fail-Closed).
  - 쿼리/커넥션/트랜잭션 오류 시 `ImmichDbRenameError::Infrastructure` 반환(배치 Circuit-Breaker).
- **롤백 로그 기록 (`append_rollback_record`)**:
  - 커밋 직후 `config.immich_filename_rollback_path()`(`/data/immich_filename_rollback.jsonl`)에 JSONL 1줄을 `OpenOptions::create(true).append(true)`로 기록한다.
  - 롤백 파일 쓰기 실패 시 `Warn` 로그만 남기고 이미 커밋된 DB 변경을 실패로 오인하지 않는다.

#### 4) 민감 URL 요약 & 특수문자 안전 마스킹 (`src/immich_db.rs`, `src/state.rs`)
- `mask_postgres_url_host(raw: &str) -> String`: 설정 요약 표시용(`host:port/dbname`만 추출, userinfo·쿼리 완전 제거).
- `src/state.rs`의 `redact_sensitive_urls` 확장:
  - `postgres://` / `postgresql://` 스킴을 감지하면 **공백(`c.is_whitespace()`) 또는 따옴표/닫는 꺾쇠**까지를 URL 범위로 잡되(비밀번호에 자주 쓰이는 `,`, `)`에서 조기 절단되지 않도록 처리),
  - authority 구간(`scheme://` ~ 첫 `/` 또는 `?` 또는 끝) 내에서 **`rfind('@')`**로 userinfo 끝을 찾아 `***@`로 마스킹하고, `?` 이후 쿼리스트링도 `?***`로 마스킹한다.
  - 따라서 비밀번호에 `@`, `:`, `,`, `)`, `?`가 포함되어 있어도 평문이 로그나 SQLite `event_logs`에 절대 남지 않는다.

---

### 2.3 파일명 흡수 계획 계산 (`src/targets/immich.rs`)

#### 1) 확장자 유무 통합 판별 및 Winner 확장자 교차 검증
- `is_iphone_original_stem(stem: &str) -> bool`: `stem`이 `IMG_<4~5자리 숫자>`(대소문자 무시)인지 판별.
- `extract_canonical_iphone_stem(filename: &str) -> Option<String>`:
  - `filename`의 basename에서:
    - 점이 없으면 `is_iphone_original_stem(name)` 검사 → 통과 시 `"IMG_"` 대문자 정규화된 stem 반환(`img_3434` → `IMG_3434`).
    - 점이 있으면 `is_iphone_original_filename(name)` 검사 → 통과 시 `"IMG_"` 대문자 정규화된 stem 반환(`img_3434.jpg` → `IMG_3434`).
  - 이를 통해 `stores_extension = true`(API가 확장자 포함 반환)와 `stores_extension = false`(API가 stem-only 반환) 양쪽에서 일관되게 동작한다.
- `is_known_media_extension(ext: &str) -> bool`:
  - `format_quality_tier`의 모든 이미지/RAW 확장자(`dng`, `cr2`, `cr3`, `nef`, `arw`, `orf`, `rw2`, `pef`, `raf`, `heic`, `heif`, `avif`, `png`, `tif`, `tiff`, `bmp`, `jpg`, `jpeg`, `webp`, `gif`) + 동영상/오디오/추가 이미지 확장자(`mov`, `mp4`, `m4v`, `3gp`, `mkv`, `avi`, `webm`, `mts`, `m2ts`, `mpg`, `mpeg`, `wmv`, `flv`, `jxl`, `heics`).
- `resolve_winner_extension(winner: &ImmichDuplicateAssetDto) -> Option<String>`:
  1. `winner.original_file_name` basename에 `.`이 없으면 `None` (stem-only 파일명).
  2. 마지막 `.` 뒤 확장자 `name_ext`가 비어 있거나 `null`이거나 영숫자가 아니면 `None`.
  3. **오판 방지 교차 검증**: `winner.original_path`에 확장자(`path_ext`)가 있으면 `name_ext`와 `path_ext`가 동등(`jpg↔jpeg`, `tif↔tiff`, `heic↔heif` 포함, 대소문자 무시)해야 통과. `original_path`가 없으면 `is_known_media_extension(name_ext)`를 만족해야 통과.
     *(예: `P20190422_foo_v1.2`처럼 확장자가 아닌 `.2`가 붙은 이름에서 `.2`를 확장자로 오인해 `IMG_0208.2`를 만드는 사고를 원천 차단)*

#### 2) 순수 함수 `resolve_absorbed_iphone_filename`
```rust
pub fn resolve_absorbed_iphone_filename(
    winner: &ImmichDuplicateAssetDto,
    losers: &[ImmichDuplicateAssetDto],
) -> Option<String>
```
1. `extract_canonical_iphone_stem(&winner.original_file_name)`이 `Some(_)`이면 `None` 반환 (이미 아이폰 원본 파일명).
2. `losers`(이미 품질·크기·아이폰 파일명 순으로 정렬된 슬라이스)에서 `extract_canonical_iphone_stem(&loser.original_file_name)`이 `Some(stem)`인 첫 번째 패자를 찾는다. 없으면 `None`.
3. `winner.original_file_name`에 점이 없는 stem-only 형식이면:
   - `candidate = stem` (예: `IMG_3434`)
4. `winner.original_file_name`에 점이 있으면:
   - `let Some(winner_ext) = resolve_winner_extension(winner) else { return None; };`
   - `candidate = format!("{}.{}", stem, winner_ext)` (예: `IMG_0208.PNG`, `IMG_3434.JPG`)
5. `candidate == winner.original_file_name.trim()`이면 `None`, 아니면 `Some(candidate)` 반환.

#### 3) `DuplicateMergePlan` 확장
- `DuplicateMergePlan`에 `pub merged_original_file_name: Option<String>` 추가.
- `build_duplicate_merge_plan_with_winner` 내부에서 `resolve_absorbed_iphone_filename(&winner, &losers)`로 계산하므로, Partial-Hold로 검증 통과 패자(`verified_losers`)만 재조립할 때 **보류된 패자의 파일명은 절대 흡수되지 않는다.**

---

### 2.4 설정 · 연결 상태 · API (`src/config.rs`, `src/state.rs`, `src/web.rs`)

#### 1) 설정 모델 확장 (`src/config.rs`)
- `AppConfig`:
  - `#[serde(default)] pub enable_immich_db_rename: bool` (기본 `false`, 환경변수 `ENABLE_IMMICH_DB_RENAME`)
  - `#[serde(default)] pub immich_db_url: String` (기본 `""`, 환경변수 `IMMICH_DB_URL`)
  - `pub fn immich_filename_rollback_path(&self) -> PathBuf` → `<db_dir>/immich_filename_rollback.jsonl`
- `SettingsUpdateRequest`:
  - `pub enable_immich_db_rename: Option<bool>`
  - `pub immich_db_url: Option<String>` (빈 문자열 입력 시 기존 값 유지)
  - `#[serde(default)] pub clear_immich_db_url: Option<bool>` (`true`이면 저장된 `immich_db_url`을 완전히 비우고 `enable_immich_db_rename = false`로 전환)
- `RuntimeConfigSummary`:
  - `pub enable_immich_db_rename: bool`
  - `pub immich_db_configured: bool`
  - `pub immich_db_target_hint: String` (`host:port/dbname`만 반환, 원문 URL 절대 미노출)

#### 2) 연결 상태 캐시 및 검증 (`src/state.rs`, `src/web.rs`)
- `state.update_settings(&req)`에서 `enable_immich_db_rename`, `immich_db_url`, `clear_immich_db_url` 중 하나라도 변경되면 `self.connection_status.write().await.remove("immich_db")`로 캐시를 무효화한다.
- `verify_single_service(&state, "immich_db")` ([src/web.rs](../../../src/web.rs)):
  - `!cfg.enable_immich_db_rename`: `state.connection_status.write().await.remove("immich_db")` 후 **함수 끝의 `record_connection_result`를 타지 않고 early-return**으로 `Some(ServiceConnectionStatus { verified: false, ok: false, message: "비활성화 상태".to_string(), checked_at: None })` 반환 (400 에러 및 맵 재등록 방지).
  - `cfg.immich_db_url.trim().is_empty()`: `state.record_connection_result("immich_db", false, "Immich PostgreSQL URL이 설정되지 않았습니다.")` 반환.
  - 그 외: `ImmichDbClient::connect_and_verify` + `verify_matches_immich_api` 실행 후 `state.record_connection_result("immich_db", ok, msg)` 저장 및 반환.
- `verify_all_configured(&state)` ([src/web.rs](../../../src/web.rs)):
  - `cfg.enable_immich_db_rename`가 켜져 있을 때만 `candidates`의 **맨 마지막**에 `"immich_db"`를 추가해 방화벽 타임아웃 시 필수 서비스 검증 지연을 방지한다.
- `readiness_summary()`: `"immich_db"`는 `[동기화]` 탭 진입 조건에 포함하지 않는다.

#### 3) 동기 Preflight 차단 계약 (`src/web.rs` `start_repair_job`)
- `POST /api/jobs/repair` (`mode == "immich_duplicates"`)에서 `cfg.enable_immich_db_rename == true`이면, **`job_state` 락을 잡거나 `tokio::spawn`하기 전에 동기적으로**:
  1. `cfg.immich_db_url.trim().is_empty()`이면 즉시 `400 Bad Request` 반환.
  2. `verify_single_service(&state, "immich_db")` 실행 → `!ok`이면 즉시 `502 Bad Gateway` + 구체적 오류 사유 반환 (`202 Accepted` 후 백그라운드 실패 방지).
- CLI 실행(`mybox-sync repair --merge-duplicates`) 및 `run_merge_immich_duplicates_with_limit` 내부에도 동일한 Preflight 검증을 유지해 어느 경로로 호출해도 Fail-Closed가 보장되도록 한다. *(CLI는 `AppConfig::from_env()`를 사용하므로 `ENABLE_IMMICH_DB_RENAME=true`와 `IMMICH_DB_URL=...` 환경변수로 제어됨을 문서화)*

---

### 2.5 실행 파이프라인 · 단건 수동 병합 · Circuit-Breaker (`src/pipeline.rs`, `src/duplicate_merge.rs`)

#### 1) Dry-run & 리포트 확장 (`DuplicateMergeGroupEntry`, `build_absorbed_summary`)
- `DuplicateMergeGroupEntry`에 선택적 필드 2개 추가(기존 JSON과 100% 하위 호환):
  - `#[serde(default, skip_serializing_if = "Option::is_none")] pub target_file_name: Option<String>` (병합 예정/완료 새 아이폰 파일명)
  - `#[serde(default, skip_serializing_if = "Option::is_none")] pub renamed_from: Option<String>` (병합 완료 시 기존 Winner 파일명 보존)
- `build_absorbed_summary(plan, albums_to_join, db_rename_enabled: bool)`:
  - `db_rename_enabled == true`이고 `plan.merged_original_file_name`이 `Some(ref name)`이면 `파일명(비공식 DB)={name}` 추가.

#### 2) 단건 수동 병합 (`execute_single_duplicate_merge_action`)
- **`DuplicateMergeSingleAction::Dismiss` 분기**: DB에 전혀 접근하지 않으며 Preflight를 실행하지 않는다(DB 장애 시에도 Immich 중복 해제는 항상 정상 동작).
- **`DuplicateMergeSingleAction::Merge` 분기**:
  - `cfg.enable_immich_db_rename == true`이면 병합 전 `ImmichDbClient::connect_and_verify` + API 교차 검증 실행(실패 시 `state.record_connection_result("immich_db", false, ...)` 갱신 후 에러 반환).
  - 병합 성공 후 DB 파일명 변경이 수행되었다면 리포트의 `entry.renamed_from = Some(old_name)`, `entry.winner.original_file_name = new_name`, `entry.target_file_name = Some(new_name)`으로 동기화한다.

#### 3) 그룹 단위 병합 실행 & Circuit-Breaker (`execute_duplicate_merge_plan`, `run_merge_immich_duplicates_with_limit`)
```text
1. [공식 API] PUT /api/assets              — 촬영일·시간대·즐겨찾기·GPS·설명·별점 병합
2. [공식 API] PUT /api/assets/{winner}     — 라이브포토 영상 연결
3. [공식 API] PUT /api/albums/{id}/assets  — 패자 소속 앨범 편입
4. [공식 API] PUT /api/tags/{id}/assets    — 패자 소속 태그 편입
5. [비공식 DB, 옵션 활성 & merged_original_file_name 존재 시]
   UPDATE "public"."<table_name>"
   SET "originalFileName" = $1 [, "updatedAt" = NOW()]
   WHERE id = $2::uuid AND "originalFileName" = $3
   - RowMismatch (rows_affected != 1) → 해당 그룹만 Fail-Closed 보류, 다음 그룹 진행
   - Infrastructure (연결 단절/타임아웃/권한 상실) → 즉시 배치 중단(Circuit-Breaker),
     connection_status["immich_db"]를 ok=false로 전환, 처리된 리포트 저장 후 실패 종료
   - 성공 → /data/immich_filename_rollback.jsonl 기록
6. [공식 API] PUT /api/assets/{loser}      — 공유 라이브포토 영상 연결 해제
7. [공식 API] DELETE /api/assets (soft)    — 패자 휴지통 이동
8. [로컬 SQLite] remap_merged_immich_assets_with_hashes
```
- **일괄 병합 완료 리포트 일관성**: 2단계 일괄 병합에서 DB 파일명 변경이 성공하면 `report_entries`의 해당 항목에도 `renamed_from`과 갱신된 `winner.original_file_name`을 기록해 단건 수동 병합과 동일하게 표시한다.
- **재실행 멱등성**: 5단계 성공 직후 7단계(휴지통 이동)가 일시 오류로 실패하면, 재실행 시 Winner가 이미 아이폰 파일명을 갖고 있어 5단계를 자연스럽게 건너뛰고 7단계만 완료한다.

---

### 2.6 UI 설계 (`src/ui.html`)

#### 1) [연동 설정] → Immich 카드 하단: 비공식 DB 섹션 (Nextcloud Footer 패턴 통일)
- Immich URL / API Key 영역 아래 점선 구분선(`border-top: 1px dashed var(--border)`)으로 분리:
  - 헤더:
    - 제목: `아이폰 파일명 DB 직접 흡수 (3단계 병합)` + **`비공식 · 실험적`** 경고 배지
    - 체크박스: `사용함` (`#cfgEnableImmichDbRename`, 토글 시 본문 펼침/접힘 + footer 버튼 텍스트 전환)
    - 실시간 상태 칩 (`#badgeImmichDb`): `비활성` / `DB URL 미설정` / `연결 확인 필요` / `DB 수정 가능` (초록) / `DB 접근 불가` (빨강)
  - 접히는 본문 (`#immichDbFieldsBody`, 체크 시 표시):
    - 비공식 안내 박스: *"Immich 공식 API가 파일명 변경을 지원하지 않아 PostgreSQL DB의 `originalFileName` 컬럼을 직접 수정하는 **비공식 기능**입니다. 디스크 원본(`originalPath`)과 Live Photo 동반 `.MOV`는 변경하지 않으며, 변경 이력은 `/data/immich_filename_rollback.jsonl`에 저장됩니다. TrueNAS 내부 Docker 망에서는 보통 `?sslmode=disable`이 필요합니다."*
    - `Immich PostgreSQL URL` 비밀번호 입력창 (`#cfgImmichDbUrl`, placeholder: `postgres://postgres:비밀번호@호스트:5432/immich?sslmode=disable`)
    - 이미 저장된 경우 `[저장된 DB URL 초기화]` 버튼 제공(`clear_immich_db_url: true`)
  - **항상 노출되는 Footer** (본문 바깥, UX 데드락 방지):
    - 피드백 메시지 (`#connMsgImmichDb`)
    - 저장 버튼 (`#saveImmichDbBtn`):
      - 체크 ON → `저장 및 DB 수정 권한 확인` (`saveAndVerifyCard('immich_db')`)
      - 체크 OFF → `비활성화 저장` (`saveAndVerifyCard('immich_db')`)

#### 2) [동기화] → 3단계 중복 병합 카드: 실시간 인디케이터 & 버튼 사전 차단
- `enable_immich_db_rename == false`: 기존 카드 그대로 표시.
- `enable_immich_db_rename == true`:
  - 상태 바 (`#dupMergeDbIndicator`):
    - `connections.immich_db?.ok === true`: 초록 칩 `비공식 DB 파일명 흡수: 수정 가능` + 스키마 요약
    - 그 외(미확인/실패/재시작 직후): 경고 배너 `비공식 DB 파일명 흡수: DB 접근 불가 — [연동 설정]에서 DB 수정 권한을 확인하거나 비공식 옵션을 꺼 주세요.` + `[연동 설정으로 이동]` 버튼
  - **버튼 비활성화 가드** (`enable_immich_db_rename && !connections.immich_db?.ok`):
    - `#btnMergeDupDryRun` (1단계 Dry-run) 비활성화
    - `#btnMergeDupExecute` (2단계 병합 실행) 비활성화
    - 비교 리포트 모달 내 단건 `[수동 병합]` 버튼 비활성화 (`[Immich 중복 해제]`는 활성 유지)

#### 3) 3단계 비교 리포트 모달
- 모달 상단에 현재 `enable_immich_db_rename` 및 `connections.immich_db` 상태 안내 배너를 표시(리포트 생성 후 옵션을 토글했을 때의 괴리 방지).
- `entry.target_file_name` 또는 `entry.renamed_from` 존재 시 Winner 정보 아래 `파일명 변경 예정(비공식 DB): P2025...JPG → IMG_3434.JPG` / `파일명 변경됨(비공식 DB)` 표시.
- 단건 `[수동 병합]` API가 실패(`!res.ok`)하면 즉시 `fetchStatus()`를 호출해 `connections.immich_db` 상태 변경을 UI에 반영한다.

---

## 3. 테스트 계획

1. **파일명 흡수 단위 테스트 (`src/targets/immich.rs`)**
   - `P20190422_...PNG` + `IMG_0208.jpeg` → `Some("IMG_0208.PNG")` (Winner 확장자 유지)
   - `P20251222_...JPG` + `img_3434.jpg` → `Some("IMG_3434.JPG")` (`IMG_` 대문자 정규화)
   - 점 포함 비확장자 이름(`P20190422_foo_v1.2`, `original_path: None`) → `.2` 오인 차단(`None`)
   - `original_path`가 `.PNG`인 Winner와 확장자 교차 검증 통과/불일치 케이스
   - stem-only DB 응답(`P20251222_uuid` + `IMG_3434`) → `Some("IMG_3434")`
   - 이미 아이폰 파일명 Winner / 패자 중 아이폰 파일명 없음 / Partial-Hold 보류 패자 제외 검증
2. **DB 모듈 · 마스킹 · 설정 단위 테스트 (`src/immich_db.rs`, `src/state.rs`, `src/config.rs`)**
   - `detect_stores_extension_from_samples`: 확장자 포함 / stem-only / `jpg↔jpeg` 동등 / 빈 샘플(에러)
   - `format_db_filename_value`: `stores_extension = true / false` 변환
   - `append_rollback_record`: JSONL 다중 append 및 역직렬화
   - `mask_postgres_url_host` & `redact_sensitive_urls`: 비밀번호에 `@`, `:`, `,`, `)`, `?`가 포함된 `postgres://user:p@ss,1)?x@10.0.0.5:5432/immich?sslmode=disable` 완전 마스킹 검증
   - `AppConfig` 요약 원문 미노출, `clear_immich_db_url` 초기화, 설정 변경 시 `connection_status["immich_db"]` 캐시 무효화 검증
3. **통합 테스트 (`tests/pipeline_integration_test.rs`, `tests/web_api_test.rs`)**
   - Mock `ImmichFilenameUpdater` 주입으로 `execute_duplicate_merge_plan` 및 `run_merge_immich_duplicates_with_limit` 검증:
     - 성공: 공식 API 병합 → DB 파일명 업데이트 → 롤백 JSONL 기록 → 패자 휴지통 이동 순서 및 리포트 `renamed_from` 반영 확인
     - `RowMismatch`: 해당 그룹만 Fail-Closed(`DELETE /api/assets` 0회), 다음 그룹 정상 계속
     - `Infrastructure`: 즉시 Circuit-Breaker로 배치 중단 + `connection_status["immich_db"].ok == false` 전환
   - `execute_single_duplicate_merge_action`: DB 불가 시 `Merge`는 차단되지만 `Dismiss`는 정상 성공함을 검증
   - `POST /api/jobs/repair` (`immich_duplicates`): 비공식 옵션 ON + DB 미설정 시 동기 `400 Bad Request` 차단 검증
   - `POST /api/connections/test?service=immich_db`: 비활성화 상태에서 400이 아닌 `200 OK` + 비활성 상태 반환 및 맵 미등록 검증
   - `src/ui.html` 정적 검증: 비공식 경고 배지/문구, `#badgeImmichDb`, `#dupMergeDbIndicator`, `#saveImmichDbBtn` 존재 확인

---

## 4. 운영 주의사항 (문서화 대상)

- TrueNAS SCALE Docker 환경에서 `cloud-prism`이 Immich PostgreSQL에 접근하려면 Immich DB 포트가 내부망에 노출되어 있거나 동일 Docker 네트워크에 연결되어 있어야 하며, 내부망 연결 시 보통 `?sslmode=disable` 파라미터가 필요하다.
- 컨테이너 재시작 직후에는 `connection_status["immich_db"]`가 메모리에서 초기화되므로, 부팅 시 자동 `verify_all_configured` 또는 `[연동 설정]`의 `저장 및 DB 수정 권한 확인` 통과 후 3단계 병합 버튼이 활성화된다.
- 디스크 물리 파일명까지 `originalFileName`과 일치시키고 싶다면 3단계 병합 완료 후 Immich 관리자 메뉴(`Administration > Jobs > Storage Template Migration`)를 수동 실행하면 된다. (Live Photo 동반 `.MOV`의 `originalFileName`은 변경되지 않음)
- 변경 이력은 `/data/immich_filename_rollback.jsonl`에 누적 기록되므로 필요 시 해당 기록을 기준으로 원복할 수 있다.
