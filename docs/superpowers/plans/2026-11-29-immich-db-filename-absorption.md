# 3단계 중복 병합 비공식 Immich DB 아이폰 파일명 흡수 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 3단계 Immich 중복 사진 스마트 병합에서 화질 우선 원본(Winner)을 그대로 보존하면서, 검증 통과 패자(Loser)의 아이폰 원본 파일명(`IMG_<4~5자리>`)을 Winner의 확장자를 유지한 채 Immich PostgreSQL DB의 `"originalFileName"` 컬럼으로 흡수하는 비공식 Opt-in 기능과 실시간 DB 수정 가능 여부 인디케이터·사전 차단 가드를 구현한다.

**Architecture:** `sqlx 0.8`(`postgres` + `tls-rustls-ring-webpki`) 기반의 격리 모듈 `src/immich_db.rs`가 연결·쓰기 가능 여부(`pg_is_in_recovery`, `transaction_read_only`)·OID 기반 컬럼 `UPDATE` 권한·결정적 스키마 샘플링(`stores_extension`, `can_update_updated_at`)·Immich HTTP API `(id, checksum)` 교차 신원 검증·트랜잭션 업데이트·`/data/immich_filename_rollback.jsonl` 롤백 로그 기록을 담당한다. `src/targets/immich.rs`가 `DuplicateMergePlan.merged_original_file_name`을 순수 계산하고, `src/pipeline.rs`와 `src/duplicate_merge.rs`가 `ImmichFilenameUpdater` 트레이트를 통해 패자 휴지통 이동 직전에 Fail-Closed / Circuit-Breaker 정책으로 실행하며, `src/web.rs`와 `src/ui.html`이 `connection_status["immich_db"]` 기반 인디케이터와 동기 Preflight·버튼 비활성화 가드를 제공한다.

**Tech Stack:** Rust (`tokio`, `axum`, `sqlx 0.8` with `postgres` + `tls-rustls-ring-webpki`, `serde`, `chrono`, `async-trait`), Vanilla HTML/JS (`src/ui.html`), `wiremock` / `tower::ServiceExt` 통합 테스트.

## Global Constraints
- 설계서 기준: `docs/superpowers/specs/2026-11-29-immich-db-filename-absorption-design.md` (v2).
- `Cargo.toml`의 `sqlx` 피처는 반드시 `["runtime-tokio", "sqlite", "postgres", "tls-rustls-ring-webpki"]`를 사용한다(`Dockerfile`에 `cmake`/`clang`이 없으므로 `aws-lc-rs` 혼입 금지).
- DB 테이블명은 화이트리스트(`"asset"` | `"assets"`)로만 허용하며, `"originalFileName"`(및 권한 보유 시 `"updatedAt" = NOW()`) 외의 컬럼이나 `"originalPath"`는 절대 수정하지 않는다.
- `immich_db_url` 원문은 `RuntimeConfigSummary`, API 응답, 로그, SQLite `event_logs`, `stdout` 어디에도 절대 평문 노출하지 않는다.
- `connection_status["immich_db"]`는 선택적 비공식 기능이므로 `readiness_summary()`(전체 `[동기화]` 탭 진입 조건)를 차단하지 않으며, 단건 `Dismiss`(Immich 중복 해제) 역시 DB 상태와 무관하게 항상 허용한다.
- 모든 새 UI 문자열은 `escapeHtml()`로 이스케이프하며, `src/ui.html`에 이모지(`📦`, `🚀` 등)와 `linear-gradient(`를 사용하지 않는다(`tests/web_api_test.rs` 회귀 가드 준수).
- 기존 `execute_duplicate_merge_plan` 및 `AppState::new(db, config)` 공개 시그니처 하위 호환을 유지해 기존 테스트를 깨지 않는다.

---

## File Structure

| 파일 | 역할 |
| :--- | :--- |
| `Cargo.toml` | `sqlx`에 `postgres`, `tls-rustls-ring-webpki` 피처 추가 |
| `src/config.rs` | `enable_immich_db_rename`, `immich_db_url`, `clear_immich_db_url`, `immich_db_configured`, `immich_db_target_hint`, `immich_filename_rollback_path()`, `mask_postgres_url_host()` |
| `src/state.rs` | `redact_sensitive_urls`에 `postgres://`/`postgresql://` 특수문자 안전 `rfind('@')` 마스킹 추가, `update_settings`에서 `immich_db` 연결 캐시 무효화 |
| `src/targets/immich.rs` | `is_iphone_original_stem`, `extract_canonical_iphone_stem`, `is_known_media_extension`, `resolve_winner_extension`, `resolve_absorbed_iphone_filename`, `DuplicateMergePlan.merged_original_file_name`, `ImmichTarget::fetch_single_active_asset_sample` |
| `src/immich_db.rs` (신규), `src/lib.rs` | `ImmichAssetTableSchema`, `ImmichDbRenameError`, `ImmichFilenameRollbackRecord`, `ImmichFilenameUpdater`, `ImmichDbClient`, 스키마/권한/API 교차 검증, 트랜잭션 UPDATE, JSONL 롤백 기록 |
| `src/pipeline.rs`, `src/duplicate_merge.rs` | `DuplicateMergeGroupEntry` (`target_file_name`, `renamed_from`), `build_absorbed_summary`, `execute_duplicate_merge_plan_with_updater`, Fail-Closed(`RowMismatch`) / Circuit-Breaker(`Infrastructure`), 단건 `Merge` 전용 Preflight |
| `src/web.rs` | `verify_single_service("immich_db")` (비활성 시 early-return), `verify_all_configured` 마지막 후보 추가, `start_repair_job` 동기 Preflight(`400`/`502`) |
| `src/ui.html`, `README.md`, `.env.example` | Immich 카드 비공식 DB 섹션(상시 Footer + 초기화 버튼), 3단계 카드 인디케이터 + 버튼 사전 비활성화 가드, 모달 배너·변경 표시·실패 시 `fetchStatus()`, 운영 문서 갱신 |
| `tests/router_limiter_test.rs`, `tests/pipeline_integration_test.rs`, `tests/web_api_test.rs` | 단위·통합·UI 회귀 테스트 |

---

### Task 1: 의존성 · 설정 모델 · Postgres URL 특수문자 마스킹 · 캐시 무효화

**Files:**
- Modify: `Cargo.toml:30`
- Modify: `src/config.rs:67-165, 235-295, 310-430`
- Modify: `src/state.rs:81-125, 354-390`
- Test: `tests/router_limiter_test.rs` 및 `src/state.rs` (inline unit tests)

**Interfaces:**
- Consumes: `serde`, `serde_json`, `sqlx 0.8`
- Produces:
  - `pub fn crate::config::mask_postgres_url_host(raw: &str) -> String`
  - `AppConfig` fields: `pub enable_immich_db_rename: bool`, `pub immich_db_url: String`
  - `AppConfig::immich_filename_rollback_path(&self) -> PathBuf`
  - `RuntimeConfigSummary` fields: `pub enable_immich_db_rename: bool`, `pub immich_db_configured: bool`, `pub immich_db_target_hint: String`
  - `SettingsUpdateRequest` fields: `pub enable_immich_db_rename: Option<bool>`, `pub immich_db_url: Option<String>`, `pub clear_immich_db_url: Option<bool>`
  - `pub fn crate::state::redact_sensitive_urls(input: &str) -> String` (extended for `postgres://` / `postgresql://`)

- [ ] **Step 1: Write failing tests for Postgres URL masking, config summary redaction, and `clear_immich_db_url`**

Append to `tests/router_limiter_test.rs`:

```rust
#[test]
fn test_immich_db_config_summary_redaction_clear_and_url_masking() {
    use mybox_immich_sync::config::{mask_postgres_url_host, AppConfig, SettingsUpdateRequest};
    use mybox_immich_sync::state::redact_sensitive_urls;
    use std::collections::HashMap;

    let mut cfg = AppConfig::default();
    let mut env_map = HashMap::new();
    env_map.insert("enable_immich_db_rename".to_string(), "true".to_string());
    env_map.insert(
        "immich_db_url".to_string(),
        "postgres://immich_user:p@ss,1)?secret@192.168.0.10:5432/immich?sslmode=disable"
            .to_string(),
    );
    cfg.apply_env_map(&env_map);

    assert!(cfg.enable_immich_db_rename);
    let summary = cfg.summary();
    assert!(summary.enable_immich_db_rename);
    assert!(summary.immich_db_configured);
    assert_eq!(summary.immich_db_target_hint, "192.168.0.10:5432/immich");
    let summary_json = serde_json::to_string(&summary).unwrap();
    assert!(!summary_json.contains("p@ss"));
    assert!(!summary_json.contains("secret"));
    assert!(!summary_json.contains("immich_user"));

    // Empty string update preserves existing DB URL
    cfg.apply_settings_update(&SettingsUpdateRequest {
        immich_db_url: Some("   ".to_string()),
        ..Default::default()
    });
    assert!(cfg.summary().immich_db_configured);

    // Explicit clear removes URL and disables the unofficial feature
    cfg.apply_settings_update(&SettingsUpdateRequest {
        clear_immich_db_url: Some(true),
        ..Default::default()
    });
    assert!(!cfg.enable_immich_db_rename);
    assert!(cfg.immich_db_url.is_empty());
    assert!(!cfg.summary().immich_db_configured);
    assert_eq!(cfg.summary().immich_db_target_hint, "");

    assert_eq!(
        mask_postgres_url_host("postgresql://user:s3cr@t@db.local:5433/prod?sslmode=require"),
        "db.local:5433/prod"
    );

    let redacted = redact_sensitive_urls(
        "DB 실패: postgres://user:p@ss,1)?x@10.0.0.5:5432/immich?sslmode=disable 연결 거부",
    );
    assert!(!redacted.contains("p@ss"));
    assert!(!redacted.contains("user:"));
    assert!(redacted.contains("postgres://***@10.0.0.5:5432/immich?***"));
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --test router_limiter_test test_immich_db_config_summary_redaction_clear_and_url_masking`
Expected: FAIL with compile errors (`mask_postgres_url_host` not found, missing fields on `AppConfig`/`SettingsUpdateRequest`/`RuntimeConfigSummary`).

- [ ] **Step 3: Update `Cargo.toml`, `src/config.rs`, and `src/state.rs`**

1. In `Cargo.toml:30`:
```toml
sqlx = { version = "0.8", features = ["runtime-tokio", "sqlite", "postgres", "tls-rustls-ring-webpki"] }
```

2. In `src/config.rs`:
   - Add `pub fn mask_postgres_url_host(raw: &str) -> String`:
```rust
/// Extracts only `host[:port][/db]` from a PostgreSQL URL, stripping userinfo and query params.
pub fn mask_postgres_url_host(raw: &str) -> String {
    let trimmed = raw.trim();
    let rest = if let Some(r) = trimmed
        .get(..13)
        .filter(|p| p.eq_ignore_ascii_case("postgresql://"))
        .map(|_| &trimmed[13..])
    {
        r
    } else if let Some(r) = trimmed
        .get(..11)
        .filter(|p| p.eq_ignore_ascii_case("postgres://"))
        .map(|_| &trimmed[11..])
    {
        r
    } else {
        return String::new();
    };

    let without_query = rest.split_once('?').map(|(a, _)| a).unwrap_or(rest);
    let (authority, path) = match without_query.find('/') {
        Some(idx) => (&without_query[..idx], &without_query[idx..]),
        None => (without_query, ""),
    };
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority)
        .trim();
    if host_port.is_empty() {
        return String::new();
    }
    format!("{}{}", host_port, path)
}
```
   - Add to `AppConfig`:
```rust
    #[serde(default)]
    pub enable_immich_db_rename: bool,
    #[serde(default)]
    pub immich_db_url: String,
```
   - Add to `RuntimeConfigSummary`:
```rust
    pub enable_immich_db_rename: bool,
    pub immich_db_configured: bool,
    pub immich_db_target_hint: String,
```
   - Add to `SettingsUpdateRequest`:
```rust
    #[serde(default)]
    pub enable_immich_db_rename: Option<bool>,
    #[serde(default)]
    pub immich_db_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clear_immich_db_url: Option<bool>,
```
   - Initialize defaults (`false`, `String::new()`), populate in `summary()` and `save_persisted()`, add `pub fn immich_filename_rollback_path(&self) -> PathBuf` returning `parent.join("immich_filename_rollback.jsonl")`, and in `apply_settings_update`:
```rust
        if req.clear_immich_db_url == Some(true) {
            self.immich_db_url.clear();
            self.enable_immich_db_rename = false;
        } else {
            if let Some(enable) = req.enable_immich_db_rename {
                self.enable_immich_db_rename = enable;
            }
            if let Some(ref v) = req.immich_db_url {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    self.immich_db_url = trimmed.to_string();
                }
            }
        }
```

3. In `src/state.rs`:
   - Extend `redact_sensitive_urls` to recognize `postgres://` and `postgresql://` schemes in addition to `http://` and `https://`:
     - For `postgres://` / `postgresql://`: stop only on whitespace, `"`, `'`, or `>` (so commas `,` and parens `)` inside passwords do not truncate the URL early). Inside the URL:
       1. Split `scheme` (`postgres://` or `postgresql://`) and `body`.
       2. Find `path_or_query_start`: search for `'/'` first after the last `'@'` (or from 0 if no `'@'`), wait — even cleaner:
          - Locate the authority/path split safely:
            - Look for the **last** `'@'` before any `'/'` that follows an `'@'` — specifically: find `last_at = body.rfind('@')`.
            - If `Some(at_idx) = last_at`: everything before `at_idx` is userinfo (`***@`), and `tail = &body[at_idx + 1..]`. Then mask `?query` inside `tail` (`tail.find('?')` → `?***`)!
            - If `None`: mask `?query` inside `body` (`body.find('?')` → `?***`)!
            - Notice why `body.rfind('@')` works even when a password contains `?`, `,`, `)`, `:`, or `@` AND the database name has no `@`: the host/port/db after `@` never contains `@`, so `rfind('@')` ALWAYS finds the exact userinfo-host boundary! (Guard: if `body` has `?` AFTER `last_at`, only `?` after `last_at` starts the query string.)
   - In `AppState::update_settings` (`src/state.rs:372-384`), also invalidate `"immich_db"` when `immich_url`, `immich_api_key`, `enable_immich_db_rename`, or `immich_db_url` changes:
```rust
        if before.immich_url != cfg.immich_url
            || before.immich_api_key != cfg.immich_api_key
            || before.enable_immich_db_rename != cfg.enable_immich_db_rename
            || before.immich_db_url != cfg.immich_db_url
        {
            conn.remove("immich_db");
        }
```
   - Add an inline unit test in `src/state.rs` verifying `update_settings` invalidates `connection_status["immich_db"]` on `immich_db_url` / `enable_immich_db_rename` / `immich_url` changes.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --test router_limiter_test && cargo test state::tests`
Expected: PASS (all existing + new tests green, `sqlx` compiles cleanly with `tls-rustls-ring-webpki`).

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock src/config.rs src/state.rs tests/router_limiter_test.rs
git commit -m "feat(config): add unofficial Immich DB rename settings and Postgres URL redaction"
```

---

### Task 2: 아이폰 파일명 흡수 계산기 & API 샘플 자산 조회 (`src/targets/immich.rs`)

**Files:**
- Modify: `src/targets/immich.rs:532-635, 825-865, 1145-1175, 1950-2020, 3445-3630`
- Test: `src/targets/immich.rs` (inline unit tests)

**Interfaces:**
- Consumes: `ImmichDuplicateAssetDto`, `DuplicateMergePlan`, `is_iphone_original_filename`, `format_quality_tier`
- Produces:
  - `pub fn is_iphone_original_stem(stem: &str) -> bool`
  - `pub fn extract_canonical_iphone_stem(filename: &str) -> Option<String>`
  - `pub fn is_known_media_extension(ext: &str) -> bool`
  - `pub fn resolve_winner_extension(winner: &ImmichDuplicateAssetDto) -> Option<String>`
  - `pub fn resolve_absorbed_iphone_filename(winner: &ImmichDuplicateAssetDto, losers: &[ImmichDuplicateAssetDto]) -> Option<String>`
  - `DuplicateMergePlan.merged_original_file_name: Option<String>`
  - `ImmichTarget::fetch_single_active_asset_sample(&self) -> Result<Option<(String, Option<String>)>>` (returns `(asset_id, sha1_hex_opt)`)

- [ ] **Step 1: Write failing unit tests in `src/targets/immich.rs`**

Add to `mod tests` in `src/targets/immich.rs`:

```rust
    #[test]
    fn test_resolve_absorbed_iphone_filename_preserves_winner_extension_and_guards_edges() {
        let make_asset = |id: &str, name: &str, path: Option<&str>| ImmichDuplicateAssetDto {
            id: id.to_string(),
            original_file_name: name.to_string(),
            original_path: path.map(str::to_string),
            ..Default::default()
        };

        // 1. PNG Winner + JPEG Loser -> IMG_0208.PNG (keeps Winner lossless extension)
        let w_png = make_asset(
            "w1",
            "P20190422_001527000_D5E04D99.PNG",
            Some("/upload/library/uuid.PNG"),
        );
        let l_jpg = make_asset("l1", "IMG_0208.jpeg", Some("/upload/library/l1.jpeg"));
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_png, &[l_jpg]).as_deref(),
            Some("IMG_0208.PNG")
        );

        // 2. Lowercase img_3434.jpg normalizes prefix to IMG_3434.JPG
        let w_jpg = make_asset(
            "w2",
            "P20251222_155528312_UUID.JPG",
            Some("/upload/library/w2.JPG"),
        );
        let l_lower = make_asset("l2", "img_3434.jpg", None);
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_jpg, &[l_lower]).as_deref(),
            Some("IMG_3434.JPG")
        );

        // 3. Already iPhone Winner -> None
        let w_iphone = make_asset("w3", "IMG_9112.HEIC", Some("/upload/library/w3.HEIC"));
        let l_other = make_asset("l3", "IMG_9113.JPG", None);
        assert_eq!(resolve_absorbed_iphone_filename(&w_iphone, &[l_other]), None);

        // 4. Non-extension dot token (.2) must NOT produce IMG_0208.2
        let w_dot = make_asset("w4", "P20190422_foo_v1.2", None);
        let l_ok = make_asset("l4", "IMG_0208.jpg", None);
        assert_eq!(resolve_absorbed_iphone_filename(&w_dot, &[l_ok.clone()]), None);

        // 5. Path extension mismatch rejects suspicious filename extension
        let w_mismatch = make_asset(
            "w5",
            "P20190422_foo.v1",
            Some("/upload/library/w5.PNG"),
        );
        assert_eq!(resolve_absorbed_iphone_filename(&w_mismatch, &[l_ok]), None);

        // 6. Stem-only legacy API response (no dot on Winner or Loser)
        let w_stem = make_asset("w6", "P20251222_155528312_UUID", Some("/upload/library/w6.JPG"));
        let l_stem = make_asset("l6", "img_3434", Some("/upload/library/l6.JPG"));
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_stem, &[l_stem]).as_deref(),
            Some("IMG_3434")
        );

        // 7. No canonical iPhone loser -> None
        let l_suffixed = make_asset("l7", "IMG_3434+1.JPG", None);
        assert_eq!(resolve_absorbed_iphone_filename(&w_jpg, &[l_suffixed]), None);

        // 8. Partial-hold integration: build_duplicate_merge_plan_with_winner only absorbs verified losers
        let DuplicateGroupEvaluation::Merge(plan) = build_duplicate_merge_plan_with_winner(
            "dup-absorb".to_string(),
            w_png,
            vec![make_asset("l8", "IMG_0208.jpeg", None)],
        ) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.merged_original_file_name.as_deref(), Some("IMG_0208.PNG"));
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test targets::immich::tests::test_resolve_absorbed_iphone_filename`
Expected: FAIL (`resolve_absorbed_iphone_filename` not defined, `merged_original_file_name` field missing).

- [ ] **Step 3: Implement filename absorption resolver and `fetch_single_active_asset_sample` in `src/targets/immich.rs`**

1. Add `pub merged_original_file_name: Option<String>` to `DuplicateMergePlan`.
2. Implement:
```rust
pub fn is_iphone_original_stem(stem: &str) -> bool {
    let Some(prefix) = stem.get(..4) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case("IMG_") {
        return false;
    }
    let digits = &stem[4..];
    (4..=5).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
}

pub fn extract_canonical_iphone_stem(filename: &str) -> Option<String> {
    let name = filename
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim();
    if name.is_empty() {
        return None;
    }
    let stem = match name.split_once('.') {
        Some((s, ext)) => {
            if ext.is_empty()
                || ext.eq_ignore_ascii_case("null")
                || !ext.bytes().all(|b| b.is_ascii_alphanumeric())
            {
                return None;
            }
            s
        }
        None => name,
    };
    if is_iphone_original_stem(stem) {
        Some(format!("IMG_{}", &stem[4..]))
    } else {
        None
    }
}

pub fn is_known_media_extension(ext: &str) -> bool {
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "dng"
            | "cr2"
            | "cr3"
            | "nef"
            | "arw"
            | "orf"
            | "rw2"
            | "pef"
            | "raf"
            | "heic"
            | "heif"
            | "heics"
            | "avif"
            | "jxl"
            | "png"
            | "tif"
            | "tiff"
            | "bmp"
            | "jpg"
            | "jpeg"
            | "webp"
            | "gif"
            | "mov"
            | "mp4"
            | "m4v"
            | "3gp"
            | "mkv"
            | "avi"
            | "webm"
            | "mts"
            | "m2ts"
            | "mpg"
            | "mpeg"
            | "wmv"
            | "flv"
    )
}

pub fn extensions_equivalent(a: &str, b: &str) -> bool {
    let la = a.to_ascii_lowercase();
    let lb = b.to_ascii_lowercase();
    la == lb
        || matches!(
            (la.as_str(), lb.as_str()),
            ("jpg", "jpeg")
                | ("jpeg", "jpg")
                | ("tif", "tiff")
                | ("tiff", "tif")
                | ("heic", "heif")
                | ("heif", "heic")
        )
}

pub fn resolve_winner_extension(winner: &ImmichDuplicateAssetDto) -> Option<String> {
    let name = winner
        .original_file_name
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim();
    let (_, ext) = name.rsplit_once('.')?;
    if ext.is_empty()
        || ext.eq_ignore_ascii_case("null")
        || !ext.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return None;
    }

    if let Some(path_ext) = winner
        .original_path
        .as_deref()
        .and_then(|p| p.trim().rsplit(['/', '\\']).next())
        .and_then(|base| base.rsplit_once('.'))
        .map(|(_, e)| e.trim())
        .filter(|e| !e.is_empty() && e.bytes().all(|b| b.is_ascii_alphanumeric()))
    {
        if !extensions_equivalent(ext, path_ext) {
            return None;
        }
    } else if !is_known_media_extension(ext) {
        return None;
    }

    Some(ext.to_string())
}

pub fn resolve_absorbed_iphone_filename(
    winner: &ImmichDuplicateAssetDto,
    losers: &[ImmichDuplicateAssetDto],
) -> Option<String> {
    if extract_canonical_iphone_stem(&winner.original_file_name).is_some() {
        return None;
    }
    let loser_stem = losers
        .iter()
        .find_map(|l| extract_canonical_iphone_stem(&l.original_file_name))?;

    let winner_base = winner
        .original_file_name
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim();

    let candidate = if winner_base.contains('.') {
        let winner_ext = resolve_winner_extension(winner)?;
        format!("{}.{}", loser_stem, winner_ext)
    } else {
        loser_stem
    };

    if candidate == winner_base {
        None
    } else {
        Some(candidate)
    }
}
```
3. Wire `let merged_original_file_name = resolve_absorbed_iphone_filename(&winner, &losers);` inside `build_duplicate_merge_plan_with_winner` and populate it in `DuplicateMergePlan`.
4. Add `ImmichTarget::fetch_single_active_asset_sample(&self) -> Result<Option<(String, Option<String>)>>` calling `POST /api/search/metadata` with `json!({ "page": 1, "size": 1, "withArchived": true })`, returning `items.into_iter().next().filter(|a| !a.id.trim().is_empty()).map(|a| (a.id, decode_immich_checksum_to_hex(a.checksum.as_deref())))`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test targets::immich::tests`
Expected: PASS (all `targets::immich::tests` green).

- [ ] **Step 5: Commit**

```bash
git add src/targets/immich.rs
git commit -m "feat(immich): compute absorbed canonical iPhone filename preserving winner extension"
```

---

### Task 3: Immich PostgreSQL 격리 모듈 (`src/immich_db.rs`)

**Files:**
- Create: `src/immich_db.rs`
- Modify: `src/lib.rs:1-15` (export `pub mod immich_db;`)
- Test: `src/immich_db.rs` (inline unit tests)

**Interfaces:**
- Consumes: `sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions}`, `crate::state::redact_sensitive_urls`, `crate::targets::immich::{extensions_equivalent, is_known_media_extension, ImmichTarget}`
- Produces (public in `crate::immich_db`):
  - `pub struct ImmichAssetTableSchema { pub table_name: String, pub stores_extension: bool, pub can_update_updated_at: bool, pub checksum_is_bytea: bool }`
  - `pub enum ImmichDbRenameError { RowMismatch { asset_id: String, expected_db_value: String }, Infrastructure(String) }` (implements `Display`, `std::error::Error`)
  - `pub struct ImmichFilenameRollbackRecord { ... }`
  - `pub trait ImmichFilenameUpdater: Send + Sync`
  - `pub fn detect_stores_extension_from_samples(samples: &[(String, String)]) -> Result<bool>`
  - `pub fn format_db_filename_value(api_filename: &str, stores_extension: bool) -> Result<String>`
  - `pub fn append_rollback_record(path: &Path, record: &ImmichFilenameRollbackRecord) -> Result<()>`
  - `pub struct ImmichDbClient` with:
    - `pub async fn connect_and_verify(db_url: &str, immich_target: Option<&ImmichTarget>, rollback_log_path: PathBuf) -> Result<(Self, String)>`
    - `impl ImmichFilenameUpdater for ImmichDbClient`

- [ ] **Step 1: Create `src/immich_db.rs` with failing unit tests first (export in `src/lib.rs`)**

Add `pub mod immich_db;` to `src/lib.rs` and write tests inside `src/immich_db.rs` covering:
1. `detect_stores_extension_from_samples`:
   - extensioned samples (`IMG_0001.JPG`, `/lib/u.jpeg`) → `Ok(true)`
   - stem-only samples (`IMG_0001`, `/lib/u.JPG`) → `Ok(false)`
   - empty / inconclusive samples → `Err(...)`
2. `format_db_filename_value`:
   - `("IMG_3434.JPG", true)` → `Ok("IMG_3434.JPG")`
   - `("IMG_3434.JPG", false)` → `Ok("IMG_3434")`
   - `("IMG_3434", false)` → `Ok("IMG_3434")`
   - `("   ", true)` → `Err(...)`
3. `append_rollback_record`: writes 2 JSONL lines to a `tempfile::TempDir`, reads back both lines and verifies exact fields.
4. `connect_and_verify` with invalid scheme (`http://localhost:5432/immich`) returns sanitized error without leaking URL credentials.

- [ ] **Step 2: Run test to verify it fails before implementation**

Run: `cargo test immich_db::tests`
Expected: FAIL (unimplemented stubs / compile error).

- [ ] **Step 3: Implement `src/immich_db.rs`**

Implement all pure helpers and `ImmichDbClient`:
- `validate_pg_url(db_url: &str) -> Result<PgConnectOptions>`:
  - Rejects empty string or non-`postgres://`/`postgresql://` scheme.
  - Parses via `PgConnectOptions::from_str(trimmed).map_err(|_| anyhow!("Immich PostgreSQL URL 형식이 올바르지 않습니다 (예: postgres://user:pass@host:5432/immich?sslmode=disable)"))`.
- `connect_and_verify(db_url, immich_target, rollback_log_path)`:
  1. Build pool: `PgPoolOptions::new().max_connections(2).acquire_timeout(Duration::from_secs(5)).connect_with(opts).await` (sanitize error via `redact_sensitive_urls`).
  2. Check read-write primary:
     - `SELECT pg_is_in_recovery()` → if `true`, return error `"연결된 PostgreSQL 서버가 읽기 전용 복제본(Standby) 상태입니다."`.
     - `SHOW transaction_read_only` → if `!val.eq_ignore_ascii_case("off")`, return error `"PostgreSQL 세션이 읽기 전용(transaction_read_only) 상태입니다."`.
  3. Query `information_schema.columns` (`table_schema = 'public' AND table_name IN ('asset', 'assets')`) to detect `table_name` (prefer `"asset"` over `"assets"`, strictly matched against `&["asset", "assets"]`), required columns (`id`, `originalFileName`, `originalPath`), optional columns (`updatedAt`, `createdAt`, `checksum`, `checksum_is_bytea`).
  4. Query OID-based privileges via `pg_catalog.pg_class` + `pg_catalog.pg_namespace` (`nspname = 'public'`) + `pg_catalog.pg_attribute`:
     - `has_table_privilege(current_user, c.oid, 'SELECT')`
     - `has_column_privilege(current_user, c.oid, a_orig.attnum, 'UPDATE')`
     - Optional `updatedAt` `has_column_privilege(current_user, c.oid, a_upd.attnum, 'UPDATE')`
  5. Deterministic sample query (`ORDER BY "createdAt" DESC LIMIT 20` if `has_created_at`, else `ORDER BY id DESC LIMIT 20`) → `detect_stores_extension_from_samples`.
  6. If `Some(target) = immich_target`: call `target.fetch_single_active_asset_sample().await?`:
     - If `Some((sample_id, sample_sha1))`:
       - Query Postgres (`encode(checksum, 'hex')` if `checksum_is_bytea`, else `checksum::text`) `WHERE id = $1::uuid`.
       - If row not found OR (both SHA-1 present and hex mismatch) → return error `"연결된 PostgreSQL DB가 현재 Immich 서버의 DB와 일치하지 않습니다(다른 인스턴스 또는 복제 스냅샷 DB 의심)."`.
  7. Return `(ImmichDbClient { pool, schema, rollback_log_path }, summary_msg)`.
- `ImmichFilenameUpdater::rename_asset_original_file_name`:
  - Formats `old_db_value` and `new_db_value` via `format_db_filename_value`.
  - Runs inside `let mut tx = self.pool.begin().await.map_err(|e| Infrastructure(redact(&e)))?;`
  - Executes `UPDATE "public"."{table}" SET "originalFileName" = $1 [, "updatedAt" = NOW()] WHERE id = $2::uuid AND "originalFileName" = $3`.
  - If `result.rows_affected() != 1`: rollback tx and return `Err(ImmichDbRenameError::RowMismatch { asset_id, expected_db_value: old_db_value })`.
  - `tx.commit().await.map_err(|e| Infrastructure(redact(&e)))?;`
  - Best-effort `append_rollback_record(&self.rollback_log_path, &record)` (log to stderr on failure without failing the already-committed rename).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test immich_db::tests`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/immich_db.rs src/lib.rs
git commit -m "feat(immich-db): add isolated Postgres verifier, updater, and JSONL rollback log"
```

---

### Task 4: 3단계 파이프라인 · 단건 수동 병합 · Circuit-Breaker 통합 (`src/pipeline.rs`, `src/duplicate_merge.rs`)

**Files:**
- Modify: `src/duplicate_merge.rs:81-95, 206-350`
- Modify: `src/pipeline.rs:2385-2540, 2570-2645, 3290-3485`
- Test: `tests/pipeline_integration_test.rs`

**Interfaces:**
- Consumes: `crate::immich_db::{ImmichDbClient, ImmichDbRenameError, ImmichFilenameUpdater}`, `DuplicateMergePlan.merged_original_file_name`
- Produces:
  - `DuplicateMergeGroupEntry`: adds `#[serde(default, skip_serializing_if = "Option::is_none")] pub target_file_name: Option<String>` and `#[serde(default, skip_serializing_if = "Option::is_none")] pub renamed_from: Option<String>`
  - `pub enum DuplicateMergeExecutionError { GroupHeld(anyhow::Error), DbInfrastructure(String) }`
  - `pub async fn execute_duplicate_merge_plan_with_updater(..., filename_updater: Option<&dyn ImmichFilenameUpdater>) -> std::result::Result<Option<String>, DuplicateMergeExecutionError>`
  - Existing `pub async fn execute_duplicate_merge_plan(...) -> Result<()>` preserved as wrapper calling `execute_duplicate_merge_plan_with_updater(..., None)`

- [ ] **Step 1: Write failing integration tests in `tests/pipeline_integration_test.rs`**

Add 3 integration tests in `tests/pipeline_integration_test.rs`:
1. `test_execute_duplicate_merge_plan_with_updater_success_and_row_mismatch_fail_closed`:
   - Uses `wiremock` for Immich API (`PUT /api/assets`, `DELETE /api/assets`) + a mock `MockFilenameUpdater`:
     - Success mode: asserts `rename_asset_original_file_name` receives `("dup-1", "winner-1", "P20251222_UUID.JPG", "IMG_3434.JPG")`, `DELETE /api/assets` is called once, returns `Ok(Some("IMG_3434.JPG"))`.
     - `RowMismatch` mode: asserts `execute_duplicate_merge_plan_with_updater` returns `Err(DuplicateMergeExecutionError::GroupHeld(_))` and `DELETE /api/assets` is called **0 times** (Fail-Closed).
     - `Infrastructure` mode: asserts `Err(DuplicateMergeExecutionError::DbInfrastructure(_))` and `DELETE /api/assets` is called **0 times**.
2. `test_single_duplicate_merge_dismiss_succeeds_even_when_unofficial_db_unavailable`:
   - Configures `enable_immich_db_rename = true`, `immich_db_url = ""` (unavailable).
   - Calls `execute_single_duplicate_merge_action(..., DuplicateMergeSingleAction::Dismiss, ...)` against `wiremock` (`DELETE /api/duplicates/{id}` returns 204).
   - Asserts `Ok(res)` with `res.resolution == DuplicateMergeResolution::Dismissed`.
   - Calls `execute_single_duplicate_merge_action(..., DuplicateMergeSingleAction::Merge, ...)` and asserts `Err` mentioning DB Preflight failure without calling `DELETE /api/assets`.
3. `test_merge_immich_duplicates_preflight_blocks_when_unofficial_db_unconfigured`:
   - Configures `enable_immich_db_rename = true`, `immich_db_url = ""`.
   - Calls `run_merge_immich_duplicates_with_limit(..., dry_run = true, None)` and asserts immediate `Err` before fetching duplicates.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --test pipeline_integration_test test_execute_duplicate_merge_plan_with_updater`
Expected: FAIL (missing `execute_duplicate_merge_plan_with_updater` / `DuplicateMergeExecutionError`).

- [ ] **Step 3: Implement pipeline & single-action integration**

1. In `src/duplicate_merge.rs`:
   - Add `target_file_name: Option<String>` and `renamed_from: Option<String>` with `#[serde(default, skip_serializing_if = "Option::is_none")]` to `DuplicateMergeGroupEntry`.
   - In `execute_single_duplicate_merge_action`:
     - `DuplicateMergeSingleAction::Dismiss` arm: untouched (NO DB preflight!).
     - `DuplicateMergeSingleAction::Merge` arm:
       - If `cfg.enable_immich_db_rename`: run `ImmichDbClient::connect_and_verify(&cfg.immich_db_url, Some(&immich_target), cfg.immich_filename_rollback_path()).await`. On `Err(err)`, call `state.record_connection_result("immich_db", false, err.to_string()).await` and return `Err(err)`. On `Ok((client, msg))`, call `state.record_connection_result("immich_db", true, msg).await`.
       - Call `execute_duplicate_merge_plan_with_updater(..., db_client.as_ref().map(|c| c as &dyn ImmichFilenameUpdater))`.
       - On `Err(DuplicateMergeExecutionError::DbInfrastructure(msg))`: call `state.record_connection_result("immich_db", false, msg.clone()).await` and return `Err(anyhow!(msg))`.
       - On `Ok(Some(new_name))`: update the in-memory & disk report's `entry.renamed_from = Some(entry.winner.original_file_name.clone())`, `entry.winner.original_file_name = new_name.clone()`, `entry.target_file_name = Some(new_name)`.
2. In `src/pipeline.rs`:
   - Update `build_absorbed_summary(plan, albums_to_join, db_rename_enabled: bool)` to push `format!("파일명(비공식 DB)={}", name)` when `db_rename_enabled` and `plan.merged_original_file_name` is `Some(ref name)`.
   - Implement `execute_duplicate_merge_plan_with_updater`:
     - Steps 1–4: existing official API calls (metadata, live photo link, albums, tags).
     - Step 5: if `let (Some(updater), Some(ref new_name)) = (filename_updater, &plan.merged_original_file_name)`:
       - Call `updater.rename_asset_original_file_name(&plan.duplicate_id, &plan.winner.id, &plan.winner.original_file_name, new_name).await`
       - On `Err(ImmichDbRenameError::RowMismatch { .. })`: return `Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(...)))`
       - On `Err(ImmichDbRenameError::Infrastructure(msg))`: return `Err(DuplicateMergeExecutionError::DbInfrastructure(msg))`
     - Steps 6–8: existing loser live-photo unlink, `trash_assets`, and local SQLite remap. Return `Ok(applied_new_name)`.
   - In `run_merge_immich_duplicates_with_limit`:
     - Preflight before `get_duplicates()`: if `config.enable_immich_db_rename`:
       - Call `ImmichDbClient::connect_and_verify(&config.immich_db_url, Some(&immich_target), config.immich_filename_rollback_path()).await`.
       - On `Err(err)`: call `state.record_connection_result("immich_db", false, err.to_string()).await` and return `Err(err)`.
       - On `Ok((client, msg))`: call `state.record_connection_result("immich_db", true, msg).await` and keep `db_client = if dry_run { None } else { Some(client) }`.
     - Populate `target_file_name: if config.enable_immich_db_rename { plan.merged_original_file_name.clone() } else { None }` on Dry-run & completed report entries.
     - On `Err(DuplicateMergeExecutionError::DbInfrastructure(msg))`:
       - Record `state.record_connection_result("immich_db", false, msg.clone()).await`, emit `LogLevel::Error` explaining Circuit-Breaker stop, persist partial report of already-processed entries, and return `Err(anyhow!("비공식 Immich DB 연결 오류로 중복 병합을 즉시 중단했습니다(Circuit-Breaker): {}", msg))`.
     - On `Ok(Some(new_name))`: set `renamed_from = Some(old_name)` and `winner.original_file_name = new_name` in the persisted report entry.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --test pipeline_integration_test` (outside sandbox if `wiremock` needs loopback on Windows)
Expected: PASS (all existing + 3 new integration tests green).

- [ ] **Step 5: Commit**

```bash
git add src/pipeline.rs src/duplicate_merge.rs tests/pipeline_integration_test.rs
git commit -m "feat(repair): integrate unofficial Immich DB filename absorption with fail-closed and circuit-breaker"
```

---

### Task 5: 웹 API 연결 검증 · 동기 Preflight 가드 (`src/web.rs`)

**Files:**
- Modify: `src/web.rs:129-265, 1471-1525`
- Test: `tests/web_api_test.rs`

**Interfaces:**
- Consumes: `crate::immich_db::ImmichDbClient`, `crate::targets::immich::ImmichTarget`, `AppState::record_connection_result`
- Produces:
  - `verify_single_service(&state, "immich_db")` (early-return `Some(ServiceConnectionStatus { verified: false, ok: false, message: "비활성화 상태", checked_at: None })` when disabled without map pollution)
  - `verify_all_configured(&state)` includes `"immich_db"` last when `enable_immich_db_rename == true`
  - `POST /api/jobs/repair` (`mode: "immich_duplicates"`) synchronous Preflight (`400 Bad Request` on empty DB URL, `502 Bad Gateway` on failed DB verification)

- [ ] **Step 1: Write failing web API tests in `tests/web_api_test.rs`**

Add test `test_immich_db_connection_verify_disabled_and_repair_sync_preflight`:
1. `POST /api/connections/test?service=immich_db` when `enable_immich_db_rename == false`:
   - Asserts `200 OK`, `results.immich_db.verified == false`, `connections` does NOT contain `"immich_db"`.
2. `POST /api/settings` with `{ enable_immich_db_rename: true, immich_url: "http://127.0.0.1:2283", immich_api_key: "k" }` (no `immich_db_url`):
   - `POST /api/jobs/repair` with `{ mode: "immich_duplicates", dry_run: true }` → asserts synchronous **`400 Bad Request`** (NOT `202 Accepted`!), `job_state` remains `Idle`.
   - `GET /api/status` → asserts `config_summary.enable_immich_db_rename == true`, `config_summary.immich_db_configured == false`, and `readiness.targets_ready` is NOT blocked by `immich_db`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --test web_api_test test_immich_db_connection_verify_disabled_and_repair_sync_preflight`
Expected: FAIL (`400 알 수 없는 서비스: immich_db` / `202 Accepted`).

- [ ] **Step 3: Implement `"immich_db"` verification and synchronous Preflight in `src/web.rs`**

1. In `verify_single_service` (`src/web.rs:129-236`):
   - Handle `"immich_db"` explicitly BEFORE the trailing `record_connection_result`:
```rust
        "immich_db" => {
            if !cfg.enable_immich_db_rename {
                state.connection_status.write().await.remove("immich_db");
                return Some(ServiceConnectionStatus {
                    verified: false,
                    ok: false,
                    message: "비공식 Immich DB 파일명 흡수 비활성화 상태".to_string(),
                    checked_at: None,
                });
            }
            if cfg.immich_db_url.trim().is_empty() {
                (false, "Immich PostgreSQL URL이 설정되지 않았습니다.".to_string())
            } else {
                let immich_target = if !cfg.immich_url.trim().is_empty()
                    && !cfg.immich_api_key.trim().is_empty()
                {
                    let immich_limiter = RateLimiter::new(cfg.rate_limit_rps, 1);
                    Some(ImmichTarget::new_with_client(
                        cfg.immich_url.clone(),
                        cfg.immich_api_key.clone(),
                        state.http_client.clone(),
                        immich_limiter,
                    ))
                } else {
                    None
                };
                match ImmichDbClient::connect_and_verify(
                    &cfg.immich_db_url,
                    immich_target.as_ref(),
                    cfg.immich_filename_rollback_path(),
                )
                .await
                {
                    Ok((_client, msg)) => (true, msg),
                    Err(e) => (false, e.to_string()),
                }
            }
        }
```
2. In `verify_all_configured` (`src/web.rs:244-252`): add `("immich_db", cfg.enable_immich_db_rename)` as the **last** item in `candidates`.
3. In `start_repair_job` (`src/web.rs:1507`, BEFORE acquiring `state.job_state.write().await`):
```rust
    if req.mode == RepairMode::ImmichDuplicates && cfg.enable_immich_db_rename {
        if cfg.immich_db_url.trim().is_empty() {
            return error_response(
                StatusCode::BAD_REQUEST,
                "비공식 Immich DB 파일명 흡수가 활성화되어 있지만 PostgreSQL URL이 설정되지 않았습니다. 연동 설정에서 DB URL을 입력하거나 옵션을 꺼 주세요.",
            );
        }
        match verify_single_service(&state, "immich_db").await {
            Some(v) if v.ok => {}
            Some(v) => {
                return error_response(
                    StatusCode::BAD_GATEWAY,
                    format!(
                        "비공식 Immich DB 사전 검증 실패로 3단계 병합을 차단했습니다: {}",
                        v.message
                    ),
                );
            }
            None => {
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "비공식 Immich DB 사전 검증을 실행할 수 없습니다.",
                );
            }
        }
    }
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --test web_api_test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/web.rs tests/web_api_test.rs
git commit -m "feat(web): add immich_db connection verification and sync preflight guard"
```

---

### Task 6: 비공식 UI 인디케이터 · 버튼 차단 가드 · 운영 문서 (`src/ui.html`, `README.md`, `.env.example`)

**Files:**
- Modify: `src/ui.html:1346-1357, 1437-1464, 2203-2278, 2740-2785, 3925-4056`
- Modify: `README.md:50-55`
- Modify: `.env.example:18-22`
- Test: `tests/web_api_test.rs`

**Interfaces:**
- Consumes: `/api/status` (`config_summary.enable_immich_db_rename`, `immich_db_configured`, `immich_db_target_hint`, `connections.immich_db`), `/api/settings` (`verify_service: "immich_db"`, `clear_immich_db_url: true`), `DuplicateMergeGroupEntry` (`target_file_name`, `renamed_from`)
- Produces: UI controls `#cfgEnableImmichDbRename`, `#badgeImmichDb`, `#immichDbFieldsBody`, `#cfgImmichDbUrl`, `#btnClearImmichDbUrl`, `#connMsgImmichDb`, `#saveImmichDbBtn`, `#dupMergeDbIndicator`, `#dupMergeModalDbBanner`

- [ ] **Step 1: Add UI regression assertions in `tests/web_api_test.rs`**

Extend `test_ui_html_contains_3_tab_log_console_and_no_forbidden_tokens` (or add a dedicated test) verifying `UI_HTML` contains:
- `id="cfgEnableImmichDbRename"`
- `id="badgeImmichDb"`
- `id="saveImmichDbBtn"`
- `id="dupMergeDbIndicator"`
- `"비공식"`
- Still contains zero forbidden emojis and zero `linear-gradient(`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --test web_api_test test_ui_html`
Expected: FAIL (missing new element IDs in `src/ui.html`).

- [ ] **Step 3: Implement UI controls, indicators, button guards, and docs**

1. **Immich 카드 하단 비공식 DB 섹션 (`src/ui.html:1458-1463`)**:
   - 점선 구분선 아래 헤더: `아이폰 파일명 DB 직접 흡수 (3단계 병합)` + `<span class="role-tag" style="color:var(--warn);border-color:var(--warn);">비공식 · 실험적</span>` + `#cfgEnableImmichDbRename` 체크박스 + `#badgeImmichDb` 상태 칩.
   - 접히는 본문 `#immichDbFieldsBody`: 비공식 경고 안내 박스(`originalFileName`만 수정, `originalPath` 및 Live Photo `.MOV` 미수정, `/data/immich_filename_rollback.jsonl` 기록, TrueNAS `?sslmode=disable` 힌트), `#cfgImmichDbUrl` 비밀번호 입력창, 저장된 경우 노출되는 `#btnClearImmichDbUrl` (`clearImmichDbUrl()`).
   - 접힘 안내 `#immichDbDisabledNote` (체크 해제 시 표시).
   - **항상 노출되는 Footer** (본문 바깥): `#connMsgImmichDb` + `#saveImmichDbBtn` (`onclick="saveAndVerifyCard('immich_db')"`).
2. **3단계 중복 병합 카드 (`src/ui.html:1346-1357`)**:
   - `#dupMergeDbIndicator` 추가: `enable_immich_db_rename`이 켜진 경우:
     - `connections.immich_db && connections.immich_db.ok`: 초록 칩 `비공식 DB 파일명 흡수: 수정 가능` + 메시지 요약 (`escapeHtml`)
     - 그 외: 경고 배너 `비공식 DB 파일명 흡수: DB 접근 불가 — 연동 설정에서 DB 수정 권한을 확인하거나 옵션을 꺼 주세요.` + `<button class="link-btn" onclick="selectMainTab('settings')">연동 설정으로 이동</button>`
   - **버튼 비활성화 가드**: `const dbRenameBlocked = Boolean(c.enable_immich_db_rename && !(conn.immich_db && conn.immich_db.ok));`
     - `btnMergeDupDryRun.disabled = isBusy || dbRenameBlocked;`
     - `btnMergeDupExecute.disabled = isBusy || dbRenameBlocked;`
3. **3단계 비교 리포트 모달 (`src/ui.html:3925-4056`)**:
   - 모달 상단 `#dupMergeModalDbBanner`: 비공식 DB 옵션 활성 상태 및 `수정 가능`/`접근 불가` 표시.
   - 단건 버튼 영역: `[중복 아님 (Immich 해제)]`는 `isBusy`에만 비활성화, `[병합 실행]`/`[수동 강제 병합]`은 `isBusy || dbRenameBlocked`로 비활성화.
   - Winner 박스 아래: `entry.renamed_from`이 있으면 `파일명 변경됨(비공식 DB): ${old} → ${new}`, 미완료이면서 `entry.target_file_name`이 있으면 `파일명 변경 예정(비공식 DB): ${cur} → ${target}` 표시(`escapeHtml` 적용).
   - `executeDupMergeSingleAction` 실패(`!res.ok`) 시 `await fetchStatus();` 호출해 Circuit-Breaker로 바뀐 `connections.immich_db` 상태를 즉시 UI에 동기화.
4. **`README.md` 및 `.env.example`**:
   - `.env.example`: `ENABLE_IMMICH_DB_RENAME=false`, `IMMICH_DB_URL=` 주석 예시(`?sslmode=disable`) 추가.
   - `README.md`: 3단계 중복 병합 항목에 비공식 DB 파일명 흡수 옵션, 롤백 로그 경로(`/data/immich_filename_rollback.jsonl`), Storage Template Migration 안내 추가.

- [ ] **Step 4: Run full test suite**

Run: `cargo test`
Expected: PASS (all unit + integration + UI regression tests green, zero compiler warnings).

- [ ] **Step 5: Commit**

```bash
git add src/ui.html README.md .env.example tests/web_api_test.rs
git commit -m "feat(ui): add unofficial Immich DB status indicator, disable guards, and docs"
```
