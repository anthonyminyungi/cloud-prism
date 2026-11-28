# 실행 로그 영속화 · 작업 이력 · 실시간 관측성 개선 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `cloud-prism`의 실행 로깅 시스템을 개선해 진행 노이즈와 중요 로그를 분리하고, 중요 이벤트를 `stdout`과 SQLite(`event_logs` / `job_runs`)에 경량 영속화하며, 웹 UI에서 로컬 시간대·레벨 필터·SSE 재연결 백필·작업 이력 드릴다운을 제공한다.

**Architecture:** 기존 `sync_state.db`(SQLite WAL, `busy_timeout = 5s`)에 `event_logs`(2,000건 보존)와 `job_runs`(200건 보존) 2개 테이블을 비파괴 추가하고, `AppState`의 이벤트 발행 경로를 `emit_progress_throttled()`(SSE 전용)와 `emit_log_internal()`(URL 쿼리 마스킹 + SQLite + `recent_logs` + `stdout` + SSE)로 분리한다. 5개 작업 진입점(Web 3곳, 스케줄러, CLI)은 `JobRunGuard`로 수명주기를 추적하고, 웹 UI 하단 콘솔은 3탭(`실시간 로그` | `작업 이력` | `실패 항목`)과 `GET /api/logs`·`GET /api/job-runs`로 동작한다.

**Tech Stack:** Rust (`tokio`, `axum`, `sea-orm`, `sqlx`, `chrono`, `serde`), SQLite WAL, Vanilla HTML/JS (`src/ui.html`), `wiremock` / `tower::ServiceExt` 통합 테스트.

## Global Constraints
- 설계서 기준: `docs/superpowers/specs/2026-11-29-execution-logging-design.md` (v2).
- SQLite `event_logs` 보존 상한은 `2,000`건(`id % 100 == 0` 주기 + 기동 시 1회 정리), `job_runs` 보존 상한은 `200`건, 인메모리 `MAX_RECENT_LOGS`는 `200`건이다.
- `emit_progress_throttled()`는 SSE(`event_tx`)에만 발행하며 `recent_logs`, SQLite, `stdout`에는 절대 기록하지 않는다.
- 로깅/이력 DB 쓰기가 실패해도 메인 이주·삭제 파이프라인은 절대 중단시키지 않고 `eprintln!` 폴백 후 계속 진행한다.
- 영구 저장·`stdout` 출력 전 `redact_sensitive_urls()`로 `http(s)://...` 뒤 쿼리스트링을 `?***`로 마스킹한다.
- 모든 새 UI 문자열은 `escapeHtml()`로 이스케이프하며, `src/ui.html`에 이모지(`📦`, `🚀` 등)와 `linear-gradient(`를 사용하지 않는다(`tests/web_api_test.rs` 회귀 가드 준수).
- 기존 `AppState::new(db, config)` 동기 시그니처를 유지해 기존 단위·통합 테스트 호환성을 깨지 않는다.

---

## File Structure

| 파일 | 역할 |
| :--- | :--- |
| `src/db.rs` | `busy_timeout(5s)`, `event_log_entity`, `job_run_entity`, `EventLogRecord`, `JobRunRecord`, `EventLogInsert`, 로그/작업이력 CRUD·정리·복구 메서드 |
| `src/state.rs` | `EventKind`, `LogLevel`, `JobRunStatus`, `redact_sensitive_urls`, 확장 `ProgressEvent`, `AppState` 로그/이력 파이프라인 및 `JobRunGuard` |
| `src/pipeline.rs` | 청크 진행 로그 `emit_progress_throttled` 전환, 경고/오류 `emit_warn`/`emit_error` 승격, `spawn_auto_sync_scheduler` `JobRunGuard` 연동 |
| `src/web.rs` | `GET /api/logs`, `GET /api/job-runs`, `start_job`/`start_repair_job`/`fetch_takeout_url` `JobRunGuard` 연동, 단건 액션 `emit_detached_log` 전환 |
| `src/main.rs` | `Serve` 기동 시 `state.initialize_log_state().await` 호출, CLI 서브커맨드 `JobRunGuard` 연동 |
| `src/takeout_reconcile.rs`, `src/trash_audit.rs`, `src/duplicate_merge.rs` | 단건 수동 복원/삭제 액션 `emit_detached_log` 전환 및 실패 지점 `emit_warn`/`emit_error` 승격 |
| `src/ui.html` | `formatLogTime`, `seenLogIds`/`lastSeenLogId`, SSE `kind` 분리 및 재연결 백필, `[전체 | 경고·오류]` DB 기반 필터, `[화면 지우기]`, `[작업 이력]` 탭 및 `run_id` 아코디언 |
| `tests/db_test.rs`, `tests/pipeline_integration_test.rs`, `tests/web_api_test.rs` | 각 계층 TDD 단위·통합 테스트 |

---

### Task 1: SQLite `event_logs` & `job_runs` 영속 계층 (`src/db.rs`)

**Files:**
- Modify: `src/db.rs:1-250` (imports, entities, `connect`, `init_schema`) 및 파일 하단 메서드 추가
- Test: `tests/db_test.rs`

**Interfaces:**
- Consumes: `sea_orm`, `sqlx::sqlite::SqliteConnectOptions`, `chrono::Utc`
- Produces (public in `crate::db`):
  - `pub const MAX_PERSISTED_EVENT_LOGS: u64 = 2000;`
  - `pub const MAX_PERSISTED_JOB_RUNS: u64 = 200;`
  - `pub type EventLogRecord = event_log_entity::Model;`
  - `pub type JobRunRecord = job_run_entity::Model;`
  - `pub struct EventLogInsert { pub run_id: Option<i64>, pub timestamp: String, pub source: String, pub state: String, pub level: String, pub current_file: Option<String>, pub message: String }`
  - `CheckpointDB::insert_event_log(&self, entry: &EventLogInsert) -> Result<i64>`
  - `CheckpointDB::prune_old_event_logs(&self) -> Result<u64>`
  - `CheckpointDB::get_event_logs(&self, level: Option<&str>, run_id: Option<i64>, after_id: Option<i64>, limit: u64) -> Result<Vec<EventLogRecord>>`
  - `CheckpointDB::create_job_run(&self, trigger: &str, job_type: &str, source: &str, dry_run: bool) -> Result<i64>`
  - `CheckpointDB::finish_job_run(&self, run_id: i64, status: &str, processed_count: i64, error_count: i64, summary: Option<&str>) -> Result<()>`
  - `CheckpointDB::recover_interrupted_runs(&self, triggers: &[&str]) -> Result<u64>`
  - `CheckpointDB::get_recent_job_runs(&self, limit: u64) -> Result<Vec<JobRunRecord>>`

- [ ] **Step 1: Write the failing DB tests in `tests/db_test.rs`**

Append to `tests/db_test.rs`:

```rust
#[tokio::test]
async fn test_event_logs_insert_filter_after_id_and_prune() {
    use mybox_immich_sync::db::{EventLogInsert, MAX_PERSISTED_EVENT_LOGS};

    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let run_id = db.create_job_run("web", "auto", "mybox", false).await.unwrap();

    let id1 = db
        .insert_event_log(&EventLogInsert {
            run_id: Some(run_id),
            timestamp: "2026-11-29T00:00:01Z".to_string(),
            source: "mybox".to_string(),
            state: "scanning".to_string(),
            level: "info".to_string(),
            current_file: None,
            message: "스캔 시작".to_string(),
        })
        .await
        .unwrap();
    let id2 = db
        .insert_event_log(&EventLogInsert {
            run_id: Some(run_id),
            timestamp: "2026-11-29T00:00:02Z".to_string(),
            source: "mybox".to_string(),
            state: "syncing".to_string(),
            level: "warn".to_string(),
            current_file: Some("a.jpg".to_string()),
            message: "경고 메시지".to_string(),
        })
        .await
        .unwrap();
    let id3 = db
        .insert_event_log(&EventLogInsert {
            run_id: None,
            timestamp: "2026-11-29T00:00:03Z".to_string(),
            source: "system".to_string(),
            state: "idle".to_string(),
            level: "error".to_string(),
            current_file: None,
            message: "오류 메시지".to_string(),
        })
        .await
        .unwrap();

    // All logs returned in ascending id order
    let all = db.get_event_logs(None, None, None, 50).await.unwrap();
    assert_eq!(all.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id1, id2, id3]);

    // level="warn" returns warn + error
    let warn_up = db.get_event_logs(Some("warn"), None, None, 50).await.unwrap();
    assert_eq!(warn_up.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id2, id3]);

    // level="error" returns error only
    let err_only = db.get_event_logs(Some("error"), None, None, 50).await.unwrap();
    assert_eq!(err_only.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id3]);

    // run_id filter isolates logs for that run
    let by_run = db.get_event_logs(None, Some(run_id), None, 50).await.unwrap();
    assert_eq!(by_run.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id1, id2]);

    // after_id filter returns strictly newer logs in ascending order
    let backfill = db.get_event_logs(None, None, Some(id1), 50).await.unwrap();
    assert_eq!(backfill.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id2, id3]);

    // Insert beyond MAX_PERSISTED_EVENT_LOGS and verify prune keeps exact cap
    for i in 0..(MAX_PERSISTED_EVENT_LOGS + 25) {
        db.insert_event_log(&EventLogInsert {
            run_id: None,
            timestamp: "2026-11-29T00:01:00Z".to_string(),
            source: "mybox".to_string(),
            state: "syncing".to_string(),
            level: "info".to_string(),
            current_file: None,
            message: format!("msg {}", i),
        })
        .await
        .unwrap();
    }
    let _ = db.prune_old_event_logs().await.unwrap();
    let remaining = db.get_event_logs(None, None, None, 5000).await.unwrap();
    assert!(remaining.len() <= 500); // limit clamped to 500
    // Verify oldest id was pruned
    assert!(remaining.first().unwrap().id > id3);
}

#[tokio::test]
async fn test_job_runs_lifecycle_recover_scoped_and_prune() {
    use mybox_immich_sync::db::MAX_PERSISTED_JOB_RUNS;

    let db = CheckpointDB::connect(":memory:").await.unwrap();

    let web_running = db.create_job_run("web", "auto", "mybox", false).await.unwrap();
    let sched_running = db.create_job_run("scheduler", "auto", "mybox", false).await.unwrap();
    let cli_running = db.create_job_run("cli", "repair:audit_trash", "repair", true).await.unwrap();
    let web_done = db.create_job_run("web", "delete", "mybox", true).await.unwrap();
    db.finish_job_run(web_done, "completed", 12, 0, Some("삭제 드라이런 완료"))
        .await
        .unwrap();

    // Recover only web + scheduler running rows; cli running and web completed must stay untouched
    let recovered = db.recover_interrupted_runs(&["web", "scheduler"]).await.unwrap();
    assert_eq!(recovered, 2);

    let runs = db.get_recent_job_runs(20).await.unwrap();
    let find = |id: i64| runs.iter().find(|r| r.id == id).unwrap();
    assert_eq!(find(web_running).status, "interrupted");
    assert!(find(web_running).finished_at.is_some());
    assert_eq!(find(sched_running).status, "interrupted");
    assert_eq!(find(cli_running).status, "running");
    assert_eq!(find(web_done).status, "completed");
    assert_eq!(find(web_done).processed_count, 12);
    assert_eq!(find(web_done).summary.as_deref(), Some("삭제 드라이런 완료"));

    // Prune keeps <= MAX_PERSISTED_JOB_RUNS
    for _ in 0..(MAX_PERSISTED_JOB_RUNS + 10) {
        db.create_job_run("web", "scan", "mybox", false).await.unwrap();
    }
    let capped = db.get_recent_job_runs(500).await.unwrap();
    assert_eq!(capped.len(), MAX_PERSISTED_JOB_RUNS as usize);
}
```

- [ ] **Step 2: Run DB test to verify compilation fails (Red)**

Run: `cargo test --test db_test test_event_logs_insert_filter_after_id_and_prune`
Expected: FAIL with unresolved imports `EventLogInsert`, `MAX_PERSISTED_EVENT_LOGS`, `create_job_run`, etc.

- [ ] **Step 3: Implement `event_log_entity`, `job_run_entity`, `busy_timeout(5s)`, and DB methods in `src/db.rs`**

In `src/db.rs`:
1. Add constants:
```rust
pub const MAX_PERSISTED_EVENT_LOGS: u64 = 2000;
const EVENT_LOG_PRUNE_EVERY: i64 = 100;
pub const MAX_PERSISTED_JOB_RUNS: u64 = 200;
```
2. Add `event_log_entity` and `job_run_entity` SeaORM modules:
```rust
pub mod event_log_entity {
    use sea_orm::entity::prelude::*;
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
    #[sea_orm(table_name = "event_logs")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = true)]
        pub id: i64,
        pub run_id: Option<i64>,
        pub timestamp: String,
        pub source: String,
        pub state: String,
        pub level: String,
        pub current_file: Option<String>,
        pub message: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod job_run_entity {
    use sea_orm::entity::prelude::*;
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
    #[sea_orm(table_name = "job_runs")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = true)]
        pub id: i64,
        pub trigger: String,
        pub job_type: String,
        pub source: String,
        pub dry_run: bool,
        pub status: String,
        pub started_at: String,
        pub finished_at: Option<String>,
        pub processed_count: i64,
        pub error_count: i64,
        pub summary: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub type EventLogRecord = event_log_entity::Model;
pub type JobRunRecord = job_run_entity::Model;

#[derive(Debug, Clone)]
pub struct EventLogInsert {
    pub run_id: Option<i64>,
    pub timestamp: String,
    pub source: String,
    pub state: String,
    pub level: String,
    pub current_file: Option<String>,
    pub message: String,
}
```
3. In `CheckpointDB::connect`, add `.busy_timeout(std::time::Duration::from_secs(5))` onto `SqliteConnectOptions`.
4. In `CheckpointDB::init_schema`, create `event_log_entity::Entity`, `job_run_entity::Entity`, and 3 indexes:
   - `idx_event_logs_run_id (run_id)`
   - `idx_event_logs_level_id (level, id)`
   - `idx_job_runs_status (status)`
5. Implement `insert_event_log`, `prune_old_event_logs`, `get_event_logs`, `create_job_run`, `finish_job_run`, `recover_interrupted_runs`, `get_recent_job_runs`:

```rust
    pub async fn insert_event_log(&self, entry: &EventLogInsert) -> Result<i64> {
        let active = event_log_entity::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            run_id: Set(entry.run_id),
            timestamp: Set(entry.timestamp.clone()),
            source: Set(entry.source.clone()),
            state: Set(entry.state.clone()),
            level: Set(entry.level.clone()),
            current_file: Set(entry.current_file.clone()),
            message: Set(entry.message.clone()),
        };
        let inserted = event_log_entity::Entity::insert(active)
            .exec(&self.conn)
            .await?;
        let new_id = inserted.last_insert_id;
        if new_id > 0 && new_id % EVENT_LOG_PRUNE_EVERY == 0 {
            let _ = self.prune_old_event_logs().await;
        }
        Ok(new_id)
    }

    pub async fn prune_old_event_logs(&self) -> Result<u64> {
        let cutoff = event_log_entity::Entity::find()
            .order_by_desc(event_log_entity::Column::Id)
            .offset(Some(MAX_PERSISTED_EVENT_LOGS.saturating_sub(1)))
            .limit(Some(1))
            .one(&self.conn)
            .await?;
        let Some(row) = cutoff else {
            return Ok(0);
        };
        let res = event_log_entity::Entity::delete_many()
            .filter(event_log_entity::Column::Id.lt(row.id))
            .exec(&self.conn)
            .await?;
        Ok(res.rows_affected)
    }

    pub async fn get_event_logs(
        &self,
        level: Option<&str>,
        run_id: Option<i64>,
        after_id: Option<i64>,
        limit: u64,
    ) -> Result<Vec<EventLogRecord>> {
        let clamped_limit = limit.clamp(1, 500);
        let mut query = event_log_entity::Entity::find();

        if let Some(lv) = level.map(str::trim).filter(|s| !s.is_empty() && *s != "all") {
            match lv {
                "warn" => {
                    query = query.filter(event_log_entity::Column::Level.is_in(["warn", "error"]));
                }
                "error" => {
                    query = query.filter(event_log_entity::Column::Level.eq("error"));
                }
                other => {
                    query = query.filter(event_log_entity::Column::Level.eq(other));
                }
            }
        }
        if let Some(rid) = run_id {
            query = query.filter(event_log_entity::Column::RunId.eq(rid));
        }

        if let Some(after) = after_id {
            let rows = query
                .filter(event_log_entity::Column::Id.gt(after))
                .order_by_asc(event_log_entity::Column::Id)
                .limit(Some(clamped_limit))
                .all(&self.conn)
                .await?;
            Ok(rows)
        } else {
            let mut rows = query
                .order_by_desc(event_log_entity::Column::Id)
                .limit(Some(clamped_limit))
                .all(&self.conn)
                .await?;
            rows.reverse();
            Ok(rows)
        }
    }

    pub async fn create_job_run(
        &self,
        trigger: &str,
        job_type: &str,
        source: &str,
        dry_run: bool,
    ) -> Result<i64> {
        let now = Utc::now().to_rfc3339();
        let active = job_run_entity::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            trigger: Set(trigger.to_string()),
            job_type: Set(job_type.to_string()),
            source: Set(source.to_string()),
            dry_run: Set(dry_run),
            status: Set("running".to_string()),
            started_at: Set(now),
            finished_at: Set(None),
            processed_count: Set(0),
            error_count: Set(0),
            summary: Set(None),
        };
        let inserted = job_run_entity::Entity::insert(active)
            .exec(&self.conn)
            .await?;
        let new_id = inserted.last_insert_id;

        if let Some(cutoff) = job_run_entity::Entity::find()
            .order_by_desc(job_run_entity::Column::Id)
            .offset(Some(MAX_PERSISTED_JOB_RUNS.saturating_sub(1)))
            .limit(Some(1))
            .one(&self.conn)
            .await?
        {
            let _ = job_run_entity::Entity::delete_many()
                .filter(job_run_entity::Column::Id.lt(cutoff.id))
                .exec(&self.conn)
                .await;
        }

        Ok(new_id)
    }

    pub async fn finish_job_run(
        &self,
        run_id: i64,
        status: &str,
        processed_count: i64,
        error_count: i64,
        summary: Option<&str>,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        job_run_entity::Entity::update_many()
            .col_expr(job_run_entity::Column::Status, Expr::value(status))
            .col_expr(job_run_entity::Column::FinishedAt, Expr::value(Some(now)))
            .col_expr(
                job_run_entity::Column::ProcessedCount,
                Expr::value(processed_count),
            )
            .col_expr(job_run_entity::Column::ErrorCount, Expr::value(error_count))
            .col_expr(
                job_run_entity::Column::Summary,
                Expr::value(summary.map(str::to_string)),
            )
            .filter(job_run_entity::Column::Id.eq(run_id))
            .exec(&self.conn)
            .await?;
        Ok(())
    }

    pub async fn recover_interrupted_runs(&self, triggers: &[&str]) -> Result<u64> {
        if triggers.is_empty() {
            return Ok(0);
        }
        let now = Utc::now().to_rfc3339();
        let trigger_list: Vec<String> = triggers.iter().map(|s| (*s).to_string()).collect();
        let res = job_run_entity::Entity::update_many()
            .col_expr(job_run_entity::Column::Status, Expr::value("interrupted"))
            .col_expr(job_run_entity::Column::FinishedAt, Expr::value(Some(now)))
            .col_expr(
                job_run_entity::Column::Summary,
                Expr::value(Some("프로세스 비정상 종료 또는 재시작으로 중단됨".to_string())),
            )
            .filter(job_run_entity::Column::Status.eq("running"))
            .filter(job_run_entity::Column::Trigger.is_in(trigger_list))
            .exec(&self.conn)
            .await?;
        Ok(res.rows_affected)
    }

    pub async fn get_recent_job_runs(&self, limit: u64) -> Result<Vec<JobRunRecord>> {
        let clamped_limit = limit.clamp(1, MAX_PERSISTED_JOB_RUNS);
        let rows = job_run_entity::Entity::find()
            .order_by_desc(job_run_entity::Column::Id)
            .limit(Some(clamped_limit))
            .all(&self.conn)
            .await?;
        Ok(rows)
    }
```

- [ ] **Step 4: Run DB tests to verify pass (Green)**

Run: `cargo test --test db_test`
Expected: PASS (all existing and 2 new tests pass).

---

### Task 2: `AppState` 이벤트 파이프라인 분리 · URL 마스킹 · `stdout` 미러링 · `JobRunGuard` (`src/state.rs`)

**Files:**
- Modify: `src/state.rs:1-376`
- Test: `tests/pipeline_integration_test.rs`

**Interfaces:**
- Consumes: Task 1 DB methods (`insert_event_log`, `prune_old_event_logs`, `get_event_logs`, `create_job_run`, `finish_job_run`, `recover_interrupted_runs`)
- Produces (public in `crate::state`):
  - `pub const MAX_RECENT_LOGS: usize = 200;`
  - `pub enum EventKind { Log, Progress }`
  - `pub enum LogLevel { Info, Warn, Error }` (`as_str`, `as_upper`)
  - `pub enum JobRunStatus { Completed, Stopped, Failed, Interrupted }` (`as_str`)
  - `pub fn redact_sensitive_urls(input: &str) -> String`
  - `pub struct JobRunGuard` (`pub async fn finish(mut self, result_ok: bool, processed_override: Option<i64>, explicit_summary: Option<String>)`)
  - `AppState::initialize_log_state(&self)`
  - `AppState::start_job_run(self: &Arc<Self>, trigger: &str, job_type: &str, source: &str, dry_run: bool) -> JobRunGuard`
  - `AppState::emit_event(&self, source, state, current_file, message)` (keeps existing signature, `LogLevel::Info`)
  - `AppState::emit_warn(&self, source, state, current_file, message)`
  - `AppState::emit_error(&self, source, state, current_file, message)`
  - `AppState::emit_detached_log(&self, level: LogLevel, source, state, current_file, message)`
  - `AppState::finish_job_error(&self, source, message)`
  - `AppState::emit_progress_throttled(...)` (SSE-only `EventKind::Progress`)

- [ ] **Step 1: Write failing integration tests in `tests/pipeline_integration_test.rs`**

Append to `tests/pipeline_integration_test.rs`:

```rust
#[tokio::test]
async fn test_logging_pipeline_separation_redaction_hydration_and_job_run_guard() {
    use mybox_immich_sync::config::AppConfig;
    use mybox_immich_sync::db::CheckpointDB;
    use mybox_immich_sync::state::{
        redact_sensitive_urls, AppState, EventKind, JobState, LogLevel,
    };
    use tempfile::TempDir;

    // 1. URL query redaction preserves host/path and masks query params
    assert_eq!(
        redact_sensitive_urls("다운로드 실패: https://takeout.google.com/dl/file.zip?authuser=0&token=secret123 (403)"),
        "다운로드 실패: https://takeout.google.com/dl/file.zip?*** (403)"
    );
    assert_eq!(
        redact_sensitive_urls("일반 메시지 (URL 없음)"),
        "일반 메시지 (URL 없음)"
    );

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("log_state.db");
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let mut rx = state.event_tx.subscribe();

    // 2. Start a JobRun and emit progress + info + error + detached log
    let guard = state.start_job_run("web", "auto", "mybox", false).await;
    state.begin_phase("mybox", JobState::Syncing, 10).await;
    state
        .emit_progress_throttled("mybox", JobState::Syncing, Some("p1.jpg".to_string()), || {
            "처리 중: /p1.jpg".to_string()
        })
        .await;
    let prog_ev = rx.recv().await.unwrap();
    assert_eq!(prog_ev.kind, EventKind::Progress);
    assert!(prog_ev.id.is_none());
    // Progress ticks MUST NOT pollute recent_logs or SQLite event_logs
    assert!(state.recent_logs.read().await.is_empty());
    assert!(state.db.get_event_logs(None, None, None, 50).await.unwrap().is_empty());

    state
        .emit_error(
            "mybox",
            JobState::Syncing,
            Some("bad.jpg".to_string()),
            "오류: https://example.com/dl?sig=secret_token 실패",
        )
        .await;
    let err_ev = rx.recv().await.unwrap();
    assert_eq!(err_ev.kind, EventKind::Log);
    assert_eq!(err_ev.level, LogLevel::Error);
    assert!(err_ev.id.is_some());
    assert!(err_ev.run_id.is_some());
    assert!(err_ev.message.contains("https://example.com/dl?***"));
    assert!(!err_ev.message.contains("secret_token"));

    // Detached log during an active job must have run_id = None
    state
        .emit_detached_log(LogLevel::Info, "takeout", JobState::Syncing, None, "설정 저장")
        .await;
    let det_ev = rx.recv().await.unwrap();
    assert_eq!(det_ev.run_id, None);

    state.finish_job("mybox", "동기화 요약 완료").await;
    guard.finish(true, Some(7), None).await;

    let runs = state.db.get_recent_job_runs(10).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, "completed");
    assert_eq!(runs[0].processed_count, 7);
    assert_eq!(runs[0].error_count, 1);
    assert_eq!(runs[0].summary.as_deref(), Some("동기화 요약 완료"));

    // 3. Simulate restart with an orphaned running web job + new AppState hydration
    let orphan_id = state.db.create_job_run("web", "sync", "mybox", false).await.unwrap();
    let db2 = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state2 = AppState::new(db2, cfg);
    state2.initialize_log_state().await;

    let hydrated = state2.recent_logs.read().await;
    assert!(hydrated.len() >= 3); // error + detached + finish + recovery warn
    let runs2 = state2.db.get_recent_job_runs(10).await.unwrap();
    let orphan = runs2.iter().find(|r| r.id == orphan_id).unwrap();
    assert_eq!(orphan.status, "interrupted");
}
```

- [ ] **Step 2: Run test to verify failure (Red)**

Run: `cargo test --test pipeline_integration_test test_logging_pipeline_separation_redaction_hydration_and_job_run_guard`
Expected: FAIL with missing `redact_sensitive_urls`, `EventKind`, `LogLevel`, `start_job_run`, `emit_error`, etc.

- [ ] **Step 3: Implement `src/state.rs` logging pipeline, redaction, `stdout` mirroring, and `JobRunGuard`**

Key implementation details in `src/state.rs`:
1. Set `pub const MAX_RECENT_LOGS: usize = 200;`.
2. Add `EventKind`, `LogLevel`, `JobRunStatus`, and `redact_sensitive_urls(input: &str) -> String`:
```rust
pub fn redact_sensitive_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find("http://").into_iter().chain(rest.find("https://")).min() {
        out.push_str(&rest[..idx]);
        let after = &rest[idx..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | ']' | '"' | '\'' | '>' | ','))
            .unwrap_or(after.len());
        let url = &after[..end];
        if let Some(q) = url.find('?') {
            out.push_str(&url[..q]);
            out.push_str("?***");
        } else {
            out.push_str(url);
        }
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}
```
3. Extend `ProgressEvent` with `id: Option<i64>`, `run_id: Option<i64>`, `kind: EventKind`, `level: LogLevel` (all with `#[serde(default)]`).
4. Add atomic/lock fields on `AppState`:
   - `pub active_run_id: AtomicI64`
   - `pub active_run_errors: AtomicU64`
   - `pub active_run_stopped: AtomicBool`
   - `pub active_run_last_summary: RwLock<Option<String>>`
5. Implement `initialize_log_state(&self)`:
   - Recover `web`/`scheduler` running rows via `self.db.recover_interrupted_runs(&["web", "scheduler"]).await`.
   - Call `self.db.prune_old_event_logs().await`.
   - Load latest `MAX_RECENT_LOGS` rows via `self.db.get_event_logs(None, None, None, MAX_RECENT_LOGS as u64).await` and populate `self.recent_logs` (mapping `EventLogRecord` -> `ProgressEvent` with `kind: EventKind::Log`).
   - If `recovered > 0`, call `self.emit_detached_log(LogLevel::Warn, "system", JobState::Idle, None, format!("이전 비정상 종료로 미완료된 작업 {}건을 '중단됨'으로 복구했습니다.", recovered)).await`.
6. Update `request_stop(&self)`:
   - Set `self.active_run_stopped.store(true, Ordering::SeqCst);`
   - Emit via `self.emit_warn(&source, JobState::Stopping, None, ...)` instead of `emit_event`.
7. Update `finish_job` and add `finish_job_error`:
   - Both store `msg_str` into `*self.active_run_last_summary.write().await = Some(msg_str.clone())`.
   - `finish_job` calls `self.emit_event(...)`; `finish_job_error` calls `self.emit_error(...)`.
8. Implement `emit_log_internal`, `emit_event`, `emit_warn`, `emit_error`, `emit_detached_log`:
   - Redact URLs in `message`.
   - Compute `run_id`: `if attach_active_run && source != "system" { let id = self.active_run_id.load(Ordering::SeqCst); (id > 0).then_some(id) } else { None }`.
   - If `run_id.is_some() && level == LogLevel::Error`, increment `self.active_run_errors`.
   - Persist via `self.db.insert_event_log(&EventLogInsert { ... }).await`; on `Err(e)` print `eprintln!("[event_logs DB write failed] {}", e)` and keep `id = None`.
   - Push to `self.recent_logs` (cap `MAX_RECENT_LOGS`).
   - Mirror 1 line to `stdout`: `println!("[{}] [{}] [{}] {}", chrono::Local::now().format("%Y-%m-%d %H:%M:%S"), level.as_upper(), source, ev.message);`
   - Broadcast `let _ = self.event_tx.send(ev);`.
9. Update `emit_progress_throttled`:
   - After CAS succeeds, update `self.current_file` if `Some`, build `ProgressEvent` with `id: None`, `run_id: active_run_id`, `kind: EventKind::Progress`, `level: LogLevel::Info`, and call `let _ = self.event_tx.send(ev);` **ONLY** (do NOT call `emit_event`, do NOT touch DB/recent_logs/stdout).
10. Implement `start_job_run` and `JobRunGuard`:
    - `start_job_run(self: &Arc<Self>, trigger, job_type, source, dry_run) -> JobRunGuard`: resets `processed_files`, `active_run_errors`, `active_run_stopped`, `active_run_last_summary`; calls `self.db.create_job_run(...)` (on Err, logs `eprintln!` and returns guard with `run_id: None`).
    - `JobRunGuard::finish(mut self, result_ok: bool, processed_override: Option<i64>, explicit_summary: Option<String>)`: computes `status` (`Failed` if `!result_ok`, else `Stopped` if `active_run_stopped`, else `Completed`), clears `active_run_id` to `0`, persists via `finish_job_run`.
    - `Drop for JobRunGuard`: if not finished and `run_id.is_some()`, resets `active_run_id` to `0` and spawns async `finish_job_run(rid, "interrupted", ...)` if `tokio::runtime::Handle::try_current().is_ok()`.

- [ ] **Step 4: Run integration test to verify pass (Green)**

Run: `cargo test --test pipeline_integration_test test_logging_pipeline_separation_redaction_hydration_and_job_run_guard`
Expected: PASS.

---

### Task 3: 진행성 스팸 정리 · 경고/오류 레벨 승격 · 단건 액션 `detached` 격리

**Files:**
- Modify: `src/web.rs` (단건 액션 `emit_detached_log`, `fetch_takeout_url` 10MB 진행 로그 `emit_progress_throttled`)
- Modify: `src/pipeline.rs` (200건 청크 진행 로그 `emit_progress_throttled`, 파일 오류·삭제 실패·ZIP 자동 삭제 보류·스케줄러 오류 `emit_warn`/`emit_error`)
- Modify: `src/takeout_reconcile.rs`, `src/trash_audit.rs`, `src/duplicate_merge.rs` (단건 복원/삭제 `emit_detached_log`, 실패/리포트 저장 실패 `emit_warn`/`emit_error`)

**Interfaces:**
- Consumes: Task 2 helpers (`emit_progress_throttled`, `emit_warn`, `emit_error`, `emit_detached_log`, `finish_job_error`, `LogLevel`)
- Produces: Clean log-level semantics and noise-free `event_logs` across all workers and handlers.

- [ ] **Step 1: Update `src/web.rs` single-shot actions & `fetch_takeout_url` chunk logs**
  - `set_takeout_path` (~L464), `update_settings` (~L518), `upload_takeout_zip` (~L702), `delete_takeout_archive` (~L796), `cleanup_takeout_archives` (~L856): switch `emit_event` → `emit_detached_log(LogLevel::Info, ...)`.
  - `fetch_takeout_url` 10MB chunk loop (~L1134-1154): switch `emit_event` → `emit_progress_throttled` so 50GB download does not flood SQLite with 5,000 rows.

- [ ] **Step 2: Update `src/pipeline.rs` progress noise and warn/error call sites**
  - Chunk progress loop at `run_restore_immich_trashed_movs_with_limit` (~L4902): switch `emit_event` → `emit_progress_throttled`.
  - Upgrade warning sites to `emit_warn`: ZIP auto-delete skipped/deferred reasons (`cleanup_takeout_archives_after_sync` ~L504-L596), partial delete verification skips (~L1219-L1254).
  - Upgrade error sites to `emit_error`: `sync_single_file` transfer failure (~L779), delete failure (~L1342), repair/broken-asset/album-move per-item errors, scheduler error (`finish_job_error` at ~L4995, ~L5004).

- [ ] **Step 3: Update `src/takeout_reconcile.rs`, `src/trash_audit.rs`, `src/duplicate_merge.rs`**
  - Single-action handlers (`execute_single_takeout_trash_restore` in `src/takeout_reconcile.rs:1395`, `execute_single_trash_action` in `src/trash_audit.rs:2193`, `execute_single_duplicate_merge_action` in `src/duplicate_merge.rs:367`): switch to `emit_detached_log(LogLevel::Info, ...)` (and `emit_detached_log(LogLevel::Warn, ...)` on report-save errors).
  - Batch failure logs inside `trash_audit.rs` (~L2017, ~L2051, ~L2073) and `takeout_reconcile.rs` (~L483): switch failure cases to `emit_error` / `emit_warn`.

- [ ] **Step 4: Run existing test suite to verify zero regressions**

Run: `cargo test`
Expected: PASS.

---

### Task 4: 5개 작업 진입점 `JobRunGuard` 연동 & 기동 초기화 (`src/web.rs`, `src/pipeline.rs`, `src/main.rs`)

**Files:**
- Modify: `src/web.rs` (`fetch_takeout_url`, `start_job`, `start_repair_job`)
- Modify: `src/pipeline.rs` (`spawn_auto_sync_scheduler`)
- Modify: `src/main.rs` (`Commands::Serve`, `Auto`, `Scan`, `Sync`, `Delete`, `Repair`)
- Test: `tests/web_api_test.rs`

**Interfaces:**
- Consumes: `AppState::initialize_log_state`, `AppState::start_job_run`, `JobRunGuard::finish`, `AppState::finish_job_error`
- Produces: Every Web / Scheduler / CLI job creates exactly 1 `job_runs` record per source/run with accurate `processed_count`, `error_count`, `status`, and `summary`.

- [ ] **Step 1: Refactor `fetch_takeout_url` background task (`src/web.rs:1073-1215`)**
  - Start `let run_guard = state.start_job_run("web", "takeout_fetch", "takeout", false).await;` before spawning (or immediately at task start).
  - Structure download + validate + atomic rename inside an inner `async { ... } -> Result<u64, String>` (returning `Ok(written)` or `Err(msg)`), handling `is_stopping()` cleanly:
    - Stopped: `state_clone.finish_job("takeout", msg).await; run_guard.finish(true, Some(0), Some(msg)).await;`
    - Error: `state_clone.finish_job_error("takeout", msg).await; run_guard.finish(false, Some(0), Some(msg)).await;`
    - Success: `state_clone.finish_job("takeout", msg).await; run_guard.finish(true, Some(1), Some(msg)).await;`

- [ ] **Step 2: Wire `start_job` (`src/web.rs:1310-1373`) per-source `JobRunGuard`**
  - Inside `for (idx, (source, pipeline)) in pipelines.into_iter().enumerate()`:
    - Create `let run_guard = state_clone.start_job_run("web", mode_str, &source, dry_run).await;`
    - On `Ok(_)`: `run_guard.finish(true, None, None).await;`
    - On `Err(err)`: call `state_clone.finish_job_error(&source, err_msg).await;` and `run_guard.finish(false, None, Some(err_msg)).await;`.

- [ ] **Step 3: Wire `start_repair_job` (`src/web.rs:1496-1577`)**
  - Determine `job_type = format!("repair:{}", repair_mode_str(mode))` and `source = if mode == RepairMode::TakeoutReconcile { "takeout" } else { "repair" }`.
  - Create `let run_guard = state_clone.start_job_run("web", &job_type, source, dry_run).await;`
  - On `Ok(count)`: `run_guard.finish(true, Some(count as i64), None).await;`
  - On `Err(err)`: call `state_clone.finish_job_error(source, err_msg).await;` and `run_guard.finish(false, Some(0), Some(err_msg)).await;`.

- [ ] **Step 4: Wire `spawn_auto_sync_scheduler` (`src/pipeline.rs:4969-5008`)**
  - Inside `for src_key in &sources`: create `let run_guard = state.start_job_run("scheduler", "auto", src_key, false).await;`.
  - On `Ok(_)`: `run_guard.finish(true, None, None).await;`
  - On `Err(err)`: `state.finish_job_error(src_key, msg).await; run_guard.finish(false, None, Some(msg)).await;`.

- [ ] **Step 5: Wire `src/main.rs` (`Serve` hydration + CLI `JobRunGuard`)**
  - In `Commands::Serve`: call `state.initialize_log_state().await;` before `spawn_auto_sync_scheduler` and `axum::serve`.
  - In CLI `Auto`, `Scan`, `Sync`, `Delete`, `Repair`: wrap execution with `let guard = state.start_job_run("cli", ..., ..., dry_run).await;` and finish with `Ok(count)` / `Err(e)` before propagating `?`.

- [ ] **Step 6: Verify build and tests**

Run: `cargo test`
Expected: PASS.

---

### Task 5: REST API (`GET /api/logs`, `GET /api/job-runs`) & API 통합 테스트 (`src/web.rs`, `tests/web_api_test.rs`)

**Files:**
- Modify: `src/web.rs` (`build_router`, `get_logs`, `get_job_runs`)
- Test: `tests/web_api_test.rs`

**Interfaces:**
- Consumes: `CheckpointDB::get_event_logs`, `CheckpointDB::get_recent_job_runs`
- Produces:
  - `GET /api/logs?level=<all|warn|error>&run_id=<i64>&after_id=<i64>&limit=<u64>` → `{ "logs": [EventLogRecord ...] }`
  - `GET /api/job-runs?limit=<u64>` → `{ "runs": [JobRunRecord ...] }`

- [ ] **Step 1: Write failing Web API tests in `tests/web_api_test.rs`**

Append to `tests/web_api_test.rs`:

```rust
#[tokio::test]
async fn test_logs_and_job_runs_api_endpoints() {
    use mybox_immich_sync::state::LogLevel;

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("api_logs.db");
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    let guard = state.start_job_run("web", "sync", "mybox", false).await;
    state
        .emit_event("mybox", JobState::Syncing, None, "동기화 시작")
        .await;
    state
        .emit_warn("mybox", JobState::Syncing, None, "속도 제한 경고")
        .await;
    state
        .emit_error("mybox", JobState::Syncing, Some("a.jpg".to_string()), "전송 실패")
        .await;
    guard.finish(true, Some(5), Some("동기화 완료".to_string())).await;

    // 1. GET /api/job-runs returns newest run
    let runs_resp = app
        .clone()
        .oneshot(Request::builder().uri("/api/job-runs?limit=10").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(runs_resp.status(), StatusCode::OK);
    let runs_json: Value = serde_json::from_slice(
        &to_bytes(runs_resp.into_body(), usize::MAX).await.unwrap(),
    )
    .unwrap();
    assert_eq!(runs_json["runs"].as_array().unwrap().len(), 1);
    let run_id = runs_json["runs"][0]["id"].as_i64().unwrap();
    assert_eq!(runs_json["runs"][0]["trigger"], "web");
    assert_eq!(runs_json["runs"][0]["status"], "completed");
    assert_eq!(runs_json["runs"][0]["processed_count"], 5);
    assert_eq!(runs_json["runs"][0]["error_count"], 1);

    // 2. GET /api/logs?level=warn returns warn + error only
    let warn_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/logs?level=warn&run_id={}", run_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(warn_resp.status(), StatusCode::OK);
    let warn_json: Value = serde_json::from_slice(
        &to_bytes(warn_resp.into_body(), usize::MAX).await.unwrap(),
    )
    .unwrap();
    let warn_logs = warn_json["logs"].as_array().unwrap();
    assert_eq!(warn_logs.len(), 2);
    assert_eq!(warn_logs[0]["level"], "warn");
    assert_eq!(warn_logs[1]["level"], "error");

    // 3. GET /api/logs?after_id=<warn_id> returns only strictly newer logs
    let warn_id = warn_logs[0]["id"].as_i64().unwrap();
    let after_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/logs?after_id={}", warn_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_resp.status(), StatusCode::OK);
    let after_json: Value = serde_json::from_slice(
        &to_bytes(after_resp.into_body(), usize::MAX).await.unwrap(),
    )
    .unwrap();
    let after_logs = after_json["logs"].as_array().unwrap();
    assert_eq!(after_logs.len(), 1);
    assert_eq!(after_logs[0]["level"], "error");

    // 4. GET /api/status recent_logs includes id, kind, level, run_id
    state
        .emit_detached_log(LogLevel::Info, "system", JobState::Idle, None, "시스템 로그")
        .await;
    let status_resp = app
        .clone()
        .oneshot(Request::builder().uri("/api/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value = serde_json::from_slice(
        &to_bytes(status_resp.into_body(), usize::MAX).await.unwrap(),
    )
    .unwrap();
    let recent = status_json["recent_logs"].as_array().unwrap();
    assert_eq!(recent.len(), 4);
    assert_eq!(recent[0]["kind"], "log");
    assert_eq!(recent[3]["run_id"], Value::Null);
}
```

- [ ] **Step 2: Run test to verify failure (Red)**

Run: `cargo test --test web_api_test test_logs_and_job_runs_api_endpoints`
Expected: FAIL with 404 Not Found on `/api/job-runs`.

- [ ] **Step 3: Implement `GET /api/logs` and `GET /api/job-runs` in `src/web.rs`**

In `build_router`:
```rust
        .route("/api/logs", get(get_logs))
        .route("/api/job-runs", get(get_job_runs))
```

Handlers:
```rust
#[derive(Debug, Deserialize)]
struct LogsQuery {
    level: Option<String>,
    run_id: Option<i64>,
    after_id: Option<i64>,
    limit: Option<u64>,
}

async fn get_logs(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LogsQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(200).clamp(1, 500);
    match state
        .db
        .get_event_logs(q.level.as_deref(), q.run_id, q.after_id, limit)
        .await
    {
        Ok(logs) => (StatusCode::OK, Json(json!({ "logs": logs }))).into_response(),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

#[derive(Debug, Deserialize)]
struct JobRunsQuery {
    limit: Option<u64>,
}

async fn get_job_runs(
    State(state): State<Arc<AppState>>,
    Query(q): Query<JobRunsQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    match state.db.get_recent_job_runs(limit).await {
        Ok(runs) => (StatusCode::OK, Json(json!({ "runs": runs }))).into_response(),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}
```

- [ ] **Step 4: Run Web API tests to verify pass (Green)**

Run: `cargo test --test web_api_test`
Expected: PASS.

---

### Task 6: Web UI 3탭 콘솔 (`[실시간 로그]` · `[작업 이력]` · `[실패 항목]`) & 전체 회귀 검증 (`src/ui.html`)

**Files:**
- Modify: `src/ui.html` (CSS ~L715-760, HTML `#sharedViewerPanel` ~L1511-1531, JS `switchViewerTab`/`appendLog`/`fetchStatus`/`connectSSE` ~L1630-1760, ~L2425-2435, ~L3893-3948)
- Test: `tests/web_api_test.rs` (HTML 구조 assertion 추가)

**Interfaces:**
- Consumes: `GET /api/status` (`recent_logs` with `id`, `kind`, `level`, `run_id`), `GET /api/logs`, `GET /api/job-runs`, `GET /api/events` (SSE)
- Produces:
  - 3-tab viewer panel: `#tabLogsBtn`, `#tabRunsBtn`, `#tabFailuresBtn`
  - Filter controls: `#logFilterAllBtn`, `#logFilterWarnBtn`, `#clearLogsBtn` (`화면 지우기`)
  - `#jobRunsView` + `#jobRunsList` with click-to-expand `run_id` accordion logs
  - `formatLogTime(isoOrDate)` unified local-time formatter
  - `seenLogIds` + `lastSeenLogId` + SSE `onopen` reconnect backfill (`after_id`)

- [ ] **Step 1: Add UI structure assertions in `tests/web_api_test.rs`**

In `test_web_dashboard_connection_and_job_lifecycle` (around line 150 of `tests/web_api_test.rs`), add assertions:
```rust
    assert!(html.contains("id=\"tabRunsBtn\""));
    assert!(html.contains("id=\"jobRunsView\""));
    assert!(html.contains("id=\"logFilterWarnBtn\""));
    assert!(html.contains("화면 지우기"));
    assert!(html.contains("/api/job-runs"));
    assert!(html.contains("/api/logs"));
```

- [ ] **Step 2: Run UI assertion test to verify failure (Red)**

Run: `cargo test --test web_api_test test_web_dashboard_connection_and_job_lifecycle`
Expected: FAIL on `id="tabRunsBtn"`.

- [ ] **Step 3: Implement CSS, HTML, and JS in `src/ui.html`**
  1. **CSS** (no `linear-gradient(`, theme variables only):
     - `.log-line[data-level="warn"] { color: var(--warn); }`
     - `.log-line[data-level="error"] { color: var(--err); }`
     - `.log-level-badge` (compact `[WARN]` / `[ERROR]` tag for warn/error lines)
     - `.log-toolbar` (flex gap for `[전체]` `[경고·오류]` `[화면 지우기]`)
     - `.run-row`, `.run-row-head`, `.run-badge` (`ok` / `warn` / `err` / `muted`), `.run-logs-drawer` (accordion panel showing run-scoped logs)
  2. **HTML (`#sharedViewerPanel`)**:
     - Tabs: `[실시간 로그]` (`#tabLogsBtn`), `[작업 이력]` (`#tabRunsBtn`), `[실패 항목]` (`#tabFailuresBtn`)
     - Toolbar (`#logToolbar`): `[전체]` (`#logFilterAllBtn`), `[경고·오류]` (`#logFilterWarnBtn`), `[화면 지우기]` (`#clearLogsBtn`)
     - Views: `#logConsole`, `#jobRunsView` (`<div id="jobRunsList"></div>`), `#failureView`
  3. **JS**:
     - State variables: `let activeViewerTab = 'logs'; let logLevelFilter = 'all'; let seenLogIds = new Set(); let lastSeenLogId = 0; let sseConnectedOnce = false; let expandedRunIds = new Set();`
     - `formatLogTime(isoOrDate)`: parses `Date`, returns `HH:MM:SS` if same local calendar day as `new Date()`, else `MM-DD HH:MM:SS` (24h zero-padded).
     - `formatDuration(startedAt, finishedAt)`: returns `진행 중`, `N초`, `M분 S초`, `H시간 M분`.
     - `appendLog(timeOrIso, msg, level = 'info', logId = null)`:
       - If `logId != null`: if `seenLogIds.has(logId)` return; `seenLogIds.add(logId); if (logId > lastSeenLogId) lastSeenLogId = logId;`
       - If `logLevelFilter === 'warn' && level === 'info'` return (prevents hidden `info` rows from evicting visible `warn`/`error` rows under 200-line DOM cap).
       - Render `.log-line` with `data-level` and `[${formatLogTime(timeOrIso)}]` (if already formatted string like `'시스템'`, preserve as-is).
     - `setLogLevelFilter(level)`: updates button `.active`, sets `logLevelFilter`, fetches `GET /api/logs?level=${level}&limit=200`, resets `#logConsole` & `seenLogIds`, renders returned logs.
     - `clearLogs()`: clears `#logConsole.innerHTML = ''` (keeps `lastSeenLogId` so SSE reconnect won't re-dump cleared history).
     - `switchViewerTab(tab)`: toggles `logs` | `runs` | `failures`, shows `#logToolbar` only on `logs`, calls `fetchJobRuns()` when switching to `runs`.
     - `fetchJobRuns()` & `toggleRunLogs(runId)`: fetches `GET /api/job-runs?limit=50`, escapes all fields with `escapeHtml()`, binds click handler via `data-run-id` (no inline string injection), lazy-loads `GET /api/logs?run_id=${runId}&limit=200` on expand.
     - `connectSSE()`:
       - On `es.onopen`: if `sseConnectedOnce && lastSeenLogId > 0`, fetch `GET /api/logs?after_id=${lastSeenLogId}&level=${logLevelFilter}&limit=200` and append any missed logs; set `sseConnectedOnce = true`.
       - On `es.onmessage`: always update top progress bar / `currentFileLabel` / speed / ETA / status dot; call `appendLog(ev.timestamp, ev.message || '', ev.level || 'info', ev.id ?? null)` **only when `ev.kind !== 'progress'`**. When `ev.state === 'idle'` and `activeViewerTab === 'runs'`, trigger `fetchJobRuns()`.
     - Update all existing local error `appendLog(new Date().toLocaleTimeString(), ...)` calls to `appendLog(new Date(), ..., 'error')`.

- [ ] **Step 4: Run full test suite and clippy verification (Green)**

Run:
```bash
cargo test
cargo clippy --all-targets -- -D warnings
```
Expected: All tests PASS, 0 warnings, 0 errors.
