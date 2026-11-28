# 실행 로그 영속화 · 작업 이력 · 실시간 관측성 개선 설계서

- **작성일**: 2026-11-29 (비판적 리뷰 반영 v2)
- **대상 모듈**: `src/db.rs`, `src/state.rs`, `src/web.rs`, `src/pipeline.rs`, `src/main.rs`, `src/ui.html`, `src/takeout_reconcile.rs`, `src/trash_audit.rs`, `src/duplicate_merge.rs`, `tests/db_test.rs`, `tests/web_api_test.rs`, `tests/pipeline_integration_test.rs`
- **목표**: 단일 TrueNAS SCALE 컨테이너 규모와 ZFS 쓰기 최소화 원칙을 유지하면서, **(1) 진행 노이즈와 중요 로그의 분리**, **(2) `stdout`(`docker logs`/CLI) 실시간 가시성 확보**, **(3) SQLite 기반 중요 이벤트 로그 및 작업 실행 이력 영속화**, **(4) 웹 UI 시간대 통일·레벨 강조·필터/재연결 안정화·작업 이력 드릴다운**을 구현한다.

---

## 1. 핵심 설계 원칙

1. **진행 틱과 중요 로그의 엄격한 분리**
   - 250ms 간격의 고빈도 진행 이벤트(`emit_progress_throttled`)는 `kind = "progress"`로 **SSE 브로드캐스트 전용**으로만 발행한다.
   - 기존에 루프 안에서 `emit_event`로 발행되던 청크 단위 진행 알림(`fetch_takeout_url`의 10MB 수신 로그, `pipeline.rs`의 200건 청크 진행 로그 등)도 모두 `emit_progress_throttled`로 전환해 `event_logs` 도배와 불필요한 ZFS 디스크 쓰기를 차단한다.
   - `recent_logs`, SQLite `event_logs`, `stdout`에는 **중요 이벤트(`kind = "log"`: 작업 시작/완료, 요약, 경고, 오류, 설정 변경, 삭제/복원 결과 등)**만 기록한다.
2. **단일 컨테이너·ZFS 친화적 경량 영속화 & 민감정보 보호**
   - 별도 로깅 데몬이나 회전 로그 파일 없이 기존 `sync_state.db`(SQLite WAL, `busy_timeout = 5s`)에 `event_logs`(최대 2,000건)와 `job_runs`(최대 200건) 2개 테이블만 추가한다.
   - 영구 저장·`stdout` 출력 전 메시지 내 `http(s)://...` URL의 쿼리스트링(`?...`)을 `?***`로 마스킹해 Google Takeout 서명 URL 토큰 등의 영구 노출을 방지한다.
   - 로깅 DB 쓰기 실패가 발생해도 메인 이주·삭제 파이프라인은 절대 중단시키지 않고 `eprintln!` 폴백 후 계속 진행한다.
3. **1회 실행 = 1개 작업 이력 (`job_runs`) & 정확한 단위 기록**
   - `auto`(스캔→동기화)나 `audit_trash`(스캔→분석→정리)처럼 내부에 여러 `begin_phase`가 있는 복합 작업도 진입점 기준으로 **단일 `job_runs` 레코드**로 기록한다.
   - 다중 소스 일괄 실행(`start_job`에 `sources = ["mybox", "takeout"]`)은 **소스별 1개 `job_runs` 레코드**를 생성해 각 소스의 성공/정지/실패를 독립 추적한다.
   - `processed_count`는 바이트 수(`fetch_takeout_url`)나 페이즈 중복 합산으로 오염되지 않도록 진입점별 명시적 건수(`processed_override`)를 우선 기록한다.
   - 설정 저장, 경로 변경, 수동 ZIP 업로드/삭제, 단건 휴지통/중복/Takeout 복원·삭제는 작업이 실행 중이더라도 항상 `run_id = NULL`인 `event_logs`로만 격리 기록한다.
4. **로컬 시간대 일관성**
   - DB·API·SSE 페이로드의 `timestamp`는 UTC RFC3339를 유지하되, `stdout` 출력은 컨테이너 `TZ` 환경변수를 반영한 `chrono::Local`로, 웹 UI는 브라우저 로컬 시간대(`formatLogTime`)로 통일해 UTC/KST 혼재를 제거한다.
5. **YAGNI 경계**
   - 외부 로그 수집기 연동, `/data/logs/` 텍스트 파일 로테이션 및 파일 다운로드 API, `tracing` 크레이트 전면 교체는 이번 범위에서 제외한다.

---

## 2. 모듈별 상세 설계

### 2.1 SQLite 스키마 및 영속화 (`src/db.rs`)

`CheckpointDB::connect()`의 `SqliteConnectOptions`에 `.busy_timeout(std::time::Duration::from_secs(5))`를 명시해 동시 워커 오류 발생 시 `SQLITE_BUSY` 경합을 방지하고, `init_schema()`에 2개 테이블과 인덱스를 `IF NOT EXISTS`로 비파괴 추가한다.

#### 1) `event_logs` 테이블 (`event_log_entity`)

```rust
pub const MAX_PERSISTED_EVENT_LOGS: u64 = 2000;
const EVENT_LOG_PRUNE_EVERY: i64 = 100;
```

| 컬럼 | Rust 타입 | SQLite 제약 | 설명 |
| :--- | :--- | :--- | :--- |
| `id` | `i64` | `PRIMARY KEY AUTOINCREMENT` | 순번, 최신순 정렬·중복 제거·재연결 백필 커서 |
| `run_id` | `Option<i64>` | `NULL` | 소속 `job_runs.id` (단발/시스템 이벤트는 `NULL`) |
| `timestamp` | `String` | `NOT NULL` | UTC RFC3339 |
| `source` | `String` | `NOT NULL` | `mybox`, `takeout`, `gdrive`, `repair`, `system` |
| `state` | `String` | `NOT NULL` | `idle`, `scanning`, `syncing`, `deleting`, `stopping` |
| `level` | `String` | `NOT NULL` | `info`, `warn`, `error` |
| `current_file` | `Option<String>` | `NULL` | 관련 파일명 |
| `message` | `String` | `NOT NULL` | 마스킹된 로그 본문 |

* **인덱스**:
  * `idx_event_logs_run_id (run_id)`
  * `idx_event_logs_level_id (level, id)`
* **보존 정리 (`prune_old_event_logs`)**:
  * `insert_event_log()`는 생성된 `id`를 반환한다.
  * `id % EVENT_LOG_PRUNE_EVERY == 0`일 때와 서버 기동 시 1회만 `SELECT id FROM event_logs ORDER BY id DESC LIMIT 1 OFFSET 1999` 기준 이하 행을 일괄 삭제한다.
* **조회 API (`get_event_logs`)**:
  * 파라미터:
    * `level: Option<&str>` (`"warn"`이면 `warn`+`error`, `"error"`이면 `error`만, `None`/`"all"`이면 전체)
    * `run_id: Option<i64>`
    * `after_id: Option<i64>` (지정 시 `id > after_id`인 신규 로그만 시간 오름차순 `ORDER BY id ASC LIMIT ?` 조회 — SSE 재연결 백필용)
    * `limit: u64` (최대 500)
  * `after_id`가 `None`이면 최신 `limit`건을 `ORDER BY id DESC LIMIT ?`로 조회한 뒤 `reverse()`로 시간 오름차순 반환한다.

#### 2) `job_runs` 테이블 (`job_run_entity`)

```rust
pub const MAX_PERSISTED_JOB_RUNS: u64 = 200;
```

| 컬럼 | Rust 타입 | SQLite 제약 | 설명 |
| :--- | :--- | :--- | :--- |
| `id` | `i64` | `PRIMARY KEY AUTOINCREMENT` | 작업 실행 ID |
| `trigger` | `String` | `NOT NULL` | `web`, `scheduler`, `cli` |
| `job_type` | `String` | `NOT NULL` | `auto`, `scan`, `sync`, `delete`, `takeout_fetch`, `repair:<mode>` |
| `source` | `String` | `NOT NULL` | `mybox`, `takeout`, `gdrive`, `repair` |
| `dry_run` | `bool` | `NOT NULL` | 드라이런 여부 |
| `status` | `String` | `NOT NULL` | `running`, `completed`, `stopped`, `failed`, `interrupted` |
| `started_at` | `String` | `NOT NULL` | 시작 시각 (UTC RFC3339) |
| `finished_at` | `Option<String>` | `NULL` | 종료 시각 (진행 중이면 `NULL`) |
| `processed_count` | `i64` | `NOT NULL DEFAULT 0` | 실행 중 처리된 항목 수 (파일/자산/아카이브 건수) |
| `error_count` | `i64` | `NOT NULL DEFAULT 0` | 해당 `run_id`에서 발생한 `error` 로그 수 |
| `summary` | `Option<String>` | `NULL` | 최종 완료·정지·실패 요약 메시지 |

* **인덱스**: `idx_job_runs_status (status)`
* **주요 메서드**:
  * `create_job_run(trigger, job_type, source, dry_run) -> Result<i64>`: 새 `running` 레코드 삽입 후 `MAX_PERSISTED_JOB_RUNS` 초과분 정리.
  * `finish_job_run(run_id, status, processed_count, error_count, summary) -> Result<()>`: 종료 시각·상태·집계·요약 갱신.
  * `recover_interrupted_runs(triggers: &[&str]) -> Result<u64>`: `status = 'running' AND trigger IN (triggers)`인 미완료 레코드만 `status = 'interrupted'`, `finished_at = now`, `summary = '프로세스 비정상 종료 또는 재시작으로 중단됨'`으로 일괄 갱신한다. (`serve` 기동 시 `&["web", "scheduler"]`만 전달해 별도 터미널에서 실행 중인 `cli` 작업을 오판하지 않는다.)
  * `get_recent_job_runs(limit: u64) -> Result<Vec<JobRunRecord>>`: `ORDER BY id DESC LIMIT ?` 조회 (최대 200).

---

### 2.2 이벤트 파이프라인 · `stdout` 미러링 · `JobRun` 수명주기 (`src/state.rs`)

#### 1) 확장 모델 및 민감정보 마스킹

```rust
pub const MAX_RECENT_LOGS: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EventKind {
    #[default]
    Log,
    Progress,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    #[default]
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobRunStatus {
    Completed,
    Stopped,
    Failed,
    Interrupted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<i64>,
    #[serde(default)]
    pub kind: EventKind,
    #[serde(default)]
    pub level: LogLevel,
    pub timestamp: String,
    pub source: String,
    pub state: JobState,
    pub current_file: Option<String>,
    pub processed_files: u64,
    pub total_files: u64,
    pub speed_fps: f64,
    pub message: String,
}
```

* **`redact_sensitive_urls(input: &str) -> String`**:
  * 메시지 내에 포함된 `http://` 또는 `https://` 토큰에 `?` 쿼리스트링이 존재하면 `?`부터 공백/닫는 괄호/따옴표 전까지를 `?***`로 치환한다. (호스트와 경로는 유지해 디버깅 가능성을 보존하고, 서명 토큰·API 키 쿼리만 제거한다.)

#### 2) `AppState` 추가 필드 및 초기화

* `active_run_id: AtomicI64` (`0` = 활성 실행 없음)
* `active_run_errors: AtomicU64` (활성 실행 중 `LogLevel::Error` 누적)
* `active_run_stopped: AtomicBool` (`request_stop()` 호출 시 `true`)
* `active_run_last_summary: RwLock<Option<String>>` (`finish_job()` / `finish_job_error()` 호출 시 요약 자동 저장)
* **초기화 (`initialize_log_state`)**:
  * 기존 테스트 호환을 위해 `AppState::new()`는 동기 생성자로 유지한다.
  * `main.rs`의 `Commands::Serve` 기동 시 `state.initialize_log_state().await`를 1회 호출한다:
    1. `db.recover_interrupted_runs(&["web", "scheduler"]).await` 실행 (복구 건수가 1건 이상이면 `emit_detached_log(Warn, "system", ...)` 기록)
    2. `db.prune_old_event_logs().await` 실행
    3. `db.get_event_logs(None, None, None, MAX_RECENT_LOGS as u64).await`로 최신 200건을 시간순으로 `recent_logs`에 복원

#### 3) 발행 경로 및 `run_id` 격리 규칙

1. **`emit_progress_throttled(...)` (`kind = EventKind::Progress`, `level = LogLevel::Info`)**
   - 250ms CAS 쓰로틀링 유지.
   - `self.current_file` 갱신 후 `self.event_tx.send(ev)`만 수행한다.
   - `recent_logs`, SQLite `event_logs`, `stdout`에는 **일절 기록하지 않는다**.
   - `fetch_takeout_url`의 10MB 수신 진행 알림([web.rs](../../../src/web.rs#L1134-L1154))과 `pipeline.rs` 내 200건 청크 진행 알림([pipeline.rs](../../../src/pipeline.rs#L4902) 등)을 `emit_progress_throttled`로 전환한다.

2. **`emit_log_internal(level, attach_active_run, source, state, current_file, message)` (`kind = EventKind::Log`)**
   - 공개 헬퍼:
     - `emit_event(...)` → `emit_log_internal(Info, true, ...)` (기존 호출부 호환 유지)
     - `emit_warn(...)` → `emit_log_internal(Warn, true, ...)`
     - `emit_error(...)` → `emit_log_internal(Error, true, ...)`
     - `emit_detached_log(level, source, state, current_file, message)` → `emit_log_internal(level, false, ...)` (설정 저장, Takeout 경로 변경, 수동 ZIP 업로드/삭제, 단건 휴지통·중복·Takeout 복원/삭제 등 비-작업 액션 전용)
   - `run_id` 귀속 규칙: `attach_active_run && source != "system"`일 때만 `active_run_id > 0`을 `Some(id)`로 연결한다. 그 외에는 작업 실행 중 호출되더라도 항상 `run_id = None`으로 격리한다.
   - 기존 호출부 중 실제 오류·경고 지점(파일 전송 오류, 삭제 실패, 작업 예외, ZIP 자동 삭제 보류 경고, 안전 정지 요청, 스케줄러 오류 등)을 `emit_error` / `emit_warn`으로 승격한다.
   - 처리 순서:
     1. `message = redact_sensitive_urls(&message)` 마스킹 적용.
     2. `run_id`가 `Some(_)`이고 `level == LogLevel::Error`이면 `active_run_errors` 증가.
     3. `db.insert_event_log(...)` 실행 → `id: Option<i64>` 획득 (실패 시 `eprintln!` 출력 후 `id = None`으로 계속).
     4. `recent_logs`에 push (`MAX_RECENT_LOGS = 200` 초과 시 `pop_front`).
     5. `stdout` 1줄 출력:
        `println!("[{}] [{}] [{}] {}", chrono::Local::now().format("%Y-%m-%d %H:%M:%S"), level.as_upper(), source, message);`
     6. `self.event_tx.send(ev)` SSE 브로드캐스트.

#### 4) `JobRun` 수명주기 및 `JobRunGuard`

* `finish_job(source, message)`: 기존과 동일하게 `Idle` 전환(비배치 시) + `active_run_last_summary` 갱신 + `emit_event` 호출.
* `finish_job_error(source, message)` (신규): `Idle` 전환 + `active_run_last_summary` 갱신 + `emit_error` 호출(작업 실패 시 `error` 레벨·`error_count`·요약을 일관되게 기록).
* `start_job_run(trigger, job_type, source, dry_run) -> JobRunGuard`:
  * `processed_files = 0`, `active_run_errors = 0`, `active_run_stopped = false`, `active_run_last_summary = None`으로 초기화한다.
  * `db.create_job_run(...)` 호출 → 반환된 `run_id`를 `active_run_id`에 저장하고 `JobRunGuard` 반환.
* `JobRunGuard::finish(self, result_ok: bool, processed_override: Option<i64>, explicit_summary: Option<String>)`:
  * `final_processed = processed_override.unwrap_or_else(|| self.state.processed_files.load(Ordering::SeqCst) as i64)`
  * `final_errors = self.state.active_run_errors.load(Ordering::SeqCst) as i64`
  * 상태 판정: `!result_ok` → `Failed`, `active_run_stopped` → `Stopped`, 그 외 → `Completed`.
  * `summary = explicit_summary.or(active_run_last_summary)`
  * `active_run_id`를 `0`으로 리셋하고 `db.finish_job_run(...)` 호출.
* `Drop for JobRunGuard`:
  * `finish()` 호출 없이 패닉 등으로 드롭된 경우, `active_run_id`를 즉시 `0`으로 해제하고 Tokio 런타임이 살아있으면 `tokio::spawn`으로 `status = "interrupted"` 마감을 비동기 예약한다.

#### 5) 5개 작업 진입점 연동 및 `processed_count` 기준

| 진입점 | 파일 | `trigger` | `job_type` | `source` | `JobRun` 단위 및 `processed_override` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Web 동기화/스캔/삭제 (`start_job`) | `src/web.rs` | `"web"` | `"auto"` / `"scan"` / `"sync"` / `"delete"` | 대상 소스 | **소스별 1행**. `None`(마지막 페이즈 `processed_files`: `auto`는 sync 처리 건수, 스캔에서 멈추면 scan 건수) |
| Web 사후 보정 (`start_repair_job`) | `src/web.rs` | `"web"` | `"repair:<snake_case_mode>"` | `takeout_reconcile`은 `"takeout"`, 그 외 `"repair"` | 1행. `Some(count as i64)` (각 repair 함수 반환 건수) |
| Web Takeout URL 가져오기 (`fetch_takeout_url`) | `src/web.rs` | `"web"` | `"takeout_fetch"` | `"takeout"` | 1행. 내부 태스크를 `Result<u64>`로 정리해 성공 `Some(1)`, 실패/중단 `Some(0)` + 실패 시 `finish_job_error` 호출 |
| 자동 스케줄러 (`spawn_auto_sync_scheduler`) | `src/pipeline.rs` | `"scheduler"` | `"auto"` | 대상 소스 | 소스별 1행. `None` |
| CLI 서브커맨드 (`Auto`/`Scan`/`Sync`/`Delete`/`Repair`) | `src/main.rs` | `"cli"` | 서브커맨드/`repair:<mode>` | 대상 소스 | 1행. `Repair`는 `Some(count as i64)`, 그 외 `None` |

---

### 2.3 REST API 및 Web UI (`src/web.rs`, `src/ui.html`)

#### 1) REST API (`src/web.rs`)

* **`GET /api/status` (기존 유지)**
  * `recent_logs`: DB 복원분 포함 최신 200건의 `kind = "log"` 이벤트 반환.
* **`GET /api/events` (SSE, 기존 유지)**
  * 확장된 `ProgressEvent` JSON 스트리밍 (`id`, `run_id`, `kind`, `level` 포함).
* **`GET /api/logs` (신규)**
  * 쿼리:
    * `level: Option<String>` (`all`: 전체, `warn`: 경고+오류, `error`: 오류만, 기본 `all`)
    * `run_id: Option<i64>`
    * `after_id: Option<i64>` (SSE 재연결 시 누락 로그 백필용)
    * `limit: Option<u64>` (기본 200, 상한 500)
  * 응답: `{ "logs": [EventLogRecord ...] }` (`id`, `run_id`, `timestamp`, `source`, `state`, `level`, `current_file`, `message` 포함, 시간 오름차순 반환).
* **`GET /api/job-runs` (신규)**
  * 쿼리: `limit: Option<u64>` (기본 50, 상한 200).
  * 응답: `{ "runs": [JobRunRecord ...] }` (최신순 `id DESC`).

#### 2) Web UI (`src/ui.html`)

하단 공통 패널(`#sharedViewerPanel`)을 3개 탭(`실시간 로그` | `작업 이력` | `실패 항목`)으로 확장한다.

1. **`[실시간 로그]` 탭**
   - **시간대 포맷 통일 (`formatLogTime`)**:
     - `ev.timestamp`를 `new Date(iso)`로 파싱해 브라우저 로컬 시간대로 표시한다.
     - 오늘 날짜면 `HH:MM:SS` (24시간제), 어제 이전 복원 로그면 `MM-DD HH:MM:SS`로 표시해 밤샘/전날 로그를 직관적으로 구분한다.
     - 프론트엔드 로컬 오류(`appendLog`)도 동일한 `formatLogTime(new Date())` 및 `level = 'error'`를 사용한다.
   - **진행 틱 분리 · 중복 제거 · SSE 재연결 백필**:
     - `es.onmessage`에서 `ev.kind === 'progress'`이면 상단 진행률 바·현재 파일명·속도/ETA·상태 점만 갱신하고 `appendLog()`를 호출하지 않는다.
     - `ev.kind === 'log'`(또는 구버전 호환용 `ev.kind == null`)일 때만 콘솔에 추가한다.
     - `seenLogIds`(`Set`)와 `lastSeenLogId`를 유지해 초기 `/api/status` 로드와 SSE 연결 사이의 중복을 차단한다.
     - SSE가 끊긴 뒤 재연결(`es.onopen`, 최초 연결 제외)되면 `GET /api/logs?after_id=<lastSeenLogId>&level=<currentFilter>`를 호출해 단절 기간 동안 놓친 로그를 순서대로 보충한다.
   - **레벨 스타일링 · DB 기반 필터 · 버튼 라벨**:
     - 각 `.log-line`에 `data-level="info|warn|error"`와 색상(`warn`: 호박색, `error`: 빨간색) 적용.
     - 콘솔 우측 상단에 `[전체 | 경고·오류]` 필터 버튼과 `[화면 지우기]` 버튼(DB가 아닌 브라우저 화면만 비움을 명확화)을 배치한다.
     - 필터 전환 시 DOM 숨김 토글 대신 **`GET /api/logs?level=<all|warn>&limit=200`으로 DB에서 직접 조회해 콘솔을 재렌더링**하고, `[경고·오류]` 필터가 켜진 상태에서는 신규 수신되는 `info` 로그를 DOM에 추가하지 않는다(숨겨진 `info` 로그가 200줄 상한을 채워 `error` 로그를 밀어내는 버그 원천 차단).

2. **`[작업 이력]` 탭 (신규)**
   - 탭 전환 시 및 SSE로 `ev.state === 'idle'` 전환 감지 시에만 `GET /api/job-runs?limit=50`을 호출한다(3초 폴링에 포함하지 않아 평시 DB 쿼리 0).
   - 표시 컬럼: **시작 시각(로컬)** · **소요 시간** · **경로(`웹`/`스케줄러`/`CLI`)** · **작업 종류**(한국어 매핑 + `Dry-Run` 배지) · **소스** · **처리 / 오류** · **상태 배지(`진행 중`/`완료`/`일시정지`/`실패`/`중단됨`)** · **요약**.
   - **행 클릭 아코디언 드릴다운**: 특정 작업 행 클릭 시 `GET /api/logs?run_id=<id>&limit=200`을 지연 조회해 해당 실행에서 발생한 로그만 행 하단에 펼쳐 표시한다.

3. **`[실패 항목]` 탭 (기존 유지)**
   - 기존 SQLite `files` 기반 최근 실패 항목 뷰를 그대로 유지한다.

---

## 3. 검증 및 테스트 계획

1. **DB 단위 테스트 (`tests/db_test.rs`)**
   - `event_logs` 삽입, `level` (`warn`, `error`)·`run_id`·`after_id` 필터 조회, 2,000건 초과 시 `prune_old_event_logs()` 정리 검증.
   - `job_runs` 생성·완료·실패·정지 갱신, 200건 초과 시 보존 정리, `recover_interrupted_runs(&["web", "scheduler"])`가 `web`/`scheduler`의 `running` 행만 `interrupted`로 전환하고 `cli` 실행 중 행 및 기존 `completed`/`failed` 행은 보존하는지 검증.
2. **상태·파이프라인 통합 테스트 (`tests/pipeline_integration_test.rs`)**
   - `redact_sensitive_urls()`가 URL 쿼리스트링(`?token=...&sig=...`)은 `?***`로 마스킹하고 호스트/경로 및 일반 텍스트는 보존함을 검증.
   - `emit_progress_throttled()`가 `event_tx`(SSE)로는 `kind = Progress`로 전달되지만 `recent_logs` 및 DB `event_logs`에는 저장되지 않음을 검증.
   - `emit_event` / `emit_warn` / `emit_error`가 DB·메모리·SSE에 올바른 `kind = Log`, `level`, `run_id`, `id`로 기록되고, 작업 실행 중 호출된 `emit_detached_log` 및 `source = "system"` 로그는 `run_id = None`으로 격리됨을 검증.
   - 동일 SQLite DB 파일로 새 `AppState`를 기동(`initialize_log_state()`)했을 때 이전 실행 로그가 복원되고 미완료 `web`/`scheduler` 작업이 `interrupted`로 복구됨을 검증.
   - `JobRunGuard`의 `processed_override` 반영, `finish_job_error()`의 `error_count` 및 `failed` 상태 연동, 미마감 드롭 시 `active_run_id` 해제 검증.
3. **Web API 테스트 (`tests/web_api_test.rs`)**
   - `GET /api/status`의 `recent_logs`에 `id`, `kind`, `level`, `run_id` 필드가 포함됨을 검증.
   - `GET /api/logs`의 `level=warn`, `level=error`, `run_id=<id>`, `after_id=<id>`, `limit` 필터링 동작 검증.
   - `GET /api/job-runs`가 최신순으로 작업 이력을 반환하고, `POST /api/jobs/start` 실행 완료 시 `trigger = "web"` 이력이 생성됨을 검증.
4. **회귀 검증**
   - `cargo test` 전체 테스트 스위트 통과 및 `cargo clippy --all-targets` 경고 없음 확인.
