use crate::config::{AppConfig, SettingsUpdateRequest};
use crate::db::{CheckpointDB, EventLogInsert};
use crate::duplicate_merge::{load_duplicate_merge_report, DuplicateMergeReport};
use crate::sources::takeout::list_takeout_archives;
use crate::takeout_reconcile::{load_takeout_reconcile_report, TakeoutReconcileReport};
use crate::trash_audit::{load_report, TrashAuditReport};
use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex, Notify, RwLock};
use tokio::task::JoinHandle;
use tokio::time::Instant;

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

impl LogLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        }
    }

    pub fn as_upper(&self) -> &'static str {
        match self {
            LogLevel::Info => "INFO",
            LogLevel::Warn => "WARN",
            LogLevel::Error => "ERROR",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "warn" | "warning" => LogLevel::Warn,
            "error" | "err" => LogLevel::Error,
            _ => LogLevel::Info,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobRunStatus {
    Completed,
    Stopped,
    Failed,
    Interrupted,
}

impl JobRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobRunStatus::Completed => "completed",
            JobRunStatus::Stopped => "stopped",
            JobRunStatus::Failed => "failed",
            JobRunStatus::Interrupted => "interrupted",
        }
    }
}

pub fn redact_sensitive_urls(input: &str) -> String {
    fn is_url_delimiter(c: char) -> bool {
        c.is_whitespace() || matches!(c, ')' | ']' | '"' | '\'' | '>' | ',')
    }

    fn is_postgres_delimiter(c: char) -> bool {
        c.is_whitespace() || matches!(c, '"' | '\'' | '>')
    }

    let mut out = String::with_capacity(input.len());
    let mut rest = input;

    while !rest.is_empty() {
        let found = rest.char_indices().find_map(|(idx, _)| {
            let tail = rest.as_bytes().get(idx..)?;
            if tail.len() >= 13 && tail[..13].eq_ignore_ascii_case(b"postgresql://") {
                Some((idx, 13usize, true))
            } else if tail.len() >= 11 && tail[..11].eq_ignore_ascii_case(b"postgres://") {
                Some((idx, 11usize, true))
            } else if tail.len() >= 8 && tail[..8].eq_ignore_ascii_case(b"https://") {
                Some((idx, 8usize, false))
            } else if tail.len() >= 7 && tail[..7].eq_ignore_ascii_case(b"http://") {
                Some((idx, 7usize, false))
            } else {
                None
            }
        });
        let Some((start, scheme_len, is_postgres)) = found else {
            out.push_str(rest);
            break;
        };

        out.push_str(&rest[..start]);
        let url_tail = &rest[start..];
        let end = url_tail
            .char_indices()
            .find(|(_, c)| {
                if is_postgres {
                    is_postgres_delimiter(*c)
                } else {
                    is_url_delimiter(*c)
                }
            })
            .map(|(idx, _)| idx)
            .unwrap_or(url_tail.len());
        let url = &url_tail[..end];

        if is_postgres {
            let scheme = &url[..scheme_len];
            let body = &url[scheme_len..];
            out.push_str(scheme);
            let tail = if let Some(at_idx) = body.rfind('@') {
                out.push_str("***@");
                &body[at_idx + 1..]
            } else {
                body
            };
            if let Some(q_idx) = tail.find('?') {
                out.push_str(&tail[..q_idx]);
                out.push_str("?***");
            } else {
                out.push_str(tail);
            }
        } else if let Some(q_idx) = url.find('?') {
            out.push_str(&url[..q_idx]);
            out.push_str("?***");
        } else {
            out.push_str(url);
        }

        rest = &url_tail[end..];
    }

    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Idle,
    Scanning,
    Syncing,
    Deleting,
    Stopping,
}

impl JobState {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobState::Idle => "idle",
            JobState::Scanning => "scanning",
            JobState::Syncing => "syncing",
            JobState::Deleting => "deleting",
            JobState::Stopping => "stopping",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "scanning" => JobState::Scanning,
            "syncing" => JobState::Syncing,
            "deleting" => JobState::Deleting,
            "stopping" => JobState::Stopping,
            _ => JobState::Idle,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceConnectionStatus {
    pub verified: bool,
    pub ok: bool,
    pub message: String,
    pub checked_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReadinessSummary {
    pub immich_verified: bool,
    pub nextcloud_verified: bool,
    pub targets_ready: bool,
    pub sync_tab_enabled: bool,
    pub delete_tab_enabled: bool,
    pub verified_sources: Vec<String>,
    pub verified_cloud_sources: Vec<String>,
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

pub struct AppState {
    pub db: CheckpointDB,
    pub config: AppConfig,
    pub runtime_config: RwLock<AppConfig>,
    pub connection_status: RwLock<HashMap<String, ServiceConnectionStatus>>,
    pub job_state: RwLock<JobState>,
    pub active_source: RwLock<Option<String>>,
    pub current_file: RwLock<Option<String>>,
    pub processed_files: AtomicU64,
    pub total_files: AtomicU64,
    pub job_started_at: RwLock<Option<Instant>>,
    pub stop_flag: Arc<AtomicBool>,
    pub batch_active: AtomicBool,
    pub active_run_id: AtomicI64,
    pub active_run_errors: AtomicU64,
    pub active_run_stopped: AtomicBool,
    pub active_run_last_summary: RwLock<Option<String>>,
    pub recent_logs: RwLock<VecDeque<ProgressEvent>>,
    pub log_emit_lock: Mutex<()>,
    pub event_tx: broadcast::Sender<ProgressEvent>,
    pub job_handle: Mutex<Option<JoinHandle<()>>>,
    pub scheduler_notify: Arc<Notify>,
    pub boot_instant: Instant,
    pub last_progress_emit_ms: AtomicU64,
    pub trash_audit_report: RwLock<Option<TrashAuditReport>>,
    pub duplicate_merge_report: RwLock<Option<DuplicateMergeReport>>,
    pub takeout_reconcile_report: RwLock<Option<TakeoutReconcileReport>>,
    pub trash_action_active: AtomicBool,
    pub trash_action_lock: Mutex<()>,
    pub active_takeout_uploads: AtomicUsize,
    pub http_client: reqwest::Client,
}

impl AppState {
    pub fn new(db: CheckpointDB, config: AppConfig) -> Arc<Self> {
        let mut initial_runtime = config.clone();
        initial_runtime.load_persisted_if_exists();
        let initial_trash_report = load_report(&initial_runtime.trash_audit_report_path());
        let initial_dup_report =
            load_duplicate_merge_report(&initial_runtime.duplicate_merge_report_path());
        let initial_takeout_reconcile_report =
            load_takeout_reconcile_report(&initial_runtime.takeout_reconcile_report_path());
        crate::sources::cleanup_temp_dir(std::path::Path::new(&initial_runtime.tmp_dir));
        crate::sources::cleanup_temp_dir(&initial_runtime.disk_fallback_tmp_dir());
        let (event_tx, _) = broadcast::channel(256);
        let http_client = crate::sources::build_target_http_client(true);
        Arc::new(Self {
            db,
            config,
            runtime_config: RwLock::new(initial_runtime),
            connection_status: RwLock::new(HashMap::new()),
            job_state: RwLock::new(JobState::Idle),
            active_source: RwLock::new(None),
            current_file: RwLock::new(None),
            processed_files: AtomicU64::new(0),
            total_files: AtomicU64::new(0),
            job_started_at: RwLock::new(None),
            stop_flag: Arc::new(AtomicBool::new(false)),
            batch_active: AtomicBool::new(false),
            active_run_id: AtomicI64::new(0),
            active_run_errors: AtomicU64::new(0),
            active_run_stopped: AtomicBool::new(false),
            active_run_last_summary: RwLock::new(None),
            recent_logs: RwLock::new(VecDeque::with_capacity(MAX_RECENT_LOGS)),
            log_emit_lock: Mutex::new(()),
            event_tx,
            job_handle: Mutex::new(None),
            scheduler_notify: Arc::new(Notify::new()),
            boot_instant: Instant::now(),
            last_progress_emit_ms: AtomicU64::new(0),
            trash_audit_report: RwLock::new(initial_trash_report),
            duplicate_merge_report: RwLock::new(initial_dup_report),
            takeout_reconcile_report: RwLock::new(initial_takeout_reconcile_report),
            trash_action_active: AtomicBool::new(false),
            trash_action_lock: Mutex::new(()),
            active_takeout_uploads: AtomicUsize::new(0),
            http_client,
        })
    }

    pub async fn initialize_log_state(&self) {
        let recovered = match self
            .db
            .recover_interrupted_runs(&["web", "scheduler"])
            .await
        {
            Ok(count) => count,
            Err(e) => {
                eprintln!("[job_runs DB recover failed] {}", e);
                0
            }
        };

        if let Err(e) = self.db.prune_old_event_logs().await {
            eprintln!("[event_logs DB prune failed] {}", e);
        }

        match self
            .db
            .get_event_logs(None, None, None, MAX_RECENT_LOGS as u64)
            .await
        {
            Ok(rows) => {
                let mut logs = self.recent_logs.write().await;
                logs.clear();
                for rec in rows {
                    while logs.len() >= MAX_RECENT_LOGS {
                        logs.pop_front();
                    }
                    logs.push_back(ProgressEvent {
                        id: Some(rec.id),
                        run_id: rec.run_id,
                        kind: EventKind::Log,
                        level: LogLevel::from_str_lossy(&rec.level),
                        timestamp: rec.timestamp,
                        source: rec.source,
                        state: JobState::from_str_lossy(&rec.state),
                        current_file: rec.current_file,
                        processed_files: 0,
                        total_files: 0,
                        speed_fps: 0.0,
                        message: rec.message,
                    });
                }
            }
            Err(e) => {
                eprintln!("[event_logs DB hydrate failed] {}", e);
            }
        }

        if recovered > 0 {
            self.emit_detached_log(
                LogLevel::Warn,
                "system",
                JobState::Idle,
                None,
                format!(
                    "이전 비정상 종료로 미완료된 작업 {}건을 '중단됨'으로 복구했습니다.",
                    recovered
                ),
            )
            .await;
        }
    }

    pub async fn effective_config(&self) -> AppConfig {
        self.runtime_config.read().await.clone()
    }

    pub async fn set_takeout_dir(&self, dir: String) {
        {
            let mut cfg = self.runtime_config.write().await;
            if cfg.takeout_dir != dir {
                self.connection_status.write().await.remove("takeout");
            }
            cfg.takeout_dir = dir;
            let _ = cfg.save_persisted();
        }
    }

    pub async fn update_settings(&self, req: &SettingsUpdateRequest) -> Result<AppConfig> {
        let mut cfg = self.runtime_config.write().await;
        let before = cfg.clone();
        cfg.apply_settings_update(req);
        cfg.save_persisted()?;

        let mut conn = self.connection_status.write().await;
        if before.mybox_pat != cfg.mybox_pat || before.mybox_api_base != cfg.mybox_api_base {
            conn.remove("mybox");
        }
        if before.gdrive_access_token != cfg.gdrive_access_token
            || before.gdrive_api_base != cfg.gdrive_api_base
        {
            conn.remove("gdrive");
        }
        if before.takeout_dir != cfg.takeout_dir {
            conn.remove("takeout");
        }
        if before.immich_url != cfg.immich_url || before.immich_api_key != cfg.immich_api_key {
            conn.remove("immich");
        }
        if before.immich_url != cfg.immich_url
            || before.immich_api_key != cfg.immich_api_key
            || before.enable_immich_db_rename != cfg.enable_immich_db_rename
            || before.immich_db_url != cfg.immich_db_url
            || req.clear_immich_db_url == Some(true)
        {
            conn.remove("immich_db");
        }
        if before.enable_nextcloud != cfg.enable_nextcloud
            || before.nextcloud_url != cfg.nextcloud_url
            || before.nextcloud_user != cfg.nextcloud_user
            || before.nextcloud_app_password != cfg.nextcloud_app_password
            || before.nextcloud_base_dir != cfg.nextcloud_base_dir
        {
            conn.remove("nextcloud");
        }
        drop(conn);

        if before.sync_interval_minutes != cfg.sync_interval_minutes {
            self.scheduler_notify.notify_waiters();
        }

        Ok(cfg.clone())
    }

    pub async fn record_connection_result(
        &self,
        service: &str,
        ok: bool,
        message: impl Into<String>,
    ) -> ServiceConnectionStatus {
        let status = ServiceConnectionStatus {
            verified: true,
            ok,
            message: message.into(),
            checked_at: Some(Utc::now().to_rfc3339()),
        };
        self.connection_status
            .write()
            .await
            .insert(service.to_string(), status.clone());
        status
    }

    pub async fn readiness_summary(&self) -> ReadinessSummary {
        let cfg = self.runtime_config.read().await.clone();
        let summary = cfg.summary();
        let conn = self.connection_status.read().await;

        let is_ok = |key: &str| conn.get(key).map(|s| s.verified && s.ok).unwrap_or(false);

        let immich_verified = summary.immich_configured && is_ok("immich");
        let nextcloud_verified = if !summary.enable_nextcloud {
            true
        } else {
            summary.nextcloud_configured && is_ok("nextcloud")
        };
        let targets_ready = immich_verified && nextcloud_verified;

        let mut verified_sources = Vec::new();
        if summary.mybox_configured && is_ok("mybox") {
            verified_sources.push("mybox".to_string());
        }
        let has_takeout_zips = !list_takeout_archives(&cfg.takeout_dir).is_empty();
        if has_takeout_zips && is_ok("takeout") {
            verified_sources.push("takeout".to_string());
        }

        let verified_cloud_sources: Vec<String> = verified_sources
            .iter()
            .filter(|s| s.as_str() == "mybox")
            .cloned()
            .collect();

        let sync_tab_enabled = targets_ready && !verified_sources.is_empty();
        let delete_tab_enabled = targets_ready && !verified_cloud_sources.is_empty();

        ReadinessSummary {
            immich_verified,
            nextcloud_verified,
            targets_ready,
            sync_tab_enabled,
            delete_tab_enabled,
            verified_sources,
            verified_cloud_sources,
        }
    }

    pub fn is_stopping(&self) -> bool {
        self.stop_flag.load(Ordering::SeqCst)
    }

    pub async fn begin_phase(&self, source: &str, phase: JobState, total: u64) {
        self.stop_flag.store(false, Ordering::SeqCst);
        *self.job_state.write().await = phase;
        *self.active_source.write().await = Some(source.to_string());
        *self.current_file.write().await = None;
        self.processed_files.store(0, Ordering::SeqCst);
        self.total_files.store(total, Ordering::SeqCst);
        self.last_progress_emit_ms.store(0, Ordering::Relaxed);
        *self.job_started_at.write().await = Some(Instant::now());
    }

    pub async fn finish_job(&self, source: &str, message: impl Into<String>) {
        if !self.batch_active.load(Ordering::SeqCst) {
            *self.job_state.write().await = JobState::Idle;
        }
        *self.current_file.write().await = None;
        let clean_msg = redact_sensitive_urls(&message.into());
        *self.active_run_last_summary.write().await = Some(clean_msg.clone());
        let current = *self.job_state.read().await;
        self.emit_event(source, current, None, clean_msg).await;
    }

    pub async fn finish_job_error(&self, source: &str, message: impl Into<String>) {
        if !self.batch_active.load(Ordering::SeqCst) {
            *self.job_state.write().await = JobState::Idle;
        }
        *self.current_file.write().await = None;
        let clean_msg = redact_sensitive_urls(&message.into());
        *self.active_run_last_summary.write().await = Some(clean_msg.clone());
        let current = *self.job_state.read().await;
        self.emit_error(source, current, None, clean_msg).await;
    }

    pub async fn request_stop(&self) -> bool {
        let current = *self.job_state.read().await;
        if current == JobState::Idle {
            return false;
        }
        self.stop_flag.store(true, Ordering::SeqCst);
        self.active_run_stopped.store(true, Ordering::SeqCst);
        *self.job_state.write().await = JobState::Stopping;
        let source = self
            .active_source
            .read()
            .await
            .clone()
            .unwrap_or_else(|| "mybox".to_string());
        self.emit_warn(
            &source,
            JobState::Stopping,
            None,
            "사용자 안전 정지 요청 수신 — 현재 처리 중인 파일까지만 마치고 대기 상태로 전환합니다.",
        )
        .await;
        true
    }

    pub async fn speed_fps(&self) -> f64 {
        let processed = self.processed_files.load(Ordering::SeqCst);
        if processed == 0 {
            return 0.0;
        }
        if let Some(started) = *self.job_started_at.read().await {
            let secs = started.elapsed().as_secs_f64();
            if secs > 0.05 {
                return processed as f64 / secs;
            }
        }
        0.0
    }

    pub async fn emit_event(
        &self,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit_log_internal(LogLevel::Info, true, source, state, current_file, message)
            .await;
    }

    pub async fn emit_warn(
        &self,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit_log_internal(LogLevel::Warn, true, source, state, current_file, message)
            .await;
    }

    pub async fn emit_error(
        &self,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit_log_internal(LogLevel::Error, true, source, state, current_file, message)
            .await;
    }

    pub async fn emit_detached_log(
        &self,
        level: LogLevel,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit_log_internal(level, false, source, state, current_file, message)
            .await;
    }

    async fn emit_log_internal(
        &self,
        level: LogLevel,
        attach_active_run: bool,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        message: impl Into<String>,
    ) {
        let clean_msg = redact_sensitive_urls(&message.into());
        let run_id = if attach_active_run && source != "system" {
            let rid = self.active_run_id.load(Ordering::SeqCst);
            (rid > 0).then_some(rid)
        } else {
            None
        };

        if run_id.is_some() && level == LogLevel::Error {
            self.active_run_errors.fetch_add(1, Ordering::SeqCst);
        }

        if let Some(ref f) = current_file {
            *self.current_file.write().await = Some(f.clone());
        }

        let processed_files = self.processed_files.load(Ordering::SeqCst);
        let total_files = self.total_files.load(Ordering::SeqCst);
        let speed_fps = self.speed_fps().await;

        let _emit_guard = self.log_emit_lock.lock().await;
        let timestamp = Utc::now().to_rfc3339();
        let id = match self
            .db
            .insert_event_log(&EventLogInsert {
                run_id,
                timestamp: timestamp.clone(),
                source: source.to_string(),
                state: state.as_str().to_string(),
                level: level.as_str().to_string(),
                current_file: current_file.clone(),
                message: clean_msg.clone(),
            })
            .await
        {
            Ok(id) => Some(id),
            Err(e) => {
                eprintln!("[event_logs DB write failed] {}", e);
                None
            }
        };

        let ev = ProgressEvent {
            id,
            run_id,
            kind: EventKind::Log,
            level,
            timestamp,
            source: source.to_string(),
            state,
            current_file,
            processed_files,
            total_files,
            speed_fps,
            message: clean_msg,
        };

        {
            let mut logs = self.recent_logs.write().await;
            while logs.len() >= MAX_RECENT_LOGS {
                logs.pop_front();
            }
            logs.push_back(ev.clone());
        }

        println!(
            "[{}] [{}] [{}] {}",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
            level.as_upper(),
            source,
            ev.message
        );

        let _ = self.event_tx.send(ev);
    }

    pub async fn emit_progress_throttled<F>(
        &self,
        source: &str,
        state: JobState,
        current_file: Option<String>,
        build_msg: F,
    ) where
        F: FnOnce() -> String,
    {
        const PROGRESS_EMIT_INTERVAL_MS: u64 = 250;
        let now_ms = self.boot_instant.elapsed().as_millis() as u64;
        let prev = self.last_progress_emit_ms.load(Ordering::Relaxed);
        if prev > 0 && now_ms.saturating_sub(prev) < PROGRESS_EMIT_INTERVAL_MS {
            return;
        }
        if self
            .last_progress_emit_ms
            .compare_exchange(prev, now_ms.max(1), Ordering::SeqCst, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        if let Some(ref f) = current_file {
            *self.current_file.write().await = Some(f.clone());
        }

        let rid = self.active_run_id.load(Ordering::SeqCst);
        let run_id = (rid > 0 && source != "system").then_some(rid);
        let ev = ProgressEvent {
            id: None,
            run_id,
            kind: EventKind::Progress,
            level: LogLevel::Info,
            timestamp: Utc::now().to_rfc3339(),
            source: source.to_string(),
            state,
            current_file,
            processed_files: self.processed_files.load(Ordering::SeqCst),
            total_files: self.total_files.load(Ordering::SeqCst),
            speed_fps: self.speed_fps().await,
            message: redact_sensitive_urls(&build_msg()),
        };

        let _ = self.event_tx.send(ev);
    }

    pub async fn start_job_run(
        self: &Arc<Self>,
        trigger: &str,
        job_type: &str,
        source: &str,
        dry_run: bool,
    ) -> JobRunGuard {
        self.processed_files.store(0, Ordering::SeqCst);
        self.active_run_errors.store(0, Ordering::SeqCst);
        self.active_run_stopped.store(false, Ordering::SeqCst);
        *self.active_run_last_summary.write().await = None;

        let run_id = match self
            .db
            .create_job_run(trigger, job_type, source, dry_run)
            .await
        {
            Ok(id) => {
                self.active_run_id.store(id, Ordering::SeqCst);
                Some(id)
            }
            Err(e) => {
                eprintln!("[job_runs DB create failed] {}", e);
                self.active_run_id.store(0, Ordering::SeqCst);
                None
            }
        };

        JobRunGuard {
            state: Arc::clone(self),
            run_id,
            finished: false,
        }
    }
}

pub struct JobRunGuard {
    state: Arc<AppState>,
    run_id: Option<i64>,
    finished: bool,
}

impl JobRunGuard {
    pub fn run_id(&self) -> Option<i64> {
        self.run_id
    }

    pub async fn finish(
        mut self,
        result_ok: bool,
        processed_override: Option<i64>,
        explicit_summary: Option<String>,
    ) {
        self.finished = true;
        let final_processed = processed_override
            .unwrap_or_else(|| self.state.processed_files.load(Ordering::SeqCst) as i64);
        let final_errors = self.state.active_run_errors.load(Ordering::SeqCst) as i64;
        let status = if !result_ok {
            JobRunStatus::Failed
        } else if self.state.active_run_stopped.load(Ordering::SeqCst) {
            JobRunStatus::Stopped
        } else {
            JobRunStatus::Completed
        };
        let last_summary = self.state.active_run_last_summary.write().await.take();
        let summary = explicit_summary
            .map(|s| redact_sensitive_urls(&s))
            .or(last_summary);

        if let Some(rid) = self.run_id {
            let _ = self.state.active_run_id.compare_exchange(
                rid,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            if let Err(e) = self
                .state
                .db
                .finish_job_run(
                    rid,
                    status.as_str(),
                    final_processed,
                    final_errors,
                    summary.as_deref(),
                )
                .await
            {
                eprintln!("[job_runs DB finish failed] {}", e);
            }
            let current_state = *self.state.job_state.read().await;
            let active_source = self
                .state
                .active_source
                .read()
                .await
                .clone()
                .unwrap_or_else(|| "system".to_string());
            let speed_fps = self.state.speed_fps().await;
            let ev = ProgressEvent {
                id: None,
                run_id: Some(rid),
                kind: EventKind::Progress,
                level: LogLevel::Info,
                timestamp: Utc::now().to_rfc3339(),
                source: active_source,
                state: current_state,
                current_file: None,
                processed_files: self.state.processed_files.load(Ordering::SeqCst),
                total_files: self.state.total_files.load(Ordering::SeqCst),
                speed_fps,
                message: summary.unwrap_or_default(),
            };
            let _ = self.state.event_tx.send(ev);
        }
    }
}

impl Drop for JobRunGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(rid) = self.run_id {
            let _ = self.state.active_run_id.compare_exchange(
                rid,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            let processed = self.state.processed_files.load(Ordering::SeqCst) as i64;
            let errors = self.state.active_run_errors.load(Ordering::SeqCst) as i64;
            let db = self.state.db.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Err(e) = db
                        .finish_job_run(
                            rid,
                            JobRunStatus::Interrupted.as_str(),
                            processed,
                            errors,
                            Some("작업이 예기치 않게 중단되었습니다."),
                        )
                        .await
                    {
                        eprintln!("[job_runs DB drop finish failed] {}", e);
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_update_settings_invalidates_immich_db_connection_status() {
        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("state_test.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: "http://immich.local:2283".to_string(),
            immich_api_key: "key-1".to_string(),
            enable_immich_db_rename: true,
            immich_db_url: "postgres://user:pass@localhost:5432/immich".to_string(),
            ..Default::default()
        };
        let state = AppState::new(db, cfg);

        // Unrelated setting change keeps cached immich_db status
        state
            .record_connection_result("immich_db", true, "cached ok")
            .await;
        state
            .update_settings(&SettingsUpdateRequest {
                concurrency: Some(4),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));

        // Changing immich_db_url invalidates immich_db cache
        state
            .update_settings(&SettingsUpdateRequest {
                immich_db_url: Some("postgres://user:pass@other-host:5432/immich".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));

        // Changing enable_immich_db_rename invalidates immich_db cache
        state
            .record_connection_result("immich_db", true, "cached ok")
            .await;
        state
            .update_settings(&SettingsUpdateRequest {
                enable_immich_db_rename: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));

        // Changing immich_url invalidates immich_db cache
        state
            .record_connection_result("immich_db", true, "cached ok")
            .await;
        state
            .update_settings(&SettingsUpdateRequest {
                immich_url: Some("http://immich2.local:2283".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));

        // Changing immich_api_key invalidates immich_db cache
        state
            .record_connection_result("immich_db", true, "cached ok")
            .await;
        state
            .update_settings(&SettingsUpdateRequest {
                immich_api_key: Some("key-2".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));

        // Explicit clear_immich_db_url invalidates immich_db cache
        state
            .record_connection_result("immich_db", true, "cached ok")
            .await;
        state
            .update_settings(&SettingsUpdateRequest {
                clear_immich_db_url: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!state
            .connection_status
            .read()
            .await
            .contains_key("immich_db"));
    }
}
