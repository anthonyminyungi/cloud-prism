use crate::config::SettingsUpdateRequest;
use crate::duplicate_merge::{execute_single_duplicate_merge_action, DuplicateMergeSingleAction};
use crate::immich_db::ImmichDbClient;
use crate::limiter::{format_error_chain, RateLimiter};
use crate::pipeline::{
    build_source_provider, build_target_providers, run_dismiss_immich_distinct_with_limit,
    run_merge_immich_duplicates_with_limit, run_move_immich_album_to_nextcloud_with_limit,
    run_repair_immich_broken_assets_with_limit, run_repair_nextcloud_anomalies_with_limit,
    run_restore_immich_trashed_movs_with_limit, run_stack_immich_bursts_with_limit,
    run_stack_immich_similar_scenes_with_limit, run_stage_gdrive_to_immich_album_with_limit,
    SyncPipeline,
};
use crate::router::{SourceType, TargetType};
use crate::sources::sanitize_filename;
use crate::sources::takeout::{
    inspect_takeout_archive_warnings, list_takeout_archives, validate_zip_file,
};
use crate::state::{AppState, JobState, LogLevel, ServiceConnectionStatus};
use crate::takeout_reconcile::{
    execute_single_takeout_trash_restore, run_takeout_reconcile_with_options,
};
use crate::targets::immich::ImmichTarget;
use crate::trash_audit::{
    execute_single_trash_action, is_valid_asset_id_param, run_audit_immich_trash_with_limit,
    run_restore_recommended_trash_with_limit, TrashSingleAction,
};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

static UI_HTML: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    const TEMPLATE: &str = include_str!("ui/index.html");
    const CSS: &str = include_str!("ui/styles.css");
    const JS_CORE: &str = include_str!("ui/core.js");
    const JS_MODALS: &str = include_str!("ui/modals.js");
    const JS_BOOT: &str = include_str!("ui/boot.js");
    TEMPLATE
        .replacen(
            "/*__INLINE_CSS__*/",
            CSS.trim_end_matches(&['\r', '\n'][..]),
            1,
        )
        .replacen(
            "/*__INLINE_JS_CORE__*/",
            JS_CORE.trim_end_matches(&['\r', '\n'][..]),
            1,
        )
        .replacen(
            "/*__INLINE_JS_MODALS__*/",
            JS_MODALS.trim_end_matches(&['\r', '\n'][..]),
            1,
        )
        .replacen(
            "/*__INLINE_JS_BOOT__*/",
            JS_BOOT.trim_end_matches(&['\r', '\n'][..]),
            1,
        )
});
const RECENT_FAILURES_LIMIT: i64 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobMode {
    Auto,
    Scan,
    Sync,
    Delete,
}

impl JobMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobMode::Auto => "auto",
            JobMode::Scan => "scan",
            JobMode::Sync => "sync",
            JobMode::Delete => "delete",
        }
    }

    pub fn initial_state(&self) -> JobState {
        match self {
            JobMode::Auto | JobMode::Scan => JobState::Scanning,
            JobMode::Sync => JobState::Syncing,
            JobMode::Delete => JobState::Deleting,
        }
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(serve_ui))
        .route("/api/connections/test", post(test_connections))
        .route("/api/settings", post(update_settings))
        .route("/api/status", get(get_status))
        .route("/api/jobs/start", post(start_job))
        .route("/api/jobs/repair", post(start_repair_job))
        .route("/api/trash-audit/report", get(get_trash_audit_report))
        .route("/api/trash-audit/action", post(handle_trash_audit_action))
        .route(
            "/api/duplicate-merge/report",
            get(get_duplicate_merge_report),
        )
        .route(
            "/api/duplicate-merge/action",
            post(handle_duplicate_merge_action),
        )
        .route(
            "/api/immich/thumbnail/:asset_id",
            get(proxy_immich_thumbnail),
        )
        .route("/api/jobs/stop", post(stop_job))
        .route("/api/jobs/retry-failed", post(retry_failed))
        .route("/api/takeout/path", post(set_takeout_path))
        .route("/api/takeout/fetch-url", post(fetch_takeout_url))
        .route(
            "/api/takeout/upload",
            post(upload_takeout_zip).layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/takeout/archives/:filename",
            delete(delete_takeout_archive),
        )
        .route("/api/takeout/cleanup", post(cleanup_takeout_archives))
        .route(
            "/api/takeout/reconcile-report",
            get(get_takeout_reconcile_report),
        )
        .route(
            "/api/takeout/reconcile-restore",
            post(handle_takeout_reconcile_restore),
        )
        .route("/api/logs", get(get_logs))
        .route("/api/job-runs", get(get_job_runs))
        .route("/api/events", get(sse_events))
        .with_state(state)
}

async fn serve_ui() -> Html<&'static str> {
    Html(UI_HTML.as_str())
}

pub async fn verify_single_service(
    state: &Arc<AppState>,
    service: &str,
) -> Option<ServiceConnectionStatus> {
    let cfg = state.effective_config().await;
    let limiter = RateLimiter::new(cfg.rate_limit_rps, 1);

    let (ok, msg) = match service {
        "mybox" => {
            let provider = build_source_provider(&cfg, SourceType::Mybox, limiter);
            match provider.test_connection().await {
                Ok(m) => (true, m),
                Err(e) => (false, e.to_string()),
            }
        }
        "gdrive" => {
            let provider = build_source_provider(&cfg, SourceType::Gdrive, limiter);
            match provider.test_connection().await {
                Ok(m) => (true, m),
                Err(e) => (false, e.to_string()),
            }
        }
        "takeout" => {
            let dir_path = Path::new(&cfg.takeout_dir);
            if !dir_path.exists() {
                (
                    false,
                    format!("경로가 존재하지 않습니다: {}", cfg.takeout_dir),
                )
            } else {
                let archives = list_takeout_archives(&cfg.takeout_dir);
                if archives.is_empty() {
                    (
                        false,
                        format!(
                            "폴더({})는 확인되었으나 .zip 파일이 없습니다.",
                            cfg.takeout_dir
                        ),
                    )
                } else {
                    (
                        true,
                        format!(
                            "Google Takeout 준비 완료 (ZIP 아카이브 {}개 확인됨)",
                            archives.len()
                        ),
                    )
                }
            }
        }
        "immich" => {
            let targets = build_target_providers(&cfg, limiter);
            match targets.get(&TargetType::Immich) {
                Some(target) => match target.test_connection().await {
                    Ok(m) => (true, m),
                    Err(e) => (false, e.to_string()),
                },
                None => (false, "Immich 타겟 초기화 실패".to_string()),
            }
        }
        "nextcloud" => {
            if !cfg.enable_nextcloud {
                (true, "Nextcloud 사용 안 함 (비활성화 상태)".to_string())
            } else {
                let targets = build_target_providers(&cfg, limiter);
                match targets.get(&TargetType::Nextcloud) {
                    Some(target) => match target.test_connection().await {
                        Ok(m) => (true, m),
                        Err(e) => {
                            if cfg.nextcloud_url.starts_with("http://") {
                                let https_url =
                                    cfg.nextcloud_url.replacen("http://", "https://", 1);
                                let mut https_cfg = cfg.clone();
                                https_cfg.nextcloud_url = https_url.clone();
                                let quick_limiter = RateLimiter::new(cfg.rate_limit_rps, 0);
                                let https_targets =
                                    build_target_providers(&https_cfg, quick_limiter);
                                if let Some(https_target) =
                                    https_targets.get(&TargetType::Nextcloud)
                                {
                                    if let Ok(m) = https_target.test_connection().await {
                                        let _ = state
                                            .update_settings(&SettingsUpdateRequest {
                                                nextcloud_url: Some(https_url),
                                                ..Default::default()
                                            })
                                            .await;
                                        (true, m)
                                    } else {
                                        (false, e.to_string())
                                    }
                                } else {
                                    (false, e.to_string())
                                }
                            } else {
                                (false, e.to_string())
                            }
                        }
                    },
                    None => (false, "Nextcloud 타겟 초기화 실패".to_string()),
                }
            }
        }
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
                (
                    false,
                    "Immich PostgreSQL URL이 설정되지 않았습니다.".to_string(),
                )
            } else {
                let immich_target =
                    if !cfg.immich_url.trim().is_empty() && !cfg.immich_api_key.trim().is_empty() {
                        Some(ImmichTarget::new_with_client(
                            cfg.immich_url.clone(),
                            cfg.immich_api_key.clone(),
                            state.http_client.clone(),
                            limiter,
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
                    Ok((client, msg)) => {
                        client.close().await;
                        (true, msg)
                    }
                    Err(e) => (false, e.to_string()),
                }
            }
        }
        _ => return None,
    };

    Some(state.record_connection_result(service, ok, msg).await)
}

pub async fn verify_all_configured(
    state: &Arc<AppState>,
) -> HashMap<String, ServiceConnectionStatus> {
    let cfg = state.effective_config().await;
    let mut results = HashMap::new();

    let candidates = [
        ("mybox", !cfg.mybox_pat.is_empty()),
        ("takeout", Path::new(&cfg.takeout_dir).exists()),
        ("immich", !cfg.immich_url.is_empty()),
        (
            "nextcloud",
            cfg.enable_nextcloud && !cfg.nextcloud_url.is_empty(),
        ),
        ("immich_db", cfg.enable_immich_db_rename),
    ];

    for (svc, should_test) in candidates {
        if should_test {
            if let Some(res) = verify_single_service(state, svc).await {
                results.insert(svc.to_string(), res);
            }
        }
    }

    results
}

#[derive(Debug, Deserialize)]
struct TestConnectionsQuery {
    service: Option<String>,
}

async fn test_connections(
    State(state): State<Arc<AppState>>,
    Query(q): Query<TestConnectionsQuery>,
) -> impl IntoResponse {
    let mut results = HashMap::new();

    if let Some(svc) = q
        .service
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Some(res) = verify_single_service(&state, svc).await {
            results.insert(svc.to_string(), res);
        } else {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("알 수 없는 서비스: {}", svc),
            );
        }
    } else {
        results = verify_all_configured(&state).await;
    }

    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;

    (
        StatusCode::OK,
        Json(json!({
            "results": results,
            "connections": connections,
            "readiness": readiness
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct StatusQuery {
    source: Option<String>,
}

async fn get_status(
    State(state): State<Arc<AppState>>,
    Query(q): Query<StatusQuery>,
) -> impl IntoResponse {
    let active_source = state.active_source.read().await.clone();
    let source = q
        .source
        .or_else(|| active_source.clone())
        .unwrap_or_else(|| SourceType::Mybox.as_str().to_string());

    let cfg = state.effective_config().await;
    let job_state = *state.job_state.read().await;
    let current_file = state.current_file.read().await.clone();
    let processed_files = state.processed_files.load(Ordering::SeqCst);
    let total_files = state.total_files.load(Ordering::SeqCst);
    let speed_fps = state.speed_fps().await;

    let mybox_stats = state.db.get_stats("mybox").await.unwrap_or_default();
    let gdrive_stats = state.db.get_stats("gdrive").await.unwrap_or_default();
    let takeout_stats = state.db.get_stats("takeout").await.unwrap_or_default();

    let stats = match source.as_str() {
        "gdrive" => gdrive_stats.clone(),
        "takeout" => takeout_stats.clone(),
        _ => mybox_stats.clone(),
    };

    let recent_failures = state
        .db
        .get_recent_failures(&source, RECENT_FAILURES_LIMIT)
        .await
        .unwrap_or_default();

    let mut all_failures = Vec::new();
    for src_key in ["mybox", "gdrive", "takeout"] {
        if let Ok(list) = state.db.get_recent_failures(src_key, 10).await {
            for item in list {
                all_failures.push(json!({
                    "source": src_key,
                    "resource_id": item.resource_id,
                    "name": item.name,
                    "parent_path": item.parent_path,
                    "target_type": item.target_type,
                    "retry_count": item.retry_count,
                    "error_msg": item.error_msg
                }));
            }
        }
    }

    let recent_logs: Vec<_> = state.recent_logs.read().await.iter().cloned().collect();
    let takeout_archives = list_takeout_archives(&cfg.takeout_dir);
    let takeout_warnings = inspect_takeout_archive_warnings(&takeout_archives);
    let takeout_dir_exists = Path::new(&cfg.takeout_dir).exists();
    let (
        takeout_reconcile_summary,
        takeout_reconcile_generated_at,
        takeout_reconcile_ignore_merged_winners,
    ) = {
        let guard = state.takeout_reconcile_report.read().await;
        match guard.as_ref() {
            Some(rep) => (
                Some(rep.summary.clone()),
                Some(rep.generated_at.clone()),
                rep.ignore_merged_winners,
            ),
            None => (None, None, false),
        }
    };
    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;
    let nextcloud_anomaly_count = state
        .db
        .count_nextcloud_repair_candidates()
        .await
        .unwrap_or(0);
    let gdrive_immich_count = state
        .db
        .count_gdrive_immich_staging_candidates()
        .await
        .unwrap_or(0);
    let (trash_audit_summary, trash_audit_generated_at) = {
        let guard = state.trash_audit_report.read().await;
        match guard.as_ref() {
            Some(rep) => (Some(rep.summary.clone()), Some(rep.generated_at.clone())),
            None => (None, None),
        }
    };
    let (duplicate_merge_summary, duplicate_merge_generated_at) = {
        let guard = state.duplicate_merge_report.read().await;
        match guard.as_ref() {
            Some(rep) => (Some(rep.summary.clone()), Some(rep.generated_at.clone())),
            None => (None, None),
        }
    };

    (
        StatusCode::OK,
        Json(json!({
            "state": job_state,
            "active_source": active_source,
            "source": source,
            "current_file": current_file,
            "processed_files": processed_files,
            "total_files": total_files,
            "speed_fps": speed_fps,
            "config_summary": cfg.summary(),
            "connections": connections,
            "readiness": readiness,
            "takeout_info": {
                "dir": cfg.takeout_dir,
                "exists": takeout_dir_exists,
                "archives": takeout_archives,
                "warnings": takeout_warnings,
                "auto_delete_zips": cfg.takeout_auto_delete_zips,
                "reconcile_summary": takeout_reconcile_summary,
                "reconcile_generated_at": takeout_reconcile_generated_at,
                "reconcile_ignore_merged_winners": takeout_reconcile_ignore_merged_winners
            },
            "repair_info": {
                "nextcloud_anomaly_count": nextcloud_anomaly_count,
                "gdrive_immich_count": gdrive_immich_count,
                "default_album_name": "to-nextcloud",
                "trash_audit_summary": trash_audit_summary,
                "trash_audit_generated_at": trash_audit_generated_at,
                "duplicate_merge_summary": duplicate_merge_summary,
                "duplicate_merge_generated_at": duplicate_merge_generated_at
            },
            "stats": stats,
            "all_stats": {
                "mybox": mybox_stats,
                "gdrive": gdrive_stats,
                "takeout": takeout_stats
            },
            "recent_failures": recent_failures,
            "all_failures": all_failures,
            "recent_logs": recent_logs
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct SetTakeoutPathRequest {
    takeout_dir: String,
}

async fn set_takeout_path(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SetTakeoutPathRequest>,
) -> impl IntoResponse {
    let trimmed = req.takeout_dir.trim();
    if trimmed.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "Takeout 경로가 비어 있습니다.");
    }

    if let Err(err) = tokio::fs::create_dir_all(trimmed).await {
        return error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "Takeout 디렉터리를 열거나 생성할 수 없습니다 ({}): {}",
                trimmed, err
            ),
        );
    }

    state.set_takeout_dir(trimmed.to_string()).await;
    let verification = verify_single_service(&state, "takeout").await;
    let archives = list_takeout_archives(trimmed);
    let current_state = *state.job_state.read().await;
    state
        .emit_detached_log(
            LogLevel::Info,
            "takeout",
            current_state,
            None,
            format!(
                "[takeout] 아카이브 경로 변경: {} (ZIP {}개 인식됨)",
                trimmed,
                archives.len()
            ),
        )
        .await;

    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;

    (
        StatusCode::OK,
        Json(json!({
            "takeout_dir": trimmed,
            "exists": true,
            "archives": archives,
            "verification": verification,
            "connections": connections,
            "readiness": readiness
        })),
    )
        .into_response()
}

async fn update_settings(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SettingsUpdateRequest>,
) -> impl IntoResponse {
    let verify_target = req.verify_service.clone();
    match state.update_settings(&req).await {
        Ok(_) => {
            let verification = if let Some(ref svc) = verify_target {
                verify_single_service(&state, svc).await
            } else {
                None
            };
            let latest_cfg = state.effective_config().await;

            let current_state = *state.job_state.read().await;
            let (log_level, log_msg) = match (&verify_target, &verification) {
                (Some(svc), Some(v)) if !v.verified => (
                    LogLevel::Info,
                    format!("[{}] 설정 저장 및 비활성화 ({})", svc, v.message),
                ),
                (Some(svc), Some(v)) => {
                    let level = if v.ok { LogLevel::Info } else { LogLevel::Warn };
                    let msg = format!(
                        "[{}] 설정 저장 및 연결 확인: {} ({})",
                        svc,
                        if v.ok { "정상" } else { "실패" },
                        v.message
                    );
                    (level, msg)
                }
                _ => (
                    LogLevel::Info,
                    "설정이 저장되어 반영되었습니다.".to_string(),
                ),
            };
            state
                .emit_detached_log(log_level, "system", current_state, None, log_msg)
                .await;

            let connections = state.connection_status.read().await.clone();
            let readiness = state.readiness_summary().await;

            (
                StatusCode::OK,
                Json(json!({
                    "saved": true,
                    "config_summary": latest_cfg.summary(),
                    "verification": verification,
                    "connections": connections,
                    "readiness": readiness
                })),
            )
                .into_response()
        }
        Err(err) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("설정 저장 실패: {}", err),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct UploadTakeoutQuery {
    filename: Option<String>,
}

static NEXT_PART_SEQ: AtomicU64 = AtomicU64::new(1);

fn unique_part_path(dir: &Path, safe_name: &str) -> PathBuf {
    let seq = NEXT_PART_SEQ.fetch_add(1, Ordering::Relaxed);
    let ts = chrono::Utc::now().timestamp_millis();
    dir.join(format!("{}.{}.{}.part", safe_name, ts, seq))
}

async fn replace_file_atomically(part_path: &Path, dest_path: &Path) -> std::io::Result<()> {
    match tokio::fs::rename(part_path, dest_path).await {
        Ok(()) => Ok(()),
        Err(err) => {
            if dest_path.exists() {
                let _ = tokio::fs::remove_file(dest_path).await;
                tokio::fs::rename(part_path, dest_path).await
            } else {
                Err(err)
            }
        }
    }
}

struct TakeoutUploadActiveGuard {
    state: Arc<AppState>,
}

impl Drop for TakeoutUploadActiveGuard {
    fn drop(&mut self) {
        self.state
            .active_takeout_uploads
            .fetch_sub(1, Ordering::SeqCst);
    }
}

async fn upload_takeout_zip(
    State(state): State<Arc<AppState>>,
    Query(q): Query<UploadTakeoutQuery>,
    body: Body,
) -> impl IntoResponse {
    let _upload_guard = {
        let js = state.job_state.write().await;
        if *js != JobState::Idle || state.trash_action_active.load(Ordering::SeqCst) {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업이 실행 중입니다. 작업이 끝난 뒤 ZIP 파일을 업로드해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
        state.active_takeout_uploads.fetch_add(1, Ordering::SeqCst);
        TakeoutUploadActiveGuard {
            state: Arc::clone(&state),
        }
    };

    let raw_name = q
        .filename
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("takeout-upload.zip");

    let safe_name = sanitize_filename(raw_name);
    if !is_valid_takeout_zip_filename(&safe_name) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Google Takeout 아카이브는 유효한 단일 .zip 파일명만 업로드할 수 있습니다.",
        );
    }

    let cfg = state.effective_config().await;
    if let Err(err) = tokio::fs::create_dir_all(&cfg.takeout_dir).await {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Takeout 폴더 생성 실패 ({}): {}", cfg.takeout_dir, err),
        );
    }

    let dest_path = Path::new(&cfg.takeout_dir).join(&safe_name);
    let part_path = unique_part_path(Path::new(&cfg.takeout_dir), &safe_name);
    let mut file = match tokio::fs::File::create(&part_path).await {
        Ok(f) => f,
        Err(err) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ZIP 임시 파일 생성 실패: {}", err),
            )
        }
    };

    let mut stream = body.into_data_stream();
    let mut written_bytes: u64 = 0;

    while let Some(chunk_res) = stream.next().await {
        match chunk_res {
            Ok(chunk) => {
                if let Err(err) = file.write_all(&chunk).await {
                    drop(file);
                    let _ = tokio::fs::remove_file(&part_path).await;
                    return error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("ZIP 파일 쓰기 실패: {}", err),
                    );
                }
                written_bytes += chunk.len() as u64;
            }
            Err(err) => {
                drop(file);
                let _ = tokio::fs::remove_file(&part_path).await;
                return error_response(
                    StatusCode::BAD_REQUEST,
                    format!("업로드 스트림 수신 중단: {}", err),
                );
            }
        }
    }

    if let Err(err) = file.flush().await {
        drop(file);
        let _ = tokio::fs::remove_file(&part_path).await;
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("ZIP 파일 플러시 실패: {}", err),
        );
    }
    drop(file);

    let part_for_check = part_path.clone();
    let zip_check = tokio::task::spawn_blocking(move || validate_zip_file(&part_for_check))
        .await
        .map_err(|e| anyhow::anyhow!("ZIP 검증 스레드 오류: {}", e))
        .and_then(|r| r);
    if let Err(err) = zip_check {
        let _ = tokio::fs::remove_file(&part_path).await;
        return error_response(
            StatusCode::BAD_REQUEST,
            format!("업로드된 ZIP 파일이 손상되었거나 불완전합니다: {}", err),
        );
    }

    if let Err(err) = replace_file_atomically(&part_path, &dest_path).await {
        let _ = tokio::fs::remove_file(&part_path).await;
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("ZIP 파일 원자적 이름 변경 실패: {}", err),
        );
    }
    let verification = verify_single_service(&state, "takeout").await;
    let archives = list_takeout_archives(&cfg.takeout_dir);
    let warnings = inspect_takeout_archive_warnings(&archives);
    let current_state = *state.job_state.read().await;
    state
        .emit_detached_log(
            LogLevel::Info,
            "takeout",
            current_state,
            None,
            format!(
                "[takeout] ZIP 업로드 및 무결성 검증 완료: {} ({} bytes)",
                safe_name, written_bytes
            ),
        )
        .await;

    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;

    (
        StatusCode::OK,
        Json(json!({
            "uploaded": safe_name,
            "size_bytes": written_bytes,
            "takeout_dir": cfg.takeout_dir,
            "archives": archives,
            "warnings": warnings,
            "verification": verification,
            "connections": connections,
            "readiness": readiness
        })),
    )
        .into_response()
}

fn is_valid_takeout_zip_filename(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.contains("..")
        || !trimmed.to_ascii_lowercase().ends_with(".zip")
    {
        return false;
    }
    let mut comps = Path::new(trimmed).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

async fn delete_takeout_archive(
    State(state): State<Arc<AppState>>,
    AxumPath(filename): AxumPath<String>,
) -> impl IntoResponse {
    if !is_valid_takeout_zip_filename(&filename) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "유효하지 않은 Takeout ZIP 파일명입니다.",
        );
    }

    {
        let js = state.job_state.read().await;
        if *js != JobState::Idle
            || state.trash_action_active.load(Ordering::SeqCst)
            || state.active_takeout_uploads.load(Ordering::SeqCst) > 0
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 ZIP을 삭제해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
    }

    let cfg = state.effective_config().await;
    let dir_path = Path::new(&cfg.takeout_dir);
    let target_path = dir_path.join(filename.trim());
    if target_path.parent() != Some(dir_path) {
        return error_response(StatusCode::BAD_REQUEST, "잘못된 파일 경로입니다.");
    }
    if !target_path.exists() {
        return error_response(
            StatusCode::NOT_FOUND,
            format!("ZIP 파일을 찾을 수 없습니다: {}", filename),
        );
    }

    if let Err(err) = tokio::fs::remove_file(&target_path).await {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("ZIP 파일 삭제 실패: {}", err),
        );
    }

    let verification = verify_single_service(&state, "takeout").await;
    let archives = list_takeout_archives(&cfg.takeout_dir);
    let warnings = inspect_takeout_archive_warnings(&archives);
    state
        .emit_detached_log(
            LogLevel::Info,
            "takeout",
            JobState::Idle,
            Some(filename.clone()),
            format!("[takeout] 로컬 ZIP 수동 삭제 완료: {}", filename),
        )
        .await;

    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;
    (
        StatusCode::OK,
        Json(json!({
            "deleted": filename,
            "archives": archives,
            "warnings": warnings,
            "verification": verification,
            "connections": connections,
            "readiness": readiness
        })),
    )
        .into_response()
}

async fn cleanup_takeout_archives(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    {
        let js = state.job_state.read().await;
        if *js != JobState::Idle
            || state.trash_action_active.load(Ordering::SeqCst)
            || state.active_takeout_uploads.load(Ordering::SeqCst) > 0
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 ZIP을 정리해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
    }

    let cfg = state.effective_config().await;
    let dir_path = Path::new(&cfg.takeout_dir);
    let existing = list_takeout_archives(dir_path);
    let mut deleted_count = 0usize;
    let mut freed_bytes = 0u64;

    for arch in &existing {
        let p = dir_path.join(&arch.name);
        if tokio::fs::remove_file(&p).await.is_ok() {
            deleted_count += 1;
            freed_bytes += arch.size_bytes;
        }
    }

    let verification = verify_single_service(&state, "takeout").await;
    let archives = list_takeout_archives(dir_path);
    let warnings = inspect_takeout_archive_warnings(&archives);
    state
        .emit_detached_log(
            LogLevel::Info,
            "takeout",
            JobState::Idle,
            None,
            format!(
                "[takeout] 로컬 ZIP 수동 일괄 정리 완료 ({}개 삭제, {} bytes 회수)",
                deleted_count, freed_bytes
            ),
        )
        .await;

    let connections = state.connection_status.read().await.clone();
    let readiness = state.readiness_summary().await;
    (
        StatusCode::OK,
        Json(json!({
            "deleted_count": deleted_count,
            "freed_bytes": freed_bytes,
            "archives": archives,
            "warnings": warnings,
            "verification": verification,
            "connections": connections,
            "readiness": readiness
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct FetchTakeoutUrlRequest {
    url: String,
    #[serde(default)]
    takeout_dir: Option<String>,
    #[serde(default)]
    filename: Option<String>,
}

fn derive_takeout_zip_filename(
    url: &str,
    content_disposition: Option<&str>,
    explicit_name: Option<&str>,
) -> String {
    let ensure_zip = |raw: &str| -> String {
        let clean = sanitize_filename(raw.trim());
        if clean.to_ascii_lowercase().ends_with(".zip") {
            clean
        } else {
            format!("{}.zip", clean)
        }
    };

    if let Some(name) = explicit_name.map(str::trim).filter(|s| !s.is_empty()) {
        return ensure_zip(name);
    }

    if let Some(cd) = content_disposition {
        for part in cd.split(';') {
            let p = part.trim();
            if let Some(val) = p.strip_prefix("filename=") {
                let unquoted = val.trim_matches('"').trim_matches('\'').trim();
                if !unquoted.is_empty() {
                    return ensure_zip(unquoted);
                }
            }
        }
    }

    let without_query = url.split('?').next().unwrap_or(url);
    if let Some(seg) = without_query.rsplit('/').next() {
        let decoded = percent_encoding::percent_decode_str(seg).decode_utf8_lossy();
        if decoded.to_ascii_lowercase().ends_with(".zip") && decoded.len() > 4 {
            return ensure_zip(&decoded);
        }
    }

    format!("takeout-{}.zip", chrono::Utc::now().format("%Y%m%d-%H%M%S"))
}

async fn fetch_takeout_url(
    State(state): State<Arc<AppState>>,
    Json(req): Json<FetchTakeoutUrlRequest>,
) -> impl IntoResponse {
    let url = req.url.trim().to_string();
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "유효한 다운로드 URL(http:// 또는 https://)을 입력해 주세요.",
        );
    }

    if let Some(dir) = req
        .takeout_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        state.set_takeout_dir(dir.to_string()).await;
    }

    {
        let mut js = state.job_state.write().await;
        if *js != JobState::Idle
            || state.trash_action_active.load(Ordering::SeqCst)
            || state.active_takeout_uploads.load(Ordering::SeqCst) > 0
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 다시 시도해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
        *js = JobState::Scanning;
    }

    let cfg = state.effective_config().await;
    if let Err(err) = tokio::fs::create_dir_all(&cfg.takeout_dir).await {
        *state.job_state.write().await = JobState::Idle;
        return error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "Takeout 저장 디렉터리를 생성할 수 없습니다 ({}): {}",
                cfg.takeout_dir, err
            ),
        );
    }

    let client = reqwest::Client::builder()
        .no_proxy()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(err) => {
            *state.job_state.write().await = JobState::Idle;
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("다운로드 URL 연결 실패: {}", format_error_chain(&err)),
            );
        }
    };

    if !resp.status().is_success() {
        let status = resp.status();
        *state.job_state.write().await = JobState::Idle;
        return error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "다운로드 URL 응답 오류 (HTTP {}). 링크가 만료되었거나 인증이 필요합니다.",
                status
            ),
        );
    }

    let total_bytes = resp.content_length().unwrap_or(0);
    let content_disp = resp
        .headers()
        .get(reqwest::header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let safe_name =
        derive_takeout_zip_filename(&url, content_disp.as_deref(), req.filename.as_deref());

    let mut stream = resp.bytes_stream();
    let mut initial_buf = Vec::new();
    while initial_buf.len() < 4 {
        match stream.next().await {
            Some(Ok(chunk)) => {
                if !chunk.is_empty() {
                    initial_buf.extend_from_slice(&chunk);
                }
            }
            Some(Err(err)) => {
                *state.job_state.write().await = JobState::Idle;
                return error_response(
                    StatusCode::BAD_REQUEST,
                    format!("다운로드 스트림 읽기 실패: {}", format_error_chain(&err)),
                );
            }
            None => break,
        }
    }

    if initial_buf.len() < 4 || &initial_buf[..2] != b"PK" {
        *state.job_state.write().await = JobState::Idle;
        return error_response(
            StatusCode::BAD_REQUEST,
            "ZIP 파일 스트림이 아닌 웹페이지(Google 로그인 화면 등)가 반환되었습니다. 이메일 내 버튼 주소 대신, 브라우저에서 다운로드를 시작(즉시 일시정지 가능)한 뒤 다운로드 목록(Ctrl+J)에서 복사한 실제 다운로드 링크(googleusercontent.com)를 입력해 주세요.",
        );
    }

    let dest_path = Path::new(&cfg.takeout_dir).join(&safe_name);
    let part_path = unique_part_path(Path::new(&cfg.takeout_dir), &safe_name);
    let mut file = match tokio::fs::File::create(&part_path).await {
        Ok(f) => f,
        Err(err) => {
            *state.job_state.write().await = JobState::Idle;
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("임시 ZIP 파일 생성 실패: {}", err),
            );
        }
    };

    if let Err(err) = file.write_all(&initial_buf).await {
        let _ = tokio::fs::remove_file(&part_path).await;
        *state.job_state.write().await = JobState::Idle;
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("임시 ZIP 파일 쓰기 실패: {}", err),
        );
    }

    let run_guard = state
        .start_job_run("web", "takeout_fetch", "takeout", false)
        .await;
    state.stop_flag.store(false, Ordering::SeqCst);
    state
        .begin_phase("takeout", JobState::Scanning, total_bytes)
        .await;
    state
        .processed_files
        .store(initial_buf.len() as u64, Ordering::SeqCst);
    state
        .emit_event(
            "takeout",
            JobState::Scanning,
            Some(safe_name.clone()),
            format!(
                "[takeout] URL에서 NAS로 ZIP 직접 다운로드 시작: {}",
                safe_name
            ),
        )
        .await;

    let state_clone = state.clone();
    let name_for_task = safe_name.clone();
    let initial_written = initial_buf.len() as u64;

    let handle = tokio::spawn(async move {
        let outcome: Result<Option<u64>, String> = async {
            let mut written = initial_written;
            let mut last_logged_bytes = written;
            const LOG_STEP_BYTES: u64 = 10 * 1024 * 1024; // 10 MB

            let mut stopped = false;
            while let Some(chunk_res) = stream.next().await {
                if state_clone.is_stopping() {
                    stopped = true;
                    break;
                }

                let chunk = chunk_res.map_err(|err| {
                    format!(
                        "[takeout] 다운로드 스트림 중단 ({}): {}",
                        name_for_task,
                        format_error_chain(&err)
                    )
                })?;

                file.write_all(&chunk).await.map_err(|err| {
                    format!("[takeout] 디스크 쓰기 실패 ({}): {}", name_for_task, err)
                })?;
                written += chunk.len() as u64;
                state_clone.processed_files.store(written, Ordering::SeqCst);

                if written.saturating_sub(last_logged_bytes) >= LOG_STEP_BYTES {
                    last_logged_bytes = written;
                    let mb = written as f64 / (1024.0 * 1024.0);
                    let msg = if total_bytes > 0 {
                        let total_mb = total_bytes as f64 / (1024.0 * 1024.0);
                        format!(
                            "[takeout] ZIP 수신 중: {} ({:.1} MB / {:.1} MB)",
                            name_for_task, mb, total_mb
                        )
                    } else {
                        format!("[takeout] ZIP 수신 중: {} ({:.1} MB)", name_for_task, mb)
                    };
                    state_clone
                        .emit_progress_throttled(
                            "takeout",
                            JobState::Scanning,
                            Some(name_for_task.clone()),
                            || msg,
                        )
                        .await;
                }
            }

            if stopped {
                drop(file);
                Ok(None)
            } else {
                let _ = file.flush().await;
                drop(file);
                let part_for_check = part_path.clone();
                tokio::task::spawn_blocking(move || validate_zip_file(&part_for_check))
                    .await
                    .map_err(|e| {
                        format!(
                            "[takeout] 다운로드된 ZIP 무결성 검증 실패: ZIP 검증 스레드 오류: {}",
                            e
                        )
                    })?
                    .map_err(|err| format!("[takeout] 다운로드된 ZIP 무결성 검증 실패: {}", err))?;

                replace_file_atomically(&part_path, &dest_path)
                    .await
                    .map_err(|err| format!("[takeout] 다운로드 파일 저장 실패: {}", err))?;

                Ok(Some(written))
            }
        }
        .await;

        match outcome {
            Ok(Some(written)) => {
                let _ = verify_single_service(&state_clone, "takeout").await;
                let mb = written as f64 / (1024.0 * 1024.0);
                let msg = format!(
                    "[takeout] URL 다운로드 및 검증 완료: {} ({:.2} MB) — 이제 [동기화] 탭에서 실행할 수 있습니다.",
                    name_for_task, mb
                );
                state_clone.finish_job("takeout", msg.clone()).await;
                run_guard.finish(true, Some(1), Some(msg)).await;
            }
            Ok(None) => {
                let _ = tokio::fs::remove_file(&part_path).await;
                let msg = format!(
                    "[takeout] 사용자 요청으로 ZIP 다운로드 중단 및 임시파일 삭제: {}",
                    name_for_task
                );
                state_clone.finish_job("takeout", msg.clone()).await;
                run_guard.finish(true, Some(0), Some(msg)).await;
            }
            Err(msg) => {
                let _ = tokio::fs::remove_file(&part_path).await;
                state_clone.finish_job_error("takeout", msg.clone()).await;
                run_guard.finish(false, Some(0), Some(msg)).await;
            }
        }
        state_clone.stop_flag.store(false, Ordering::SeqCst);
    });

    *state.job_handle.lock().await = Some(handle);

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "started": true,
            "filename": safe_name,
            "total_bytes": total_bytes,
            "takeout_dir": cfg.takeout_dir
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct StartJobRequest {
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    sources: Vec<String>,
    mode: JobMode,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    include_target_deleted: bool,
    #[serde(default)]
    limit: Option<u64>,
}

async fn start_job(
    State(state): State<Arc<AppState>>,
    Json(req): Json<StartJobRequest>,
) -> impl IntoResponse {
    let mut target_sources: Vec<String> = req
        .sources
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if target_sources.is_empty() {
        if let Some(single) = req
            .source
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            target_sources.push(single.to_string());
        }
    }

    if target_sources.is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "실행할 데이터 소스가 지정되지 않았습니다.",
        );
    }

    {
        let mut js = state.job_state.write().await;
        if *js != JobState::Idle
            || state.trash_action_active.load(Ordering::SeqCst)
            || state.active_takeout_uploads.load(Ordering::SeqCst) > 0
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "Job is already running",
                    "state": *js
                })),
            )
                .into_response();
        }
        *js = req.mode.initial_state();
    }

    let cfg = state.effective_config().await;
    let mut pipelines = Vec::with_capacity(target_sources.len());
    for src_name in &target_sources {
        match SyncPipeline::from_config(state.clone(), cfg.clone(), src_name) {
            Ok(p) => pipelines.push((src_name.clone(), p.with_limit(req.limit))),
            Err(e) => {
                *state.job_state.write().await = JobState::Idle;
                return error_response(StatusCode::BAD_REQUEST, e);
            }
        }
    }

    state.stop_flag.store(false, Ordering::SeqCst);
    let state_clone = state.clone();
    let mode = req.mode;
    let dry_run = req.dry_run;
    let include_target_deleted = req.include_target_deleted;
    let total_sources = pipelines.len();

    let handle = tokio::spawn(async move {
        for (idx, (source, pipeline)) in pipelines.into_iter().enumerate() {
            let is_last = idx + 1 == total_sources;
            state_clone.batch_active.store(!is_last, Ordering::SeqCst);

            if state_clone.is_stopping() {
                state_clone.batch_active.store(false, Ordering::SeqCst);
                state_clone
                    .finish_job(&source, "일괄 실행 도중 안전 일시정지되었습니다.")
                    .await;
                state_clone.stop_flag.store(false, Ordering::SeqCst);
                return;
            }

            let run_guard = state_clone
                .start_job_run("web", mode.as_str(), &source, dry_run)
                .await;

            if total_sources > 1 {
                state_clone
                    .emit_event(
                        &source,
                        mode.initial_state(),
                        None,
                        format!(
                            "[{}/{}] '{}' 작업을 시작합니다.",
                            idx + 1,
                            total_sources,
                            source
                        ),
                    )
                    .await;
            }

            let res = match mode {
                JobMode::Auto => pipeline.run_auto().await,
                JobMode::Scan => pipeline.run_scan().await,
                JobMode::Sync => pipeline.run_sync().await,
                JobMode::Delete => {
                    pipeline
                        .run_delete_with_options(dry_run, include_target_deleted)
                        .await
                }
            };

            match res {
                Ok(_) => {
                    if !is_last && state_clone.is_stopping() {
                        state_clone.batch_active.store(false, Ordering::SeqCst);
                        state_clone
                            .finish_job(&source, "일괄 실행 도중 안전 일시정지되었습니다.")
                            .await;
                        run_guard.finish(true, None, None).await;
                        state_clone.stop_flag.store(false, Ordering::SeqCst);
                        return;
                    }
                    run_guard.finish(true, None, None).await;
                }
                Err(err) => {
                    state_clone.batch_active.store(false, Ordering::SeqCst);
                    let msg = format!("작업 중 오류 발생: {}", err);
                    state_clone.finish_job_error(&source, msg.clone()).await;
                    run_guard.finish(false, None, Some(msg)).await;
                    state_clone.stop_flag.store(false, Ordering::SeqCst);
                    return;
                }
            }
        }

        state_clone.batch_active.store(false, Ordering::SeqCst);
        state_clone.stop_flag.store(false, Ordering::SeqCst);
    });

    *state.job_handle.lock().await = Some(handle);

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "started": true,
            "sources": target_sources,
            "mode": req.mode,
            "dry_run": req.dry_run,
            "include_target_deleted": req.include_target_deleted,
            "limit": req.limit
        })),
    )
        .into_response()
}

async fn stop_job(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let stopping = state.request_stop().await;
    (StatusCode::OK, Json(json!({ "stopping": stopping }))).into_response()
}

#[derive(Debug, Deserialize)]
struct RetryFailedRequest {
    source: String,
}

async fn retry_failed(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RetryFailedRequest>,
) -> impl IntoResponse {
    match state.db.reset_failed_files(&req.source).await {
        Ok(count) => (StatusCode::OK, Json(json!({ "reset_count": count }))).into_response(),
        Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairMode {
    Anomalies,
    StageGdriveToAlbum,
    AlbumToNextcloud,
    ImmichDuplicates,
    ImmichBurstStack,
    ImmichSimilarSceneStack,
    ImmichDistinctDismiss,
    ImmichBrokenAssets,
    RestoreTrashedMovs,
    AuditImmichTrash,
    RestoreRecommendedTrash,
    TakeoutReconcile,
    All,
}

impl RepairMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            RepairMode::Anomalies => "anomalies",
            RepairMode::StageGdriveToAlbum => "stage_gdrive_to_album",
            RepairMode::AlbumToNextcloud => "album_to_nextcloud",
            RepairMode::ImmichDuplicates => "immich_duplicates",
            RepairMode::ImmichBurstStack => "immich_burst_stack",
            RepairMode::ImmichSimilarSceneStack => "immich_similar_scene_stack",
            RepairMode::ImmichDistinctDismiss => "immich_distinct_dismiss",
            RepairMode::ImmichBrokenAssets => "immich_broken_assets",
            RepairMode::RestoreTrashedMovs => "restore_trashed_movs",
            RepairMode::AuditImmichTrash => "audit_trash",
            RepairMode::RestoreRecommendedTrash => "restore_recommended_trash",
            RepairMode::TakeoutReconcile => "takeout_reconcile",
            RepairMode::All => "all",
        }
    }
}

#[derive(Debug, Deserialize)]
struct StartRepairRequest {
    mode: RepairMode,
    #[serde(default)]
    album_name: Option<String>,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    limit: Option<u64>,
    #[serde(default)]
    ignore_merged_winners: bool,
}

async fn start_repair_job(
    State(state): State<Arc<AppState>>,
    Json(req): Json<StartRepairRequest>,
) -> impl IntoResponse {
    let cfg = state.effective_config().await;
    let album_name = req
        .album_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("to-nextcloud")
        .to_string();
    let dry_run = req.dry_run;
    let limit = req.limit.filter(|&n| n > 0);
    let ignore_merged_winners = req.ignore_merged_winners;

    if matches!(req.mode, RepairMode::AlbumToNextcloud | RepairMode::All) && !cfg.enable_nextcloud {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Nextcloud 연동이 활성화되어 있지 않습니다. 설정 탭에서 Nextcloud를 먼저 활성화해 주세요.",
        );
    }

    if matches!(
        req.mode,
        RepairMode::StageGdriveToAlbum
            | RepairMode::ImmichDuplicates
            | RepairMode::ImmichBurstStack
            | RepairMode::ImmichSimilarSceneStack
            | RepairMode::ImmichDistinctDismiss
            | RepairMode::ImmichBrokenAssets
            | RepairMode::RestoreTrashedMovs
            | RepairMode::AuditImmichTrash
            | RepairMode::RestoreRecommendedTrash
            | RepairMode::TakeoutReconcile
    ) && (cfg.immich_url.trim().is_empty() || cfg.immich_api_key.trim().is_empty())
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Immich 서버 URL 또는 API Key가 설정되어 있지 않습니다.",
        );
    }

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

    {
        let mut js = state.job_state.write().await;
        if *js != JobState::Idle
            || state.trash_action_active.load(Ordering::SeqCst)
            || state.active_takeout_uploads.load(Ordering::SeqCst) > 0
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "Job is already running",
                    "state": *js
                })),
            )
                .into_response();
        }
        *js = JobState::Syncing;
    }

    state.stop_flag.store(false, Ordering::SeqCst);
    let state_clone = state.clone();
    let mode = req.mode;
    let album_for_task = album_name.clone();
    let job_type = format!("repair:{}", mode.as_str());
    let run_source = if mode == RepairMode::TakeoutReconcile {
        "takeout"
    } else {
        "repair"
    };

    let handle = tokio::spawn(async move {
        let run_guard = state_clone
            .start_job_run("web", &job_type, run_source, dry_run)
            .await;

        let res = match mode {
            RepairMode::Anomalies => {
                run_repair_nextcloud_anomalies_with_limit(state_clone.clone(), cfg, limit).await
            }
            RepairMode::StageGdriveToAlbum => {
                run_stage_gdrive_to_immich_album_with_limit(
                    state_clone.clone(),
                    cfg,
                    &album_for_task,
                    limit,
                )
                .await
            }
            RepairMode::AlbumToNextcloud => {
                run_move_immich_album_to_nextcloud_with_limit(
                    state_clone.clone(),
                    cfg,
                    &album_for_task,
                    limit,
                )
                .await
            }
            RepairMode::ImmichDuplicates => {
                run_merge_immich_duplicates_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::ImmichBurstStack => {
                run_stack_immich_bursts_with_limit(state_clone.clone(), cfg, dry_run, limit).await
            }
            RepairMode::ImmichSimilarSceneStack => {
                run_stack_immich_similar_scenes_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::ImmichDistinctDismiss => {
                run_dismiss_immich_distinct_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::ImmichBrokenAssets => {
                run_repair_immich_broken_assets_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::RestoreTrashedMovs => {
                run_restore_immich_trashed_movs_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::AuditImmichTrash => {
                run_audit_immich_trash_with_limit(state_clone.clone(), cfg, dry_run, limit).await
            }
            RepairMode::RestoreRecommendedTrash => {
                run_restore_recommended_trash_with_limit(state_clone.clone(), cfg, dry_run, limit)
                    .await
            }
            RepairMode::TakeoutReconcile => {
                run_takeout_reconcile_with_options(
                    state_clone.clone(),
                    cfg,
                    dry_run,
                    limit,
                    ignore_merged_winners,
                )
                .await
            }
            RepairMode::All => {
                state_clone.batch_active.store(true, Ordering::SeqCst);
                let first = run_repair_nextcloud_anomalies_with_limit(
                    state_clone.clone(),
                    cfg.clone(),
                    limit,
                )
                .await;
                state_clone.batch_active.store(false, Ordering::SeqCst);
                match first {
                    Ok(c1) => {
                        if state_clone.is_stopping() {
                            state_clone
                                .finish_job("repair", "사후 보정 작업이 일시정지되었습니다.")
                                .await;
                            Ok(c1)
                        } else {
                            run_move_immich_album_to_nextcloud_with_limit(
                                state_clone.clone(),
                                cfg,
                                &album_for_task,
                                limit,
                            )
                            .await
                            .map(|c2| c1 + c2)
                        }
                    }
                    Err(e) => Err(e),
                }
            }
        };

        match res {
            Ok(count) => {
                run_guard.finish(true, Some(count as i64), None).await;
            }
            Err(err) => {
                state_clone.batch_active.store(false, Ordering::SeqCst);
                let msg = format!("사후 보정 중 오류 발생: {:#}", err);
                state_clone.finish_job_error(run_source, msg.clone()).await;
                run_guard.finish(false, Some(0), Some(msg)).await;
            }
        }
        state_clone.stop_flag.store(false, Ordering::SeqCst);
    });

    *state.job_handle.lock().await = Some(handle);

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "started": true,
            "mode": req.mode,
            "album_name": album_name,
            "dry_run": dry_run,
            "limit": limit
        })),
    )
        .into_response()
}

async fn get_trash_audit_report(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let guard = state.trash_audit_report.read().await;
    match guard.as_ref() {
        Some(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        None => (
            StatusCode::OK,
            Json(json!({ "report": serde_json::Value::Null })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct TrashAuditActionRequest {
    asset_id: String,
    action: TrashSingleAction,
}

struct TrashActionActiveGuard {
    state: Arc<AppState>,
}

impl Drop for TrashActionActiveGuard {
    fn drop(&mut self) {
        self.state
            .trash_action_active
            .store(false, Ordering::SeqCst);
    }
}

async fn handle_trash_audit_action(
    State(state): State<Arc<AppState>>,
    Json(req): Json<TrashAuditActionRequest>,
) -> impl IntoResponse {
    let asset_id = req.asset_id.trim();
    if !is_valid_asset_id_param(asset_id) {
        return error_response(StatusCode::BAD_REQUEST, "유효하지 않은 자산 ID 형식입니다.");
    }

    let _action_lock = state.trash_action_lock.lock().await;
    let _active_guard = {
        let js = state.job_state.write().await;
        if *js != JobState::Idle || state.active_takeout_uploads.load(Ordering::SeqCst) > 0 {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 단건 처리를 실행해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
        state.trash_action_active.store(true, Ordering::SeqCst);
        TrashActionActiveGuard {
            state: Arc::clone(&state),
        }
    };

    match execute_single_trash_action(&state, asset_id, req.action).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => error_response(StatusCode::BAD_GATEWAY, err),
    }
}

async fn get_duplicate_merge_report(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let guard = state.duplicate_merge_report.read().await;
    match guard.as_ref() {
        Some(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        None => (
            StatusCode::OK,
            Json(json!({ "report": serde_json::Value::Null })),
        )
            .into_response(),
    }
}

async fn get_takeout_reconcile_report(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let guard = state.takeout_reconcile_report.read().await;
    match guard.as_ref() {
        Some(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        None => (
            StatusCode::OK,
            Json(json!({ "report": serde_json::Value::Null })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct TakeoutReconcileRestoreRequest {
    asset_id: String,
}

async fn handle_takeout_reconcile_restore(
    State(state): State<Arc<AppState>>,
    Json(req): Json<TakeoutReconcileRestoreRequest>,
) -> impl IntoResponse {
    let asset_id = req.asset_id.trim();
    if !is_valid_asset_id_param(asset_id) {
        return error_response(StatusCode::BAD_REQUEST, "유효하지 않은 자산 ID 형식입니다.");
    }

    let _action_lock = state.trash_action_lock.lock().await;
    let _active_guard = {
        let js = state.job_state.write().await;
        if *js != JobState::Idle || state.active_takeout_uploads.load(Ordering::SeqCst) > 0 {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 복원을 실행해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
        state.trash_action_active.store(true, Ordering::SeqCst);
        TrashActionActiveGuard {
            state: Arc::clone(&state),
        }
    };

    match execute_single_takeout_trash_restore(&state, asset_id).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => error_response(StatusCode::BAD_GATEWAY, err),
    }
}

#[derive(Debug, Deserialize)]
struct DuplicateMergeActionRequest {
    duplicate_id: String,
    action: DuplicateMergeSingleAction,
    #[serde(default)]
    expected_winner_id: Option<String>,
    #[serde(default)]
    expected_loser_ids: Option<Vec<String>>,
}

async fn handle_duplicate_merge_action(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DuplicateMergeActionRequest>,
) -> impl IntoResponse {
    let duplicate_id = req.duplicate_id.trim();
    if !is_valid_asset_id_param(duplicate_id) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "유효하지 않은 중복 그룹 ID 형식입니다.",
        );
    }

    let _action_lock = state.trash_action_lock.lock().await;
    let _active_guard = {
        let js = state.job_state.write().await;
        if *js != JobState::Idle || state.active_takeout_uploads.load(Ordering::SeqCst) > 0 {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "다른 작업 또는 ZIP 업로드가 실행 중입니다. 완료 후 단건 처리를 실행해 주세요.",
                    "state": *js
                })),
            )
                .into_response();
        }
        state.trash_action_active.store(true, Ordering::SeqCst);
        TrashActionActiveGuard {
            state: Arc::clone(&state),
        }
    };

    match execute_single_duplicate_merge_action(
        &state,
        duplicate_id,
        req.action,
        req.expected_winner_id.as_deref(),
        req.expected_loser_ids.as_deref(),
    )
    .await
    {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => error_response(StatusCode::BAD_GATEWAY, err),
    }
}

async fn proxy_immich_thumbnail(
    State(state): State<Arc<AppState>>,
    AxumPath(asset_id): AxumPath<String>,
) -> impl IntoResponse {
    if !is_valid_asset_id_param(&asset_id) {
        return error_response(StatusCode::BAD_REQUEST, "유효하지 않은 자산 ID 형식입니다.");
    }

    let cfg = state.effective_config().await;
    if cfg.immich_url.trim().is_empty() || cfg.immich_api_key.trim().is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Immich 서버 URL 또는 API Key가 설정되어 있지 않습니다.",
        );
    }

    let limiter = RateLimiter::new((cfg.rate_limit_rps * 10.0).max(50.0), 1);
    let target = ImmichTarget::new_with_client(
        cfg.immich_url,
        cfg.immich_api_key,
        state.http_client.clone(),
        limiter,
    );

    match target.fetch_thumbnail_bytes(&asset_id).await {
        Ok(Some((bytes, content_type))) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "private, max-age=300".to_string()),
            ],
            bytes,
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => error_response(StatusCode::BAD_GATEWAY, err),
    }
}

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
    let level = q
        .level
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let limit = q.limit.unwrap_or(200).clamp(1, 500);

    match state
        .db
        .get_event_logs(level.as_deref(), q.run_id, q.after_id, limit)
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

async fn sse_events(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.event_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(ev) => {
            let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
            Some(Ok(Event::default().data(data)))
        }
        Err(_) => None,
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn error_response(status: StatusCode, err: impl std::fmt::Display) -> axum::response::Response {
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::db::{CheckpointDB, FileUpsert};
    use axum::body::to_bytes;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_status_includes_repair_info_and_repair_endpoint_validation() {
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        db.upsert_files(&[
            FileUpsert {
                source_type: "mybox".to_string(),
                resource_id: "res_lp_1".to_string(),
                name: "livephoto.,zip".to_string(),
                parent_path: "/2023".to_string(),
                size: 100,
                created_time: "2023-05-01T00:00:00Z".to_string(),
                modified_time: "2023-05-01T00:00:00Z".to_string(),
                target_type: "nextcloud".to_string(),
                sha1_hash: None,
            },
            FileUpsert {
                source_type: "takeout".to_string(),
                resource_id: "Takeout/드라이브/업무/시안.png".to_string(),
                name: "시안.png".to_string(),
                parent_path: "/업무".to_string(),
                size: 200,
                created_time: "2025-05-01T00:00:00Z".to_string(),
                modified_time: "2025-05-01T00:00:00Z".to_string(),
                target_type: "immich".to_string(),
                sha1_hash: Some("sha1_drive".to_string()),
            },
        ])
        .await
        .unwrap();
        db.mark_file_uploaded(
            "mybox",
            "res_lp_1",
            "sha1",
            "/Cloud-Backup/MyBox/2023/livephoto.,zip",
            "UPLOADED",
        )
        .await
        .unwrap();
        db.mark_file_uploaded(
            "takeout",
            "Takeout/드라이브/업무/시안.png",
            "sha1_drive",
            "asset-drive-1",
            "created",
        )
        .await
        .unwrap();

        let tmp = tempfile::TempDir::new().unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("test.db").to_str().unwrap().to_string(),
            enable_nextcloud: false,
            ..Default::default()
        };
        let state = AppState::new(db, cfg);
        let app = build_router(state);

        // 1. Check GET /api/status includes repair_info
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["repair_info"]["nextcloud_anomaly_count"], 1);
        assert_eq!(val["repair_info"]["gdrive_immich_count"], 1);
        assert_eq!(val["repair_info"]["default_album_name"], "to-nextcloud");

        // 2. Check POST /api/jobs/repair rejects album_to_nextcloud when Nextcloud is disabled
        let resp2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "album_to_nextcloud",
                            "album_name": "to-nextcloud"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.status(), StatusCode::BAD_REQUEST);

        // 3. Check POST /api/jobs/repair rejects immich_duplicates when Immich is unconfigured
        let resp3 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "immich_duplicates",
                            "dry_run": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp3.status(), StatusCode::BAD_REQUEST);

        // 4. Check POST /api/jobs/repair rejects immich_broken_assets when Immich is unconfigured
        let resp4 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "immich_broken_assets",
                            "dry_run": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp4.status(), StatusCode::BAD_REQUEST);

        // 5. Check POST /api/jobs/repair rejects restore_trashed_movs when Immich is unconfigured
        let resp5 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "restore_trashed_movs",
                            "dry_run": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp5.status(), StatusCode::BAD_REQUEST);

        // 6. Check POST /api/jobs/repair rejects audit_immich_trash when Immich is unconfigured
        let resp6 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "audit_immich_trash",
                            "dry_run": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp6.status(), StatusCode::BAD_REQUEST);

        // 6b. Check POST /api/jobs/repair rejects immich_burst_stack when Immich is unconfigured
        let resp6b = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "immich_burst_stack",
                            "dry_run": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp6b.status(), StatusCode::BAD_REQUEST);

        // 6c. Check POST /api/jobs/repair rejects new Policy v7 modes when Immich is unconfigured
        for mode in [
            "immich_similar_scene_stack",
            "immich_distinct_dismiss",
            "restore_recommended_trash",
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/jobs/repair")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({
                                "mode": mode,
                                "dry_run": true
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "mode={mode}");
        }

        // 7. Check GET /api/trash-audit/report returns null when no report exists
        let resp7 = app
            .oneshot(
                Request::builder()
                    .uri("/api/trash-audit/report")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp7.status(), StatusCode::OK);
        let rep_val: serde_json::Value =
            serde_json::from_slice(&to_bytes(resp7.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(rep_val["report"].is_null());
    }

    #[tokio::test]
    async fn test_trash_audit_thumbnail_proxy_and_single_actions_with_conflict_guard() {
        use crate::trash_audit::{
            TrashAuditAssetSummary, TrashAuditEntry, TrashAuditReport, TrashAuditResolution,
            TrashAuditSummary, TrashAuditVerdict,
        };
        use wiremock::matchers::{body_json, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mock_server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("web_audit.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        // Seed an audit report containing a NeedsReview item and a NoMatch (standalone) item
        let mut seeded = TrashAuditReport {
            generated_at: "2026-11-27T00:00:00Z".to_string(),
            immich_url: mock_server.uri(),
            policy_version: crate::trash_audit::TRASH_AUDIT_POLICY_VERSION,
            summary: TrashAuditSummary {
                skipped_videos: 2,
                ..Default::default()
            },
            entries: vec![
                TrashAuditEntry {
                    trashed: TrashAuditAssetSummary {
                        id: "asset-review-1".to_string(),
                        original_file_name: "IMG_REVIEW.jpg".to_string(),
                        media_kind: "IMAGE".to_string(),
                        width: Some(4000),
                        height: Some(3000),
                        file_size: Some(123456),
                        capture_time: None,
                        duration_secs: None,
                        live_photo_video_id: None,
                        duplicate_id: None,
                    },
                    matched: None,
                    verdict: TrashAuditVerdict::NeedsReview,
                    resolution: TrashAuditResolution::Pending,
                    match_source: None,
                    dhash_distance: Some(10),
                    similarity_score: Some(0.88),
                    chroma_mae: Some(0.12),
                    max_patch_mae: None,
                    p98_luma_diff: None,
                    aspect_ratio_diff: Some(0.01),
                    reason: "색상 차이".to_string(),
                },
                TrashAuditEntry {
                    trashed: TrashAuditAssetSummary {
                        id: "asset-solo-2".to_string(),
                        original_file_name: "SOLO_DELETE.jpg".to_string(),
                        media_kind: "IMAGE".to_string(),
                        width: Some(1000),
                        height: Some(1000),
                        file_size: Some(50000),
                        capture_time: None,
                        duration_secs: None,
                        live_photo_video_id: None,
                        duplicate_id: None,
                    },
                    matched: None,
                    verdict: TrashAuditVerdict::NoMatch,
                    resolution: TrashAuditResolution::Pending,
                    match_source: None,
                    dhash_distance: None,
                    similarity_score: None,
                    chroma_mae: None,
                    max_patch_mae: None,
                    p98_luma_diff: None,
                    aspect_ratio_diff: None,
                    reason: "단독 삭제본".to_string(),
                },
            ],
        };
        seeded.recompute_summary();
        *state.trash_audit_report.write().await = Some(seeded);

        let app = build_router(state.clone());

        // 1. Thumbnail proxy: valid asset ID streams image + Cache-Control header
        Mock::given(method("GET"))
            .and(path("/api/assets/asset-review-1/thumbnail"))
            .and(query_param("size", "thumbnail"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(vec![0x89, 0x50, 0x4E, 0x47], "image/png"),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let ok_thumb = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/immich/thumbnail/asset-review-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_thumb.status(), StatusCode::OK);
        assert_eq!(
            ok_thumb.headers().get(header::CONTENT_TYPE).unwrap(),
            "image/png"
        );
        assert_eq!(
            ok_thumb.headers().get(header::CACHE_CONTROL).unwrap(),
            "private, max-age=300"
        );
        let thumb_bytes = to_bytes(ok_thumb.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&thumb_bytes[..], &[0x89, 0x50, 0x4E, 0x47]);

        // 2. Thumbnail proxy: path traversal / invalid chars rejected with 400
        for bad_uri in [
            "/api/immich/thumbnail/..%2Fetc%2Fpasswd",
            "/api/immich/thumbnail/bad.asset",
            "/api/immich/thumbnail/id$evil",
        ] {
            let bad_resp = app
                .clone()
                .oneshot(Request::builder().uri(bad_uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(
                bad_resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for {}",
                bad_uri
            );
        }

        // 3. Action endpoint returns 409 Conflict when job_state != Idle
        *state.job_state.write().await = JobState::Syncing;
        let conflict_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/trash-audit/action")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "asset_id": "asset-review-1", "action": "restore" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);
        *state.job_state.write().await = JobState::Idle;

        // 3b. Reverse conflict guard: background repair job is rejected with 409 while single action is active
        state.trash_action_active.store(true, Ordering::SeqCst);
        let repair_conflict = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "mode": "audit_immich_trash", "dry_run": true }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(repair_conflict.status(), StatusCode::CONFLICT);
        state.trash_action_active.store(false, Ordering::SeqCst);

        // 4. Single restore on NeedsReview item updates report resolution & summary
        Mock::given(method("POST"))
            .and(path("/api/trash/restore/assets"))
            .and(body_json(json!({ "ids": ["asset-review-1"] })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "count": 1 })))
            .expect(1)
            .mount(&mock_server)
            .await;

        let restore_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/trash-audit/action")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "asset_id": "asset-review-1", "action": "restore" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(restore_resp.status(), StatusCode::OK);
        let restore_json: serde_json::Value = serde_json::from_slice(
            &to_bytes(restore_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(restore_json["resolution"], "restored");
        assert_eq!(restore_json["summary"]["restored_count"], 1);

        // 5. Single permanent delete on NoMatch (standalone!) item works freely (Non-Gate principle)
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["asset-solo-2"], "force": true })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        let delete_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/trash-audit/action")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "asset_id": "asset-solo-2", "action": "delete" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(delete_resp.status(), StatusCode::OK);
        let delete_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(delete_resp.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(delete_json["resolution"], "deleted");
        assert_eq!(delete_json["summary"]["deleted_count"], 1);
        assert_eq!(delete_json["summary"]["restored_count"], 1);
    }

    #[tokio::test]
    async fn test_fetch_takeout_url_records_failed_and_completed_job_runs_with_item_counts() {
        use std::io::Write;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mock_server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let takeout_dir = tmp.path().join("takeout");
        std::fs::create_dir_all(&takeout_dir).unwrap();

        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("fetch_run.db")
                .to_str()
                .unwrap()
                .to_string(),
            takeout_dir: takeout_dir.to_str().unwrap().to_string(),
            ..Default::default()
        };
        let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
        let state = AppState::new(db, cfg);
        let app = build_router(state.clone());

        // 1. Corrupt ZIP starting with "PK" passes header sniff, then fails validate_zip_file
        let mut corrupt_bytes = b"PK\x03\x04".to_vec();
        corrupt_bytes.extend_from_slice(&vec![0xAB; 256]);
        Mock::given(method("GET"))
            .and(path("/corrupt.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(corrupt_bytes, "application/zip"))
            .expect(1)
            .mount(&mock_server)
            .await;

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/takeout/fetch-url")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "url": format!("{}/corrupt.zip", mock_server.uri()),
                            "filename": "corrupt.zip"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        if let Some(handle) = state.job_handle.lock().await.take() {
            handle.await.unwrap();
        }

        let runs = state.db.get_recent_job_runs(10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].trigger, "web");
        assert_eq!(runs[0].job_type, "takeout_fetch");
        assert_eq!(runs[0].source, "takeout");
        assert_eq!(runs[0].status, "failed");
        assert_eq!(runs[0].processed_count, 0);
        assert!(runs[0].error_count >= 1);
        assert!(runs[0]
            .summary
            .as_deref()
            .unwrap_or("")
            .contains("무결성 검증 실패"));

        let run_logs = state
            .db
            .get_event_logs(None, Some(runs[0].id), None, 20)
            .await
            .unwrap();
        assert!(
            run_logs
                .iter()
                .any(|l| l.message.contains("URL에서 NAS로 ZIP 직접 다운로드 시작")),
            "initial start log should attach to run_id"
        );
        assert!(
            run_logs.iter().any(|l| l.level == "error"),
            "failure error log should attach to run_id"
        );

        // 2. Valid ZIP records status = "completed" and processed_count = 1 (never raw byte count)
        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut cursor);
            let options = zip::write::SimpleFileOptions::default();
            writer.start_file("Takeout/hello.txt", options).unwrap();
            writer.write_all(b"hello takeout archive").unwrap();
            writer.finish().unwrap();
        }
        let valid_zip = cursor.into_inner();
        assert!(valid_zip.len() > 10);

        Mock::given(method("GET"))
            .and(path("/valid.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(valid_zip, "application/zip"))
            .expect(1)
            .mount(&mock_server)
            .await;

        let ok_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/takeout/fetch-url")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "url": format!("{}/valid.zip", mock_server.uri()),
                            "filename": "valid.zip"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);

        if let Some(handle) = state.job_handle.lock().await.take() {
            handle.await.unwrap();
        }

        let runs = state.db.get_recent_job_runs(10).await.unwrap();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].trigger, "web");
        assert_eq!(runs[0].job_type, "takeout_fetch");
        assert_eq!(runs[0].source, "takeout");
        assert_eq!(runs[0].status, "completed");
        assert_eq!(runs[0].processed_count, 1);
        assert_eq!(runs[0].error_count, 0);
    }

    #[tokio::test]
    async fn test_start_job_and_repair_job_record_web_job_runs() {
        let tmp = tempfile::TempDir::new().unwrap();
        let takeout_dir = tmp.path().join("takeout_empty");
        std::fs::create_dir_all(&takeout_dir).unwrap();

        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("start_job.db")
                .to_str()
                .unwrap()
                .to_string(),
            takeout_dir: takeout_dir.to_str().unwrap().to_string(),
            ..Default::default()
        };
        let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
        let state = AppState::new(db, cfg);
        let app = build_router(state.clone());

        // 1. POST /api/jobs/start (scan on empty takeout dir) -> trigger = "web", job_type = "scan"
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/start")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "source": "takeout",
                            "mode": "scan"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        if let Some(handle) = state.job_handle.lock().await.take() {
            handle.await.unwrap();
        }

        let runs = state.db.get_recent_job_runs(10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].trigger, "web");
        assert_eq!(runs[0].job_type, "scan");
        assert_eq!(runs[0].source, "takeout");
        assert_eq!(runs[0].status, "completed");
        assert!(!runs[0].dry_run);

        // 2. POST /api/jobs/repair (anomalies on empty DB) -> trigger = "web", job_type = "repair:anomalies"
        let repair_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/jobs/repair")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "mode": "anomalies"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(repair_resp.status(), StatusCode::ACCEPTED);

        if let Some(handle) = state.job_handle.lock().await.take() {
            handle.await.unwrap();
        }

        let runs = state.db.get_recent_job_runs(10).await.unwrap();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].trigger, "web");
        assert_eq!(runs[0].job_type, "repair:anomalies");
        assert_eq!(runs[0].source, "repair");
        assert_eq!(runs[0].status, "completed");
        assert_eq!(runs[0].processed_count, 0);
    }

    #[test]
    fn test_ui_html_assembly_replaces_all_placeholders() {
        let html = UI_HTML.as_str();
        assert!(html.starts_with("<!DOCTYPE html>"));
        assert!(html.trim_end().ends_with("</html>"));
        assert!(!html.contains("/*__INLINE_"));
        assert!(html.contains("--bg: #09090b;"));
        assert!(html.contains("function connectSSE()"));
        assert!(html.contains("function confirmBulkBurstStack()"));
    }
}
