use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use mybox_immich_sync::config::AppConfig;
use mybox_immich_sync::db::CheckpointDB;
use mybox_immich_sync::state::{AppState, JobState, LogLevel};
use mybox_immich_sync::web::build_router;
use serde_json::{json, Value};
use std::io::{Cursor, Write};
use tempfile::TempDir;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use zip::write::SimpleFileOptions;
use zip::ZipWriter;

fn build_sample_takeout_zip_bytes() -> Vec<u8> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut cursor);
        let opts = SimpleFileOptions::default();
        zip.start_file("Takeout/Google Photos/2026/beach.jpg", opts)
            .unwrap();
        zip.write_all(b"fake_jpeg_bytes_12345").unwrap();
        zip.finish().unwrap();
    }
    cursor.into_inner()
}

#[tokio::test]
async fn test_web_dashboard_connection_and_job_lifecycle() {
    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("web_test.db");

    // Mock MYBOX storage endpoint for connection test (official Open API)
    Mock::given(method("GET"))
        .and(path("/v1/drive/storage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "usedBytes": 10737418240_i64,
            "quotaBytes": 32212254720_i64,
            "maxFileBytes": 10737418240_i64
        })))
        .mount(&mock_server)
        .await;

    // Mock Immich ping endpoint for connection test
    Mock::given(method("GET"))
        .and(path("/api/server/ping"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "res": "pong" })))
        .mount(&mock_server)
        .await;

    // Mock MYBOX list_page for scan job (returns 2 items to verify sample limit=1)
    Mock::given(method("GET"))
        .and(path("/v1/drive/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 2,
            "subFolderCount": 0,
            "resources": [
                {
                    "resourceId": "web_photo_1",
                    "name": "sunset.jpg",
                    "type": "file",
                    "size": 12345,
                    "createdAt": "2026-10-01T00:00:00Z",
                    "modifiedAt": "2026-10-01T00:00:00Z"
                },
                {
                    "resourceId": "web_photo_2",
                    "name": "ocean.jpg",
                    "type": "file",
                    "size": 23456,
                    "createdAt": "2026-10-02T00:00:00Z",
                    "modifiedAt": "2026-10-02T00:00:00Z"
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: temp_dir.path().join("tmp").to_str().unwrap().to_string(),
        mybox_pat: "my_secret_pat_token".to_string(),
        mybox_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "immich_secret_key".to_string(),
        enable_nextcloud: false,
        concurrency: 4,
        rate_limit_rps: 100.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    // 1. GET / serves embedded 3-tab Korean Web UI without emojis or gradients
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let html = String::from_utf8_lossy(&html_bytes);
    assert!(html.contains("네이버 MYBOX"));
    assert!(html.contains("Immich"));
    assert!(html.contains("id=\"navTabSync\""));
    assert!(html.contains("id=\"navTabCleanup\""));
    assert!(html.contains("id=\"navTabSettings\""));
    assert!(html.contains("id=\"syncView\""));
    assert!(html.contains("id=\"cleanupView\""));
    assert!(html.contains("id=\"chkIncludeTargetDeleted\""));
    assert!(html.contains("id=\"settingsView\""));
    assert!(html.contains("id=\"zipDropzone\""));
    assert!(html.contains("id=\"cfgTakeoutDir\""));
    assert!(html.contains("id=\"cfgTakeoutAutoDelete\""));
    assert!(html.contains("id=\"btnCleanupTakeoutZips\""));
    assert!(html.contains("id=\"takeoutWarningsBox\""));
    assert!(html.contains("id=\"takeoutReconcileModal\""));
    assert!(html.contains("id=\"chkTakeoutIgnoreMergedWinners\""));
    assert!(html.contains("executeTakeoutReconcileFromModal"));
    assert!(html.contains("openTakeoutReconcileModal"));
    assert!(html.contains("restoreTakeoutTrashAsset"));
    assert!(html.contains("data-filename=\"${escapeHtml(a.name)}\""));
    assert!(html.contains("data-asset-id=\"${escapeHtml(e.immich_asset_id)}\""));
    assert!(!html.contains("deleteTakeoutArchive('"));
    assert!(!html.contains("restoreTakeoutTrashAsset('"));
    assert!(html.contains("Google 포토 · 드라이브 (Google Takeout)"));
    assert!(!html.contains("id=\"cfgGdriveToken\""));
    assert!(html.contains("id=\"sampleLimitSelect\""));
    assert!(html.contains("id=\"btnRepairBrokenDryRun\""));
    assert!(html.contains("id=\"btnRepairBrokenExecute\""));
    assert!(html.contains("id=\"btnRestoreTrashedMovDryRun\""));
    assert!(html.contains("id=\"btnRestoreTrashedMovExecute\""));
    assert!(html.contains("id=\"btnAuditTrashDryRun\""));
    assert!(html.contains("id=\"btnAuditTrashExecute\""));
    assert!(html.contains("id=\"btnAuditTrashRestoreRecommended\""));
    assert!(html.contains("id=\"btnOpenTrashAuditModal\""));
    assert!(html.contains("id=\"trashAuditModal\""));
    assert!(html.contains("id=\"trashAuditPanel\""));
    assert!(html.contains("id=\"btnModalAuditTrashExecute\""));
    assert!(html.contains("id=\"btnModalAuditTrashRestoreRecommended\""));
    assert!(html.contains("confirmBulkTrashRestore"));
    assert!(html.contains("'repair:restore_recommended_trash'"));
    assert!(html.contains("id=\"btnCloseTrashAuditModal\""));
    assert!(html.contains("id=\"trashAuditModalBody\""));
    assert!(html.contains("role=\"dialog\""));
    assert!(html.contains("openTrashAuditModal"));
    assert!(html.contains("closeTrashAuditModal"));
    let modal_pos = html.find("id=\"trashAuditModal\"").unwrap();
    let panel_pos = html.find("id=\"trashAuditPanel\"").unwrap();
    assert!(panel_pos > modal_pos);
    assert!(html.contains("toggleTheme"));
    assert!(html.contains("escapeHtml"));
    assert_ui_3_tab_console_and_constraints(&html);

    // 2. Before connection verification, Sync and Cleanup tabs are locked (disabled)
    let init_status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_status_resp.status(), StatusCode::OK);
    let init_status: Value = serde_json::from_slice(
        &to_bytes(init_status_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(init_status["readiness"]["targets_ready"], false);
    assert_eq!(init_status["readiness"]["sync_tab_enabled"], false);
    assert_eq!(init_status["readiness"]["delete_tab_enabled"], false);

    // 3. Scoped verification: verify ONLY Immich first -> targets_ready=true, tabs still locked without verified source
    let immich_conn_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/connections/test?service=immich")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(immich_conn_resp.status(), StatusCode::OK);
    let immich_conn: Value = serde_json::from_slice(
        &to_bytes(immich_conn_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(immich_conn["results"]["immich"]["ok"], true);
    assert!(immich_conn["results"]["mybox"].is_null());
    assert_eq!(immich_conn["readiness"]["immich_verified"], true);
    assert_eq!(immich_conn["readiness"]["targets_ready"], true);
    assert_eq!(immich_conn["readiness"]["sync_tab_enabled"], false);

    // 4. Scoped verification: verify MYBOX -> unlocks both Sync and Cleanup tabs
    let mybox_conn_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/connections/test?service=mybox")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mybox_conn_resp.status(), StatusCode::OK);
    let mybox_conn: Value = serde_json::from_slice(
        &to_bytes(mybox_conn_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(mybox_conn["results"]["mybox"]["ok"], true);
    assert_eq!(mybox_conn["readiness"]["sync_tab_enabled"], true);
    assert_eq!(mybox_conn["readiness"]["delete_tab_enabled"], true);
    assert_eq!(
        mybox_conn["readiness"]["verified_sources"],
        json!(["mybox"])
    );
    assert_eq!(
        mybox_conn["readiness"]["verified_cloud_sources"],
        json!(["mybox"])
    );

    // 5. Set Takeout directory (initially empty -> not verified) then upload a valid .zip -> auto-verified!
    let custom_takeout_dir = temp_dir.path().join("custom_takeout");
    let custom_takeout_str = custom_takeout_dir.to_str().unwrap().to_string();

    let path_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/path")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "takeout_dir": custom_takeout_str }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(path_resp.status(), StatusCode::OK);
    let path_json: Value =
        serde_json::from_slice(&to_bytes(path_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(path_json["verification"]["ok"], false);

    let zip_bytes = build_sample_takeout_zip_bytes();

    // 5a-0. Direct browser ZIP upload via POST /api/takeout/upload writes atomically (.part -> .zip)
    let upload_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/upload?filename=takeout-2026-001.zip")
                .body(Body::from(zip_bytes.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(upload_resp.status(), StatusCode::OK);
    assert!(custom_takeout_dir.join("takeout-2026-001.zip").exists());
    assert!(!custom_takeout_dir
        .join("takeout-2026-001.zip.part")
        .exists());

    // 5a. Reject HTML login page URLs (when user pastes webpage link instead of direct stream URL)
    Mock::given(method("GET"))
        .and(path("/takeout/login-page"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string("<!DOCTYPE html><html>Sign in</html>"),
        )
        .mount(&mock_server)
        .await;

    let bad_url_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/fetch-url")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "url": format!("{}/takeout/login-page", mock_server.uri()) })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_url_resp.status(), StatusCode::BAD_REQUEST);

    // 5b. Download Takeout .zip directly into NAS directory via signed stream URL
    Mock::given(method("GET"))
        .and(path("/download/takeout-2026-001.zip"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_bytes))
        .mount(&mock_server)
        .await;

    let fetch_url_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/fetch-url")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "url": format!("{}/download/takeout-2026-001.zip?qk=signed_token", mock_server.uri()),
                        "takeout_dir": custom_takeout_dir.to_str().unwrap()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fetch_url_resp.status(), StatusCode::ACCEPTED);

    for _ in 0..50 {
        if *state.job_state.read().await == JobState::Idle {
            let r = state.readiness_summary().await;
            if r.verified_sources.contains(&"takeout".to_string()) {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let r_after_url = state.readiness_summary().await;
    assert_eq!(r_after_url.verified_sources, vec!["mybox", "takeout"]);
    // Local Takeout archives must NEVER appear in remote cloud cleanup targets
    assert_eq!(r_after_url.verified_cloud_sources, vec!["mybox"]);

    // 6. Conflict check: if job_state is not Idle, POST /api/jobs/start returns 409 Conflict
    *state.job_state.write().await = JobState::Scanning;
    let conflict_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/start")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"source": "mybox", "mode": "scan", "dry_run": false}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);
    *state.job_state.write().await = JobState::Idle;

    // 7. Sequential multi-source batch job with limit=1 across ["mybox", "takeout"]
    let start_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/start")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "sources": ["mybox", "takeout"],
                        "mode": "scan",
                        "dry_run": false,
                        "limit": 1
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(start_resp.status(), StatusCode::ACCEPTED);

    // Wait briefly for sequential scan across both sources to complete
    for _ in 0..50 {
        if *state.job_state.read().await == JobState::Idle {
            let mybox_st = state.db.get_stats("mybox").await.unwrap();
            let takeout_st = state.db.get_stats("takeout").await.unwrap();
            if mybox_st.pending_files == 1 && takeout_st.pending_files == 1 {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/status?source=mybox")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value =
        serde_json::from_slice(&to_bytes(status_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(status_json["all_stats"]["mybox"]["pending_files"], 1);
    assert_eq!(status_json["all_stats"]["takeout"]["pending_files"], 1);
    assert_eq!(status_json["config_summary"]["mybox_configured"], true);
    assert_eq!(status_json["config_summary"]["immich_configured"], true);
    assert_eq!(status_json["config_summary"]["concurrency"], 4);

    // 8. Save runtime settings via POST /api/settings and verify persistence + selective cache preservation
    let settings_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/settings")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "gdrive_access_token": "new_gdrive_oauth_token",
                        "concurrency": 6,
                        "rate_limit_rps": 12.5,
                        "sync_interval_minutes": 30
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(settings_resp.status(), StatusCode::OK);
    let settings_json: Value = serde_json::from_slice(
        &to_bytes(settings_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(settings_json["saved"], true);
    assert_eq!(settings_json["config_summary"]["gdrive_configured"], true);
    assert_eq!(settings_json["config_summary"]["mybox_configured"], true); // Blank secret preserves existing MYBOX token
    assert_eq!(settings_json["config_summary"]["concurrency"], 6);
    assert_eq!(settings_json["config_summary"]["sync_interval_minutes"], 30);
    // Unmodified MYBOX and Takeout verifications remain intact
    assert_eq!(
        settings_json["readiness"]["verified_sources"],
        json!(["mybox", "takeout"])
    );
    assert!(temp_dir.path().join("settings.json").exists());

    // 9. Verify POST /api/jobs/start accepts include_target_deleted flag for delete dry-run
    let del_start_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/start")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "source": "mybox",
                        "mode": "delete",
                        "dry_run": true,
                        "include_target_deleted": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_start_resp.status(), StatusCode::ACCEPTED);
    let del_start_json: Value = serde_json::from_slice(
        &to_bytes(del_start_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(del_start_json["include_target_deleted"], true);

    for _ in 0..50 {
        if *state.job_state.read().await == JobState::Idle {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn test_takeout_upload_integrity_conflict_warnings_and_manual_zip_cleanup() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("takeout_api.db");
    let takeout_dir = temp_dir.path().join("takeout_zips");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    assert!(
        !cfg.takeout_auto_delete_zips,
        "default auto-delete must be false"
    );

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    // 1. Corrupt/truncated ZIP upload must be rejected with 400 Bad Request and leave no file behind
    let bad_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/upload?filename=takeout-2026-001.zip")
                .body(Body::from(b"PK\x03\x04corrupt_half_uploaded".as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    assert!(!takeout_dir.join("takeout-2026-001.zip").exists());
    assert!(!takeout_dir.join("takeout-2026-001.zip.part").exists());

    // 2. Upload while job is running must be rejected with 409 Conflict
    *state.job_state.write().await = JobState::Syncing;
    let busy_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/upload?filename=takeout-2026-001.zip")
                .body(Body::from(build_sample_takeout_zip_bytes()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(busy_resp.status(), StatusCode::CONFLICT);
    *state.job_state.write().await = JobState::Idle;

    // 3. Upload -001.zip and -003.zip (skipping -002.zip) -> status reports split ZIP gap warning
    for fname in ["takeout-2026-001.zip", "takeout-2026-003.zip"] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/takeout/upload?filename={}", fname))
                    .body(Body::from(build_sample_takeout_zip_bytes()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    let status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status_json: Value =
        serde_json::from_slice(&to_bytes(status_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(status_json["takeout_info"]["auto_delete_zips"], false);
    let warnings = status_json["takeout_info"]["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].as_str().unwrap().contains("002"));

    // 4. Delete single archive via DELETE /api/takeout/archives/:filename (and reject path traversal)
    let bad_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/takeout/archives/..secret.zip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_del.status(), StatusCode::BAD_REQUEST);

    let del_one = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/takeout/archives/takeout-2026-003.zip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_one.status(), StatusCode::OK);
    assert!(!takeout_dir.join("takeout-2026-003.zip").exists());
    assert!(takeout_dir.join("takeout-2026-001.zip").exists());

    // 5. Manual cleanup via POST /api/takeout/cleanup removes all remaining ZIPs
    let cleanup_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/cleanup")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cleanup_resp.status(), StatusCode::OK);
    let cleanup_json: Value = serde_json::from_slice(
        &to_bytes(cleanup_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cleanup_json["deleted_count"], 1);
    assert!(!takeout_dir.join("takeout-2026-001.zip").exists());

    // 6. Filename with apostrophe (`Mom's Photos.zip`) uploads and deletes cleanly
    let apo_upload = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/upload?filename=Mom%27s%20Photos.zip")
                .body(Body::from(build_sample_takeout_zip_bytes()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apo_upload.status(), StatusCode::OK);
    assert!(takeout_dir.join("Mom's Photos.zip").exists());

    // 7. Active Takeout upload guard blocks concurrent jobs & archive deletions with 409 Conflict
    state
        .active_takeout_uploads
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let del_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/takeout/archives/Mom%27s%20Photos.zip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_blocked.status(), StatusCode::CONFLICT);
    let job_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/start")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "source": "takeout", "mode": "scan" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(job_blocked.status(), StatusCode::CONFLICT);
    state
        .active_takeout_uploads
        .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);

    let apo_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/takeout/archives/Mom%27s%20Photos.zip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apo_del.status(), StatusCode::OK);
    assert!(!takeout_dir.join("Mom's Photos.zip").exists());
}

#[tokio::test]
async fn test_logs_and_job_runs_api_endpoints() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("logs_api_test.db");

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    // 1. Seed an older completed run
    let older_guard = state
        .start_job_run("scheduler", "auto", "mybox", false)
        .await;
    state
        .emit_event("mybox", JobState::Syncing, None, "older info log")
        .await;
    older_guard
        .finish(true, Some(3), Some("older run done".to_string()))
        .await;

    // 2. Seed a newer run with info, warn, error, and a detached system log emitted mid-run
    let newer_guard = state.start_job_run("web", "sync", "takeout", true).await;
    let newer_run_id = newer_guard.run_id().expect("run_id must be created");

    state
        .emit_event(
            "takeout",
            JobState::Syncing,
            Some("a.jpg".to_string()),
            "newer info log",
        )
        .await;
    state
        .emit_warn(
            "takeout",
            JobState::Syncing,
            Some("b.jpg".to_string()),
            "newer warn log",
        )
        .await;
    state
        .emit_detached_log(
            LogLevel::Info,
            "system",
            JobState::Idle,
            None,
            "detached system setting saved",
        )
        .await;
    state
        .emit_error(
            "takeout",
            JobState::Syncing,
            Some("c.jpg".to_string()),
            "newer error log",
        )
        .await;
    newer_guard
        .finish(true, Some(7), Some("newer run summary".to_string()))
        .await;

    // 3. GET /api/job-runs?limit=10 returns newest run first with expected fields
    let runs_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/job-runs?limit=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(runs_resp.status(), StatusCode::OK);
    let runs_json: Value =
        serde_json::from_slice(&to_bytes(runs_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let runs = runs_json["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["id"], newer_run_id);
    assert_eq!(runs[0]["trigger"], "web");
    assert_eq!(runs[0]["status"], "completed");
    assert_eq!(runs[0]["processed_count"], 7);
    assert_eq!(runs[0]["error_count"], 1);
    assert_eq!(runs[0]["summary"], "newer run summary");

    // 4. GET /api/logs?level=warn&run_id=<id> returns warn + error only in ascending order
    let warn_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/logs?level=warn&run_id={}", newer_run_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(warn_resp.status(), StatusCode::OK);
    let warn_json: Value =
        serde_json::from_slice(&to_bytes(warn_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let warn_logs = warn_json["logs"].as_array().unwrap();
    assert_eq!(warn_logs.len(), 2);
    assert_eq!(warn_logs[0]["level"], "warn");
    assert_eq!(warn_logs[0]["message"], "newer warn log");
    assert_eq!(warn_logs[0]["run_id"], newer_run_id);
    assert_eq!(warn_logs[1]["level"], "error");
    assert_eq!(warn_logs[1]["message"], "newer error log");
    assert_eq!(warn_logs[1]["run_id"], newer_run_id);
    let warn_id = warn_logs[0]["id"].as_i64().unwrap();
    let error_id = warn_logs[1]["id"].as_i64().unwrap();
    assert!(warn_id < error_id);

    // 4b. Case-insensitive level query parameter (?level=WARN) returns the same warn + error rows
    let upper_warn_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/logs?level=WARN&run_id={}", newer_run_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(upper_warn_resp.status(), StatusCode::OK);
    let upper_warn_json: Value = serde_json::from_slice(
        &to_bytes(upper_warn_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let upper_warn_logs = upper_warn_json["logs"].as_array().unwrap();
    assert_eq!(upper_warn_logs.len(), 2);
    assert_eq!(upper_warn_logs[0]["level"], "warn");
    assert_eq!(upper_warn_logs[0]["message"], "newer warn log");
    assert_eq!(upper_warn_logs[1]["level"], "error");
    assert_eq!(upper_warn_logs[1]["message"], "newer error log");

    // 5. GET /api/logs?level=error returns error only
    let err_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/logs?level=error")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_resp.status(), StatusCode::OK);
    let err_json: Value =
        serde_json::from_slice(&to_bytes(err_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
    let err_logs = err_json["logs"].as_array().unwrap();
    assert_eq!(err_logs.len(), 1);
    assert_eq!(err_logs[0]["level"], "error");
    assert_eq!(err_logs[0]["message"], "newer error log");

    // 6. GET /api/logs?after_id=<warn_id> returns strictly newer logs only (detached + error)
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
    let after_json: Value =
        serde_json::from_slice(&to_bytes(after_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let after_logs = after_json["logs"].as_array().unwrap();
    assert_eq!(after_logs.len(), 2);
    assert!(after_logs[0]["id"].as_i64().unwrap() > warn_id);
    assert!(after_logs[1]["id"].as_i64().unwrap() > after_logs[0]["id"].as_i64().unwrap());
    assert_eq!(after_logs[0]["message"], "detached system setting saved");
    assert!(after_logs[0]["run_id"].is_null());
    assert_eq!(after_logs[1]["message"], "newer error log");

    // 7. GET /api/status recent_logs includes id, kind = "log", level, and run_id = null for detached system logs
    let status_resp = app
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value =
        serde_json::from_slice(&to_bytes(status_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let recent_logs = status_json["recent_logs"].as_array().unwrap();
    let sys_log = recent_logs
        .iter()
        .find(|l| l["message"] == "detached system setting saved")
        .expect("detached system log must appear in recent_logs");
    assert!(sys_log["id"].as_i64().is_some());
    assert_eq!(sys_log["kind"], "log");
    assert_eq!(sys_log["level"], "info");
    assert!(sys_log["run_id"].is_null());
}

fn assert_ui_3_tab_console_and_constraints(html: &str) {
    assert!(html.contains("id=\"tabLogsBtn\""));
    assert!(html.contains("id=\"tabRunsBtn\""));
    assert!(html.contains("id=\"tabFailuresBtn\""));
    assert!(html.contains("id=\"jobRunsView\""));
    assert!(html.contains("id=\"jobRunsList\""));
    assert!(html.contains("id=\"logToolbar\""));
    assert!(html.contains("id=\"logFilterAllBtn\""));
    assert!(html.contains("id=\"logFilterWarnBtn\""));
    assert!(html.contains("화면 지우기"));
    assert!(html.contains("/api/job-runs"));
    assert!(html.contains("/api/logs"));
    assert!(html.contains("formatLogTime"));
    assert!(html.contains("after_id="));
    assert!(html.contains("ev.kind !== 'progress'"));
    assert!(html.contains("data-run-id="));
    assert!(html.contains("id=\"cfgEnableImmichDbRename\""));
    assert!(html.contains("id=\"badgeImmichDb\""));
    assert!(html.contains("id=\"immichDbFieldsBody\""));
    assert!(html.contains("id=\"cfgImmichDbUrl\""));
    assert!(html.contains("id=\"btnClearImmichDbUrl\""));
    assert!(html.contains("id=\"immichDbDisabledNote\""));
    assert!(html.contains("id=\"connMsgImmichDb\""));
    assert!(html.contains("id=\"saveImmichDbBtn\""));
    assert!(html.contains("id=\"dupMergeDbIndicator\""));
    assert!(html.contains("id=\"dupMergeModalDbBanner\""));
    assert!(html.contains("비공식"));
    assert!(html.contains("clearImmichDbUrl"));
    assert!(html.contains("saveAndVerifyCard('immich_db')"));
    assert!(html.contains("dbRenameBlocked"));
    assert!(!html.contains("linear-gradient("));
    assert!(!html.contains("📦"));
    assert!(!html.contains("🚀"));
    assert!(!html.contains("✅"));
    assert!(!html.contains("⚠"));
}

#[tokio::test]
async fn test_ui_html_contains_3_tab_log_console_and_no_forbidden_tokens() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("ui_html_test.db");

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state);

    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let html = String::from_utf8_lossy(&html_bytes);
    assert_ui_3_tab_console_and_constraints(&html);
}

#[tokio::test]
async fn test_immich_db_connection_verify_disabled_and_repair_sync_preflight() {
    let mock_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/server/ping"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "res": "pong" })))
        .mount(&mock_server)
        .await;

    // Immediate-close local TCP listener to deterministically trigger a fast Postgres handshake failure.
    let dead_pg_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_pg_port = dead_pg_listener.local_addr().unwrap().port();
    let listener_task = tokio::spawn(async move {
        while let Ok((stream, _)) = dead_pg_listener.accept().await {
            drop(stream);
        }
    });

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("immich_db_preflight.db");
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "immich-secret-key".to_string(),
        enable_immich_db_rename: false,
        immich_db_url: String::new(),
        enable_nextcloud: false,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    // 0. Verify Immich HTTP API first so targets_ready becomes true
    let immich_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/connections/test?service=immich")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(immich_resp.status(), StatusCode::OK);

    // 1. Disabled immich_db: POST /api/connections/test?service=immich_db returns 200 OK,
    //    verified=false, ok=false, and does NOT pollute connections map.
    let disabled_test_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/connections/test?service=immich_db")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disabled_test_resp.status(), StatusCode::OK);
    let disabled_test_json: Value = serde_json::from_slice(
        &to_bytes(disabled_test_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        disabled_test_json["results"]["immich_db"]["verified"],
        false
    );
    assert_eq!(disabled_test_json["results"]["immich_db"]["ok"], false);
    assert!(disabled_test_json["results"]["immich_db"]["checked_at"].is_null());
    assert!(disabled_test_json["connections"].get("immich_db").is_none());

    // 2. Enable immich_db without URL -> repair immich_duplicates fails synchronously with 400 Bad Request,
    //    job_state remains Idle, and readiness.targets_ready is NOT blocked by immich_db.
    let enable_no_url_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/settings")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "enable_immich_db_rename": true,
                        "immich_url": mock_server.uri(),
                        "immich_api_key": "immich-secret-key"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(enable_no_url_resp.status(), StatusCode::OK);

    let repair_400_resp = app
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
    assert_eq!(repair_400_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(*state.job_state.read().await, JobState::Idle);
    assert!(state.db.get_recent_job_runs(10).await.unwrap().is_empty());

    let status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value =
        serde_json::from_slice(&to_bytes(status_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(
        status_json["config_summary"]["enable_immich_db_rename"],
        true
    );
    assert_eq!(status_json["config_summary"]["immich_db_configured"], false);
    assert_eq!(status_json["readiness"]["targets_ready"], true);

    // 3. verify_all_configured (POST /api/connections/test without service) includes immich_db when enabled
    let verify_all_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/connections/test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(verify_all_resp.status(), StatusCode::OK);
    let verify_all_json: Value = serde_json::from_slice(
        &to_bytes(verify_all_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(verify_all_json["results"]["immich_db"]["verified"], true);
    assert_eq!(verify_all_json["results"]["immich_db"]["ok"], false);
    assert_eq!(verify_all_json["connections"]["immich_db"]["ok"], false);
    assert_eq!(verify_all_json["readiness"]["targets_ready"], true);

    // 4. Configure unreachable immich_db_url -> repair immich_duplicates returns synchronous 502 Bad Gateway,
    //    does NOT start background job, and masks DB credentials everywhere.
    let secret_db_url = format!(
        "postgres://dbadmin:s3cr3tPass@127.0.0.1:{}/immich?sslmode=disable",
        dead_pg_port
    );
    let save_bad_db_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/settings")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "enable_immich_db_rename": true,
                        "immich_db_url": secret_db_url,
                        "verify_service": "immich_db"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(save_bad_db_resp.status(), StatusCode::OK);
    let save_bad_db_json: Value = serde_json::from_slice(
        &to_bytes(save_bad_db_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(save_bad_db_json["verification"]["verified"], true);
    assert_eq!(save_bad_db_json["verification"]["ok"], false);
    assert_eq!(
        save_bad_db_json["config_summary"]["immich_db_configured"],
        true
    );
    assert_eq!(
        save_bad_db_json["config_summary"]["immich_db_target_hint"],
        format!("127.0.0.1:{}/immich", dead_pg_port)
    );

    let repair_502_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/repair")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "mode": "immich_duplicates",
                        "dry_run": false
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(repair_502_resp.status(), StatusCode::BAD_GATEWAY);
    let repair_502_body = String::from_utf8_lossy(
        &to_bytes(repair_502_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .to_string();
    assert!(!repair_502_body.contains("s3cr3tPass"));
    assert!(!repair_502_body.contains("dbadmin"));
    assert_eq!(*state.job_state.read().await, JobState::Idle);
    assert!(state.db.get_recent_job_runs(10).await.unwrap().is_empty());

    // 5. Turning OFF enable_immich_db_rename with verify_service=immich_db clears cached map entry
    //    and emits a clean Info log (NOT Warn / "실패").
    let disable_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/settings")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "enable_immich_db_rename": false,
                        "verify_service": "immich_db"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disable_resp.status(), StatusCode::OK);
    let disable_json: Value = serde_json::from_slice(
        &to_bytes(disable_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(disable_json["verification"]["verified"], false);
    assert_eq!(disable_json["verification"]["ok"], false);
    assert!(disable_json["verification"]["checked_at"].is_null());
    assert!(disable_json["connections"].get("immich_db").is_none());

    let logs_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/logs?limit=20")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logs_resp.status(), StatusCode::OK);
    let logs_json: Value =
        serde_json::from_slice(&to_bytes(logs_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let disable_log = logs_json["logs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["message"]
                .as_str()
                .is_some_and(|m| m.contains("[immich_db]") && m.contains("비활성화"))
        })
        .expect("disable settings save should emit an [immich_db] log mentioning 비활성화");
    assert_eq!(disable_log["level"], "info");
    assert!(
        !disable_log["message"].as_str().unwrap().contains("실패"),
        "disabled log must not say 실패: {}",
        disable_log["message"]
    );

    listener_task.abort();
}

#[tokio::test]
async fn test_takeout_reconcile_api_passes_ignore_merged_winners_and_reports_status() {
    use std::fs::File;
    use std::io::Write;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp = TempDir::new().unwrap();
    let db_path = temp.path().join("web_reconcile_strict.db");
    let takeout_dir = temp.path().join("takeout");
    let tmp_dir = temp.path().join("tmp");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    // Create a minimal Takeout ZIP with 1 photo
    let zip_path = takeout_dir.join("takeout-web-001.zip");
    {
        let f = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(f);
        zip.start_file(
            "Takeout/Google 포토/Photos from 2024/sample.jpg",
            SimpleFileOptions::default(),
        )
        .unwrap();
        zip.write_all(b"web_api_strict_photo_bytes").unwrap();
        zip.finish().unwrap();
    }

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [{
                "id": "Takeout/Google 포토/Photos from 2024/sample.jpg",
                "action": "accept"
            }]
        })))
        .mount(&mock_server)
        .await;

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        enable_nextcloud: false,
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg);
    let app = build_router(state.clone());

    let start_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/repair")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "mode": "takeout_reconcile",
                        "dry_run": true,
                        "ignore_merged_winners": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(start_resp.status(), StatusCode::ACCEPTED);

    // Wait for background repair job to return to Idle
    for _ in 0..100 {
        if *state.job_state.read().await == JobState::Idle {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(*state.job_state.read().await, JobState::Idle);

    // GET /api/status must expose `takeout_info.reconcile_ignore_merged_winners == true`
    let status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Value =
        serde_json::from_slice(&to_bytes(status_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(
        status_json["takeout_info"]["reconcile_ignore_merged_winners"],
        true
    );
    assert_eq!(
        status_json["takeout_info"]["reconcile_summary"]["missing_immich"],
        1
    );

    // GET /api/takeout/reconcile-report must also carry `ignore_merged_winners == true`
    let rep_resp = app
        .oneshot(
            Request::builder()
                .uri("/api/takeout/reconcile-report")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rep_resp.status(), StatusCode::OK);
    let rep_json: Value =
        serde_json::from_slice(&to_bytes(rep_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(rep_json["report"]["ignore_merged_winners"], true);
}

#[tokio::test]
async fn test_ui_html_workspace_reorganization_structure() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("ui_workspace_test.db");

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };
    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg);
    let app = build_router(state);

    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let html = String::from_utf8_lossy(&html_bytes);

    // 1. Existing 3-tab console + forbidden token constraints still hold
    assert_ui_3_tab_console_and_constraints(&html);

    // 2. App shell, 5-menu sidebar, global progress strip, console dock, settings subtabs
    for required_id in [
        "id=\"appShell\"",
        "id=\"sidebarJobControls\"",
        "id=\"sidebarStopBtn\"",
        "id=\"globalProgressStrip\"",
        "id=\"navTabSync\"",
        "id=\"navTabRepair\"",
        "id=\"navTabCleanup\"",
        "id=\"navTabActivity\"",
        "id=\"navTabSettings\"",
        "id=\"syncView\"",
        "id=\"repairView\"",
        "id=\"cleanupView\"",
        "id=\"activityView\"",
        "id=\"settingsView\"",
        "id=\"consoleDock\"",
        "id=\"consoleDrawerBar\"",
        "id=\"consoleDrawerToggleBtn\"",
        "id=\"consoleLatestPreview\"",
        "id=\"settingsSubtabTargets\"",
        "id=\"settingsSubtabSources\"",
        "id=\"settingsSubtabAdvanced\"",
        "id=\"settingsPanelTargets\"",
        "id=\"settingsPanelSources\"",
        "id=\"settingsPanelAdvanced\"",
        "id=\"cleanupTakeoutSummary\"",
    ] {
        assert!(
            html.contains(required_id),
            "expected UI HTML to contain {required_id}"
        );
    }

    // 3. Structural placement checks (section boundaries)
    let sidebar_controls_pos = html.find("id=\"sidebarJobControls\"").unwrap();
    let sample_limit_pos = html.find("id=\"sampleLimitSelect\"").unwrap();
    let sync_view_pos = html.find("id=\"syncView\"").unwrap();
    let repair_view_pos = html.find("id=\"repairView\"").unwrap();
    let dup_merge_pos = html.find("id=\"duplicateMergeCard\"").unwrap();
    let cleanup_view_pos = html.find("id=\"cleanupView\"").unwrap();
    let trash_audit_pos = html.find("id=\"trashAuditCard\"").unwrap();
    let activity_view_pos = html.find("id=\"activityView\"").unwrap();
    let settings_view_pos = html.find("id=\"settingsView\"").unwrap();
    let advanced_panel_pos = html.find("id=\"settingsPanelAdvanced\"").unwrap();
    let db_rename_pos = html.find("id=\"cfgEnableImmichDbRename\"").unwrap();
    let console_dock_pos = html.find("id=\"consoleDock\"").unwrap();

    // Global sampleLimitSelect lives in sidebar before syncView
    assert!(sidebar_controls_pos < sample_limit_pos && sample_limit_pos < sync_view_pos);
    // Duplicate merge lives inside repairView (between repairView and cleanupView)
    assert!(repair_view_pos < dup_merge_pos && dup_merge_pos < cleanup_view_pos);
    // Trash audit permanent delete lives inside cleanupView (between cleanupView and activityView)
    assert!(cleanup_view_pos < trash_audit_pos && trash_audit_pos < activity_view_pos);
    // Unofficial Immich DB rename lives inside settingsPanelAdvanced (after settingsView, before consoleDock)
    assert!(
        settings_view_pos < advanced_panel_pos
            && advanced_panel_pos < db_rename_pos
            && db_rename_pos < console_dock_pos
    );

    // Shared console lives inside consoleDock, single semantic <main> landmark, no removed duplicate progress IDs
    let shared_viewer_pos = html.find("id=\"sharedViewerPanel\"").unwrap();
    assert!(console_dock_pos < shared_viewer_pos);
    assert!(html.contains("<main class=\"workspace-main\">"));
    assert!(!html.contains("id=\"cleanupTaskLabel\""));
    assert!(!html.contains("id=\"cleanupProgressBar\""));
    assert!(!html.contains("id=\"cleanupProgressMeta\""));
    assert!(html.contains("role=\"tabpanel\""));
    assert!(html.contains("aria-controls=\"sharedViewerPanel\""));

    // 4. Key new JS handlers present
    assert!(html.contains("function selectSettingsSubtab("));
    assert!(html.contains("function openSettingsSubtab("));
    assert!(html.contains("function toggleConsoleDrawer("));
    assert!(html.contains("function applyJobStateUi("));
}
