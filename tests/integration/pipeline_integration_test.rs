use mybox_immich_sync::config::AppConfig;
use mybox_immich_sync::db::CheckpointDB;
use mybox_immich_sync::pipeline::SyncPipeline;
use mybox_immich_sync::state::{AppState, JobState};
use serde_json::json;
use tempfile::TempDir;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_full_pipeline_scan_sync_and_verified_delete() {
    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_pipeline.db");
    let tmp_download_dir = temp_dir.path().join("tmp_mybox_sync");

    // 1. Mock MYBOX list_page (root has 1 subfolder, 1 photo, and 1 PDF; subfolder is empty)
    Mock::given(method("GET"))
        .and(path("/v1/drive/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 2,
            "subFolderCount": 1,
            "resources": [
                {
                    "resourceId": "folder_sub_1",
                    "name": "Album2026",
                    "type": "folder",
                    "size": 0,
                    "createdAt": "2026-05-01T10:00:00Z",
                    "modifiedAt": "2026-05-01T10:00:00Z"
                },
                {
                    "resourceId": "photo_1",
                    "name": "vacation.jpg",
                    "type": "file",
                    "size": 14,
                    "createdAt": "2026-05-01T12:00:00Z",
                    "modifiedAt": "2026-05-01T12:00:00Z"
                },
                {
                    "resourceId": "doc_1",
                    "name": "manual.pdf",
                    "type": "file",
                    "size": 11,
                    "createdAt": "2026-05-02T12:00:00Z",
                    "modifiedAt": "2026-05-02T12:00:00Z"
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/drive/folders/folder_sub_1/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 0,
            "subFolderCount": 0,
            "resources": []
        })))
        .mount(&mock_server)
        .await;

    // 2. Mock MYBOX 2-step file downloads (GET /v1/drive/files/{fileId}/download -> downloadUrl -> stream)
    Mock::given(method("GET"))
        .and(path("/v1/drive/files/photo_1/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/photo_1", mock_server.uri()),
            "expiresIn": 600
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/photo_1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"fake_jpg_bytes".as_slice()))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/drive/files/doc_1/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/doc_1", mock_server.uri()),
            "expiresIn": 600
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/doc_1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello_world".as_slice()))
        .mount(&mock_server)
        .await;

    // 3. Mock Immich bulk-upload-check:
    // First call (during sync) returns "accept"; second call (during delete verification) returns "reject" (exists!)
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "photo_1", "action": "accept" }
            ]
        })))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "photo_1", "action": "reject", "assetId": "immich_asset_100" }
            ]
        })))
        .mount(&mock_server)
        .await;

    // 4. Mock Immich multipart upload
    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_asset_100",
            "status": "created"
        })))
        .mount(&mock_server)
        .await;

    // 5. Mock Nextcloud WebDAV MKCOL, PUT, and HEAD verification (with dynamic /MyBox subfolder)
    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/Cloud-Backup"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/Cloud-Backup/MyBox"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/manual.pdf",
        ))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/manual.pdf",
        ))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "11"))
        .mount(&mock_server)
        .await;

    // 6. Mock MYBOX remote trash endpoints (DELETE /v1/drive/resources/{resourceId})
    Mock::given(method("DELETE"))
        .and(path("/v1/drive/resources/photo_1"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/v1/drive/resources/doc_1"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        mybox_pat: "test_pat".to_string(),
        mybox_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/Cloud-Backup".to_string(),
        rate_limit_rps: 100.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let mut rx = state.event_tx.subscribe();

    let pipeline = SyncPipeline::from_config(state.clone(), cfg, "mybox").unwrap();

    // Step A: Scan (root + folder_sub_1 = 2 scanned folders)
    let stats_after_scan = pipeline.run_scan().await.unwrap();
    assert_eq!(stats_after_scan.pending_files, 2);
    assert_eq!(stats_after_scan.scanned_folders, 2);

    // Step B: Sync (must route photo_1 -> Immich and doc_1 -> Nextcloud, never deleting source)
    let stats_after_sync = pipeline.run_sync().await.unwrap();
    assert_eq!(stats_after_sync.uploaded_immich_created, 1);
    assert_eq!(stats_after_sync.uploaded_nextcloud, 1);
    assert_eq!(stats_after_sync.deleted_files, 0);

    // Verify TempFileGuard cleaned up all temporary downloaded files
    if tmp_download_dir.exists() {
        let leftover: Vec<_> = std::fs::read_dir(&tmp_download_dir).unwrap().collect();
        assert!(
            leftover.is_empty(),
            "Temp directory must be empty after sync"
        );
    }

    // Step C: Dry-run delete (verifies targets exist, but does NOT delete or mark DELETED)
    let stats_dry_del = pipeline.run_delete(true).await.unwrap();
    assert_eq!(stats_dry_del.deleted_files, 0);

    // Step D: Actual verified delete
    let stats_real_del = pipeline.run_delete(false).await.unwrap();
    assert_eq!(stats_real_del.deleted_files, 2);
    assert_eq!(*state.job_state.read().await, JobState::Idle);

    // Ensure progress events were emitted over the broadcast channel
    let first_event = rx
        .try_recv()
        .expect("should have emitted SSE progress events");
    assert_eq!(first_event.source, "mybox");
}

#[tokio::test]
async fn test_incremental_rescan_and_remote_direct_deletion_excludes_from_sync() {
    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_incremental.db");
    let tmp_download_dir = temp_dir.path().join("tmp_inc_sync");

    // Cycle 1: MYBOX root has photo_1 (will be synced) and doc_1 (user will delete on MYBOX after sync)
    Mock::given(method("GET"))
        .and(path("/v1/drive/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 2,
            "subFolderCount": 0,
            "resources": [
                {
                    "resourceId": "photo_1",
                    "name": "vacation.jpg",
                    "type": "file",
                    "size": 14,
                    "createdAt": "2026-05-01T12:00:00Z",
                    "modifiedAt": "2026-05-01T12:00:00Z"
                },
                {
                    "resourceId": "doc_1",
                    "name": "manual.pdf",
                    "type": "file",
                    "size": 11,
                    "createdAt": "2026-05-02T12:00:00Z",
                    "modifiedAt": "2026-05-02T12:00:00Z"
                }
            ]
        })))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    // Cycle 2: User deleted doc_1 directly on MYBOX, kept photo_1 unchanged, and added photo_2
    Mock::given(method("GET"))
        .and(path("/v1/drive/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 2,
            "subFolderCount": 0,
            "resources": [
                {
                    "resourceId": "photo_1",
                    "name": "vacation.jpg",
                    "type": "file",
                    "size": 14,
                    "createdAt": "2026-05-01T12:00:00Z",
                    "modifiedAt": "2026-05-01T12:00:00Z"
                },
                {
                    "resourceId": "photo_2",
                    "name": "newly_added.jpg",
                    "type": "file",
                    "size": 14,
                    "createdAt": "2026-05-03T12:00:00Z",
                    "modifiedAt": "2026-05-03T12:00:00Z"
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    // Downloads: photo_1 must only be downloaded ONCE (in Cycle 1), NOT re-downloaded in Cycle 2!
    Mock::given(method("GET"))
        .and(path("/v1/drive/files/photo_1/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/photo_1", mock_server.uri()),
            "expiresIn": 600
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/photo_1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"fake_jpg_bytes".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/drive/files/doc_1/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/doc_1", mock_server.uri()),
            "expiresIn": 600
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/doc_1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello_world".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/drive/files/photo_2/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/photo_2", mock_server.uri()),
            "expiresIn": 600
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/photo_2"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"new_jpg_bytes!".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "photo_1", "action": "accept" },
                { "id": "photo_2", "action": "accept" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_asset_new",
            "status": "created"
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/Cloud-Backup"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/Cloud-Backup/MyBox"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/manual.pdf",
        ))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        mybox_pat: "test_pat".to_string(),
        mybox_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/Cloud-Backup".to_string(),
        rate_limit_rps: 100.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state.clone(), cfg, "mybox").unwrap();

    // Cycle 1: Auto (Scan + Sync)
    let stats_cycle1 = pipeline.run_auto().await.unwrap();
    assert_eq!(stats_cycle1.uploaded_immich_created, 1);
    assert_eq!(stats_cycle1.uploaded_nextcloud, 1);
    assert_eq!(stats_cycle1.pending_files, 0);

    tokio::time::sleep(std::time::Duration::from_millis(15)).await;

    // Cycle 2: Incremental Scan (discovers photo_2, skips photo_1, excludes remotely-deleted doc_1)
    let stats_scan2 = pipeline.run_scan().await.unwrap();
    assert_eq!(stats_scan2.pending_files, 1); // Only photo_2!
    assert_eq!(stats_scan2.deleted_files, 1); // doc_1 marked DELETED (excluded from sync/delete queues)
    assert_eq!(stats_scan2.uploaded_nextcloud, 1); // Nextcloud backup stat preserved!

    let stats_sync2 = pipeline.run_sync().await.unwrap();
    assert_eq!(stats_sync2.uploaded_immich_created, 2); // photo_1 + photo_2
    assert_eq!(stats_sync2.uploaded_nextcloud, 1);
    assert_eq!(stats_sync2.pending_files, 0);
}

#[tokio::test]
async fn test_takeout_sync_preserves_zip_on_sample_limit_and_auto_deletes_after_full_verified_sync()
{
    use std::fs::File;
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_takeout_cleanup.db");
    let tmp_download_dir = temp_dir.path().join("tmp_takeout_sync");
    let takeout_dir = temp_dir.path().join("takeout_staging");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let fixed_dt = zip::DateTime::from_date_and_time(2026, 5, 1, 12, 0, 0).unwrap();
    let zip_path = takeout_dir.join("takeout-2026-001.zip");
    {
        let file = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let opts = SimpleFileOptions::default().last_modified_time(fixed_dt);
        zip.start_file("Takeout/Photos/a.jpg", opts).unwrap();
        zip.write_all(b"jpeg_content_alpha").unwrap();
        zip.start_file("Takeout/Photos/b.jpg", opts).unwrap();
        zip.write_all(b"jpeg_content_bravo").unwrap();
        zip.finish().unwrap();
    }

    // First 2 bulk-upload-check calls happen during upload of a.jpg and b.jpg -> "accept"
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Photos/a.jpg", "action": "accept" },
                { "id": "Takeout/Photos/b.jpg", "action": "accept" }
            ]
        })))
        .up_to_n_times(2)
        .mount(&mock_server)
        .await;

    // Subsequent bulk-upload-check calls happen during post-sync target verification -> "reject" (exists!)
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Photos/a.jpg", "action": "reject", "assetId": "immich_a" },
                { "id": "Takeout/Photos/b.jpg", "action": "reject", "assetId": "immich_b" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_takeout_asset",
            "status": "created"
        })))
        .expect(2)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: false,
        rate_limit_rps: 100.0,
        concurrency: 1,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());

    // 1. Sample-limited test run (limit = 1): syncs 1 photo and MUST preserve takeout-2026-001.zip
    let limited_pipeline = SyncPipeline::from_config(state.clone(), cfg.clone(), "takeout")
        .unwrap()
        .with_limit(Some(1));
    let stats_limited = limited_pipeline.run_auto().await.unwrap();
    assert_eq!(stats_limited.uploaded_immich_created, 1);
    assert!(
        zip_path.exists(),
        "Sample-limited test run must NOT delete local Takeout ZIP"
    );

    // 2. Running sync-only while scan was incomplete (pending_folders > 0) MUST also preserve ZIP
    let full_pipeline = SyncPipeline::from_config(state.clone(), cfg, "takeout").unwrap();
    let _ = full_pipeline.run_sync().await.unwrap();
    assert!(
        zip_path.exists(),
        "Sync before full archive scan completes must NOT delete local Takeout ZIP"
    );

    // 3. Full auto run with default `takeout_auto_delete_zips = false` MUST preserve local ZIP
    let stats_default = full_pipeline.run_auto().await.unwrap();
    assert_eq!(stats_default.uploaded_immich_created, 2);
    assert_eq!(stats_default.pending_files, 0);
    assert_eq!(stats_default.failed_files, 0);
    assert!(
        zip_path.exists(),
        "Default takeout_auto_delete_zips=false must preserve local Takeout ZIP"
    );

    // 4. Full auto run with opt-in `takeout_auto_delete_zips = true` verifies BOTH on Immich and deletes ZIP
    let mut cfg_auto_del = state.effective_config().await;
    cfg_auto_del.takeout_auto_delete_zips = true;
    let auto_del_pipeline =
        SyncPipeline::from_config(state.clone(), cfg_auto_del.clone(), "takeout").unwrap();
    let stats_full = auto_del_pipeline.run_auto().await.unwrap();
    assert_eq!(stats_full.uploaded_immich_created, 2);
    assert_eq!(stats_full.pending_files, 0);
    assert_eq!(stats_full.failed_files, 0);
    assert_eq!(stats_full.deleted_files, 2);
    assert!(
        !zip_path.exists(),
        "Local Takeout ZIP must be automatically deleted when takeout_auto_delete_zips=true after full verified sync"
    );
    assert!(!state.readiness_summary().await.sync_tab_enabled);

    // 5. Re-uploading the exact same ZIP after all rows are DELETED must NOT delete the ZIP with 0 verified items!
    {
        let file = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let opts = SimpleFileOptions::default().last_modified_time(fixed_dt);
        zip.start_file("Takeout/Photos/a.jpg", opts).unwrap();
        zip.write_all(b"jpeg_content_alpha").unwrap();
        zip.start_file("Takeout/Photos/b.jpg", opts).unwrap();
        zip.write_all(b"jpeg_content_bravo").unwrap();
        zip.finish().unwrap();
    }
    let _ = auto_del_pipeline.run_auto().await.unwrap();
    assert!(
        zip_path.exists(),
        "Re-uploading ZIP when 0 UPLOADED items exist to verify must NOT auto-delete the ZIP"
    );
}

#[tokio::test]
async fn test_gdrive_owned_quota_filtering_workspace_export_and_concurrent_nextcloud_sync() {
    use wiremock::matchers::body_string_contains;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_gdrive_pipeline.db");
    let tmp_download_dir = temp_dir.path().join("tmp_gdrive_sync");

    let expected_root_q = "'root' in parents and 'me' in owners and trashed = false and mimeType != 'application/vnd.google-apps.shortcut'";
    let expected_sub_q = "'folder_sub_1' in parents and 'me' in owners and trashed = false and mimeType != 'application/vnd.google-apps.shortcut'";

    // 1. Root folder list_page: mixes owned photo, shared file, zero-quota file, Google Form,
    //    two identically-named Google Docs, and a subfolder containing `/` in its Drive title.
    Mock::given(method("GET"))
        .and(path("/files"))
        .and(query_param("q", expected_root_q))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "files": [
                {
                    "id": "photo_owned_1",
                    "name": "family_trip.jpg",
                    "mimeType": "image/jpeg",
                    "size": "18",
                    "quotaBytesUsed": "18",
                    "ownedByMe": true,
                    "createdTime": "2025-06-15T09:30:00Z",
                    "modifiedTime": "2025-06-15T09:30:00Z"
                },
                {
                    "id": "shared_pdf_ignore",
                    "name": "shared_lecture.pdf",
                    "mimeType": "application/pdf",
                    "size": "99999",
                    "quotaBytesUsed": "0",
                    "ownedByMe": false,
                    "createdTime": "2025-06-10T00:00:00Z",
                    "modifiedTime": "2025-06-10T00:00:00Z"
                },
                {
                    "id": "zero_quota_bin_ignore",
                    "name": "free_legacy.jpg",
                    "mimeType": "image/jpeg",
                    "size": "5000",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true,
                    "createdTime": "2019-01-01T00:00:00Z",
                    "modifiedTime": "2019-01-01T00:00:00Z"
                },
                {
                    "id": "gform_ignore",
                    "name": "설문조사",
                    "mimeType": "application/vnd.google-apps.form",
                    "size": "0",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true,
                    "createdTime": "2025-07-01T00:00:00Z",
                    "modifiedTime": "2025-07-01T00:00:00Z"
                },
                {
                    "id": "gdoc_1",
                    "name": "제목 없는 문서",
                    "mimeType": "application/vnd.google-apps.document",
                    "size": "0",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true,
                    "createdTime": "2025-08-01T12:00:00Z",
                    "modifiedTime": "2025-08-01T12:00:00Z"
                },
                {
                    "id": "gdoc_2",
                    "name": "제목 없는 문서",
                    "mimeType": "application/vnd.google-apps.document",
                    "size": "0",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true,
                    "createdTime": "2025-08-02T12:00:00Z",
                    "modifiedTime": "2025-08-02T12:00:00Z"
                },
                {
                    "id": "folder_sub_1",
                    "name": "2025/09 정산",
                    "mimeType": "application/vnd.google-apps.folder",
                    "size": "0",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    // 2. Subfolder list_page: contains 1 Google Sheet with `/` in filename
    Mock::given(method("GET"))
        .and(path("/files"))
        .and(query_param("q", expected_sub_q))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "files": [
                {
                    "id": "gsheet_1",
                    "name": "Q3/Q4 가계부",
                    "mimeType": "application/vnd.google-apps.spreadsheet",
                    "size": "0",
                    "quotaBytesUsed": "0",
                    "ownedByMe": true,
                    "createdTime": "2025-09-10T08:00:00Z",
                    "modifiedTime": "2025-09-10T08:00:00Z"
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    // 3. Binary photo download (?alt=media)
    Mock::given(method("GET"))
        .and(path("/files/photo_owned_1"))
        .and(query_param("alt", "media"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"owned_jpeg_payload".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 4. Google Workspace exports (/files/{id}/export?mimeType=...)
    Mock::given(method("GET"))
        .and(path("/files/gdoc_1/export"))
        .and(query_param(
            "mimeType",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"docx_bytes_alpha_19".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/files/gdoc_2/export"))
        .and(query_param(
            "mimeType",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"docx_bytes_bravo_19".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/files/gsheet_1/export"))
        .and(query_param(
            "mimeType",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"xlsx_bytes_13".as_slice()))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 5. Immich check & upload: MUST receive real createdTime ("2025-06-15T09:30:00Z"), NOT 1970!
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "photo_owned_1", "action": "accept" }
            ]
        })))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "photo_owned_1", "action": "reject", "assetId": "immich_gdrive_1" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .and(body_string_contains("2025-06-15T09:30:00Z"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_gdrive_1",
            "status": "created"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 6. Nextcloud MKCOL: even with concurrency = 4, /GoogleDrive MUST only be MKCOL'd ONCE!
    let enc_sub_dir =
        percent_encoding::utf8_percent_encode("2025_09 정산", percent_encoding::NON_ALPHANUMERIC);
    // Match exact WebDAV percent-encoding used on HTTP wire (spaces & UTF-8 bytes encoded)
    let dav_encode_seg = |s: &str| -> String {
        use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
        const SET: &AsciiSet = &CONTROLS
            .add(b' ')
            .add(b'"')
            .add(b'#')
            .add(b'%')
            .add(b'?')
            .add(b'<')
            .add(b'>')
            .add(b'`')
            .add(b'{')
            .add(b'}');
        utf8_percent_encode(s, SET).to_string()
    };
    let _ = enc_sub_dir;

    let sub_folder_wire = format!(
        "/remote.php/dav/files/ncuser/GoogleDrive/{}",
        dav_encode_seg("2025_09 정산")
    );
    let doc1_wire = format!(
        "/remote.php/dav/files/ncuser/GoogleDrive/{}",
        dav_encode_seg("제목 없는 문서.docx")
    );
    let doc2_wire = format!(
        "/remote.php/dav/files/ncuser/GoogleDrive/{}",
        dav_encode_seg("제목 없는 문서 (gdoc_2).docx")
    );
    let sheet_wire = format!(
        "{}/{}",
        sub_folder_wire,
        dav_encode_seg("Q3_Q4 가계부.xlsx")
    );

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/GoogleDrive"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path(sub_folder_wire.as_str()))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Nextcloud PUTs: two identically-named docs must NOT collide on the same path!
    Mock::given(method("PUT"))
        .and(path(doc1_wire.as_str()))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(doc2_wire.as_str()))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(sheet_wire.as_str()))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Nextcloud HEAD verification with actual exported sizes (19 bytes for docx, 13 bytes for xlsx)
    Mock::given(method("HEAD"))
        .and(path(doc1_wire.as_str()))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "19"))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(doc2_wire.as_str()))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "19"))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(sheet_wire.as_str()))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "13"))
        .mount(&mock_server)
        .await;

    // 7. Google Drive Trash PATCH for the 4 synced owned items
    for id in ["photo_owned_1", "gdoc_1", "gdoc_2", "gsheet_1"] {
        Mock::given(method("PATCH"))
            .and(path(format!("/files/{}", id)))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"id": id, "trashed": true})),
            )
            .expect(1)
            .mount(&mock_server)
            .await;
    }

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        gdrive_access_token: "test_gdrive_oauth_token".to_string(),
        gdrive_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/".to_string(),
        rate_limit_rps: 200.0,
        concurrency: 4,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state, cfg, "gdrive").unwrap();

    // Scan + Sync
    let sync_stats = pipeline.run_auto().await.unwrap();
    assert_eq!(sync_stats.scanned_folders, 2); // root + folder_sub_1
    assert_eq!(sync_stats.total_files, 4); // photo_owned_1 + gdoc_1 + gdoc_2 + gsheet_1 (shared, 0-quota, form excluded!)
    assert_eq!(sync_stats.uploaded_immich_created, 1);
    assert_eq!(sync_stats.uploaded_nextcloud, 3);
    assert_eq!(sync_stats.failed_files, 0);

    // Verified remote delete (confirms exported sizes match Nextcloud HEAD Content-Length)
    let del_stats = pipeline.run_delete(false).await.unwrap();
    assert_eq!(del_stats.deleted_files, 4);
}

#[tokio::test]
async fn test_takeout_combined_photos_and_drive_routes_photos_to_immich_and_docs_to_nextcloud_google_drive(
) {
    use std::fs::File;
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_takeout_combined.db");
    let tmp_download_dir = temp_dir.path().join("tmp_takeout_combined");
    let takeout_dir = temp_dir.path().join("takeout_combined_staging");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let zip_path = takeout_dir.join("takeout-combined-001.zip");
    {
        let file = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let dt = zip::DateTime::from_date_and_time(2025, 10, 20, 11, 0, 0).unwrap();
        let opts = SimpleFileOptions::default().last_modified_time(dt);

        // 0. Takeout index HTML -> must be skipped
        zip.start_file("Takeout/archive_browser.html", opts)
            .unwrap();
        zip.write_all(b"<html>Takeout</html>").unwrap();

        // 1. Google Photos image + JSON sidecar -> Immich
        zip.start_file("Takeout/Google 포토/Photos from 2025/family.jpg", opts)
            .unwrap();
        zip.write_all(b"family_photo_bytes").unwrap();
        zip.start_file("Takeout/Google 포토/Photos from 2025/family.jpg.json", opts)
            .unwrap();
        zip.write_all(br#"{"photoTakenTime": {"timestamp": "1750000000"}}"#)
            .unwrap();

        // 2. Google Drive image inside folder -> MUST ALSO go to Immich
        zip.start_file("Takeout/드라이브/여행사진/jeju_trip.png", opts)
            .unwrap();
        zip.write_all(b"jeju_png_bytes").unwrap();

        // 3. Google Drive root document -> Nextcloud /GoogleDrive/contract.pdf
        zip.start_file("Takeout/드라이브/contract.pdf", opts)
            .unwrap();
        zip.write_all(b"pdf_bytes_12").unwrap();

        // 4. Google Drive nested folder document -> Nextcloud /GoogleDrive/Work/plan.docx
        zip.start_file("Takeout/드라이브/Work/plan.docx", opts)
            .unwrap();
        zip.write_all(b"docx_bytes_13").unwrap();

        zip.finish().unwrap();
    }

    // Immich bulk-upload-check: first 2 calls during sync -> accept, next 2 calls during post-sync verify -> reject
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Google 포토/Photos from 2025/family.jpg", "action": "accept" },
                { "id": "Takeout/드라이브/여행사진/jeju_trip.png", "action": "accept" }
            ]
        })))
        .up_to_n_times(2)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Google 포토/Photos from 2025/family.jpg", "action": "reject", "assetId": "imm_1" },
                { "id": "Takeout/드라이브/여행사진/jeju_trip.png", "action": "reject", "assetId": "imm_2" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_combined_asset",
            "status": "created"
        })))
        .expect(2)
        .mount(&mock_server)
        .await;

    // Nextcloud WebDAV MKCOL, PUT, and HEAD under /GoogleDrive (with Takeout/드라이브 stripped!)
    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/GoogleDrive"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/GoogleDrive/Work"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/GoogleDrive/contract.pdf",
        ))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/GoogleDrive/Work/plan.docx",
        ))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(
            "/remote.php/dav/files/ncuser/GoogleDrive/contract.pdf",
        ))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "12"))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(
            "/remote.php/dav/files/ncuser/GoogleDrive/Work/plan.docx",
        ))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "13"))
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        takeout_auto_delete_zips: true,
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/".to_string(),
        rate_limit_rps: 200.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state, cfg, "takeout").unwrap();

    let stats = pipeline.run_auto().await.unwrap();
    assert_eq!(stats.total_files, 4); // 2 photos + 2 docs (archive_browser.html & .json skipped)
    assert_eq!(stats.uploaded_immich_created, 2); // Both Photos photo AND Drive photo went to Immich
    assert_eq!(stats.uploaded_nextcloud, 2); // Both Drive docs went to Nextcloud /GoogleDrive/...
    assert_eq!(stats.failed_files, 0);
    assert_eq!(stats.deleted_files, 4);
    assert!(
        !zip_path.exists(),
        "Combined Takeout ZIP must be deleted after both Immich and Nextcloud verify all 4 files"
    );
}

#[tokio::test]
async fn test_takeout_preserves_zip_when_nextcloud_disabled_and_archive_contains_documents() {
    use std::fs::File;
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_takeout_guard.db");
    let tmp_download_dir = temp_dir.path().join("tmp_guard_sync");
    let takeout_dir = temp_dir.path().join("takeout_guard_staging");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let zip_path = takeout_dir.join("takeout-mixed-001.zip");
    {
        let file = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let opts = SimpleFileOptions::default();
        zip.start_file("Takeout/Google 포토/2026/photo.jpg", opts)
            .unwrap();
        zip.write_all(b"photo_bytes_123").unwrap();
        zip.start_file("Takeout/드라이브/중요문서.pdf", opts)
            .unwrap();
        zip.write_all(b"important_pdf_bytes").unwrap();
        zip.finish().unwrap();
    }

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Google 포토/2026/photo.jpg", "action": "accept" }
            ]
        })))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_photo_1",
            "status": "created"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        takeout_auto_delete_zips: true,
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        enable_nextcloud: false, // Nextcloud disabled!
        rate_limit_rps: 100.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state, cfg, "takeout").unwrap();

    let stats = pipeline.run_auto().await.unwrap();
    assert_eq!(stats.uploaded_immich_created, 1);
    assert!(
        zip_path.exists(),
        "Takeout ZIP must NOT be deleted when Nextcloud is disabled and archive contains non-media documents"
    );
}

#[tokio::test]
async fn test_post_migration_repair_and_album_pinpoint_move() {
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::pipeline::{
        run_move_immich_album_to_nextcloud, run_repair_nextcloud_anomalies,
    };
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_repair.db");
    let tmp_download_dir = temp_dir.path().join("tmp_repair_sync");

    // Build an in-memory LivePhoto ZIP archive (1 JPG + 1 MOV)
    let mut zip_buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut zip_buf);
        let opts = SimpleFileOptions::default();
        zip.start_file("IMG_4321.JPG", opts).unwrap();
        zip.write_all(&[0xFF, 0xD8, 0xFF, 0xE0, b'J', b'F', b'I', b'F'])
            .unwrap();
        zip.start_file("IMG_4321.MOV", opts).unwrap();
        zip.write_all(&[
            0x00, 0x00, 0x00, 0x14, b'f', b't', b'y', b'p', b'q', b't', b' ', b' ',
        ])
        .unwrap();
        zip.finish().unwrap();
    }
    let livephoto_zip_bytes = zip_buf.into_inner();
    let null_jpeg_bytes = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F'];
    let icon_png_bytes = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3, 4];

    // 1. Mock Nextcloud GET & DELETE for the 2 repair candidates
    Mock::given(method("GET"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/2023/livephoto.,zip",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(livephoto_zip_bytes))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/2023/livephoto.,zip",
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/2023/IMG_9999.(null)",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(null_jpeg_bytes))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/2023/IMG_9999.(null)",
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 2. Mock Immich bulk-upload-check & uploads for repair (1 video + 1 live photo + 1 recovered JPEG = 3 POST /api/assets)
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "res_null_1", "action": "accept" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_repaired_asset",
            "status": "created"
        })))
        .expect(3)
        .mount(&mock_server)
        .await;

    // 3. Mock Immich album endpoints for `to-nextcloud` pinpoint move
    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "id": "album_to_nc_1",
                "albumName": "to-nextcloud",
                "assetCount": 1
            }
        ])))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums/album_to_nc_1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "album_to_nc_1",
            "albumName": "to-nextcloud",
            "assets": [
                {
                    "id": "asset_icon_1",
                    "deviceAssetId": "res_icon_1",
                    "originalFileName": "app_icon.png",
                    "livePhotoVideoId": null
                }
            ]
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/asset_icon_1/original"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(icon_png_bytes.clone()))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path("/remote.php/dav/files/ncuser/Cloud-Backup"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/GoogleDrive",
        ))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/GoogleDrive/Project",
        ))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/GoogleDrive/Project/icons",
        ))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/GoogleDrive/Project/icons/app_icon.png",
        ))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/GoogleDrive/Project/icons/app_icon.png",
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", icon_png_bytes.len().to_string()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/Cloud-Backup".to_string(),
        rate_limit_rps: 100.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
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
            source_type: "mybox".to_string(),
            resource_id: "res_null_1".to_string(),
            name: "IMG_9999.(null)".to_string(),
            parent_path: "/2023".to_string(),
            size: 50,
            created_time: "2023-05-02T00:00:00Z".to_string(),
            modified_time: "2023-05-02T00:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "gdrive".to_string(),
            resource_id: "res_icon_1".to_string(),
            name: "app_icon.png".to_string(),
            parent_path: "/Project/icons".to_string(),
            size: 12,
            created_time: "2024-01-01T00:00:00Z".to_string(),
            modified_time: "2024-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ])
    .await
    .unwrap();

    db.mark_file_uploaded(
        "mybox",
        "res_lp_1",
        "sha_zip",
        "/Cloud-Backup/MyBox/2023/livephoto.,zip",
        "UPLOADED",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "res_null_1",
        "sha_null",
        "/Cloud-Backup/MyBox/2023/IMG_9999.(null)",
        "UPLOADED",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "gdrive",
        "res_icon_1",
        "sha_icon",
        "asset_icon_1",
        "CREATED",
    )
    .await
    .unwrap();

    let state = AppState::new(db, cfg.clone());

    // Step 1: Run Nextcloud anomaly repair (livephoto.,zip & IMG_9999.(null) -> Immich)
    let repaired = run_repair_nextcloud_anomalies(state.clone(), cfg.clone())
        .await
        .unwrap();
    assert_eq!(repaired, 2);
    assert_eq!(
        state.db.count_nextcloud_repair_candidates().await.unwrap(),
        0
    );

    // Step 2: Run Immich `to-nextcloud` album pinpoint move (app_icon.png -> Nextcloud /Project/icons)
    let moved = run_move_immich_album_to_nextcloud(state.clone(), cfg.clone(), "to-nextcloud")
        .await
        .unwrap();
    assert_eq!(moved, 1);

    let gdrive_stats = state.db.get_stats("gdrive").await.unwrap();
    assert_eq!(gdrive_stats.uploaded_nextcloud, 1);
    assert_eq!(gdrive_stats.uploaded_immich_created, 0);
}

#[tokio::test]
async fn test_stage_gdrive_origin_immich_assets_to_album_auto_creates_and_filters_only_drive() {
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::pipeline::run_stage_gdrive_to_immich_album;
    use wiremock::matchers::body_json;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_stage_gdrive_album.db");

    // 1. GET /api/albums returns empty list -> triggers auto-creation via POST /api/albums
    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/albums"))
        .and(body_json(json!({ "albumName": "to-nextcloud" })))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "created-album-99",
            "albumName": "to-nextcloud",
            "assetCount": 0
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 2. Placeholder `existing_immich_asset` is resolved via POST /api/assets/bulk-upload-check
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                {
                    "id": "Takeout/Drive/Shared/dup.jpg",
                    "action": "reject",
                    "assetId": "asset-dup-resolved"
                }
            ]
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 3. PUT /api/albums/created-album-99/assets receives ONLY the 2 Google Drive assets (ordered by parent_path)
    Mock::given(method("PUT"))
        .and(path("/api/albums/created-album-99/assets"))
        .and(body_json(json!({
            "ids": ["asset-dup-resolved", "asset-diagram-1"]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 100.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    db.upsert_files(&[
        // Takeout Google Photos entry -> must NOT be added to album
        FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/Google 포토/Photos from 2025/photo_only.jpg".to_string(),
            name: "photo_only.jpg".to_string(),
            parent_path: "/Photos from 2025".to_string(),
            size: 100,
            created_time: "2025-01-01T00:00:00Z".to_string(),
            modified_time: "2025-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("sha_photo".to_string()),
        },
        // Takeout Google Drive entry (created) -> MUST be added
        FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/드라이브/업무/diagram.png".to_string(),
            name: "diagram.png".to_string(),
            parent_path: "/업무".to_string(),
            size: 200,
            created_time: "2025-02-01T00:00:00Z".to_string(),
            modified_time: "2025-02-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("sha_diagram".to_string()),
        },
        // Takeout Google Drive entry (duplicate with placeholder ID) -> MUST be resolved and added
        FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/Drive/Shared/dup.jpg".to_string(),
            name: "dup.jpg".to_string(),
            parent_path: "/Shared".to_string(),
            size: 300,
            created_time: "2025-03-01T00:00:00Z".to_string(),
            modified_time: "2025-03-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("sha_dup".to_string()),
        },
    ])
    .await
    .unwrap();

    db.mark_file_uploaded(
        "takeout",
        "Takeout/Google 포토/Photos from 2025/photo_only.jpg",
        "sha_photo",
        "asset-gphotos-only",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "takeout",
        "Takeout/드라이브/업무/diagram.png",
        "sha_diagram",
        "asset-diagram-1",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "takeout",
        "Takeout/Drive/Shared/dup.jpg",
        "sha_dup",
        "existing_immich_asset",
        "duplicate",
    )
    .await
    .unwrap();

    let state = AppState::new(db, cfg.clone());
    let staged = run_stage_gdrive_to_immich_album(state.clone(), cfg, "to-nextcloud")
        .await
        .unwrap();
    assert_eq!(staged, 2);

    // Non-destructive: records remain target_type = "immich" until user runs step 2,
    // and placeholder `remote_target_id` on `dup.jpg` was healed in SQLite to `"asset-dup-resolved"`
    let takeout_stats = state.db.get_stats("takeout").await.unwrap();
    assert_eq!(takeout_stats.uploaded_immich_created, 2);
    assert_eq!(takeout_stats.uploaded_immich_duplicate, 1);
    assert_eq!(takeout_stats.uploaded_nextcloud, 0);

    let healed_dup = state
        .db
        .find_file_for_immich_asset("asset-dup-resolved", None, "dup.jpg")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(healed_dup.resource_id, "Takeout/Drive/Shared/dup.jpg");
    assert_eq!(
        healed_dup.remote_target_id.as_deref(),
        Some("asset-dup-resolved")
    );
}

#[tokio::test]
async fn test_delete_verification_propfind_trashed_healed_and_include_target_deleted_circuit_breaker(
) {
    use mybox_immich_sync::db::FileUpsert;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_delete_verify.db");
    let tmp_download_dir = temp_dir.path().join("tmp_delete_verify");

    let propfind_xml = r#"<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/Docs/</d:href>
    <d:propstat>
      <d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/Docs/ok.pdf</d:href>
    <d:propstat>
      <d:prop><d:resourcetype/><d:getcontentlength>100</d:getcontentlength></d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/Docs/mismatch.pdf</d:href>
    <d:propstat>
      <d:prop><d:resourcetype/><d:getcontentlength>999</d:getcontentlength></d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>"#;

    // 1 PROPFIND per run covers both Nextcloud files in `/Docs` with 0 HEAD calls!
    Mock::given(method("PROPFIND"))
        .and(path(
            "/remote.php/dav/files/ncuser/Cloud-Backup/MyBox/Docs/",
        ))
        .respond_with(ResponseTemplate::new(207).set_body_string(propfind_xml))
        .expect(3)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "imm_trashed", "action": "accept" },
                { "id": "imm_healed", "action": "accept" },
                { "id": "imm_missing", "action": "accept" }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/uuid-trashed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "uuid-trashed",
            "isTrashed": true
        })))
        .mount(&mock_server)
        .await;

    // 20 zero-bytes base64 = 40 zero hex characters
    Mock::given(method("GET"))
        .and(path("/api/assets/uuid-healed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "uuid-healed",
            "isTrashed": false,
            "checksum": "AAAAAAAAAAAAAAAAAAAAAAAAAAA="
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/uuid-missing"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    for id in ["nc_ok", "imm_trashed", "imm_healed", "imm_missing"] {
        Mock::given(method("DELETE"))
            .and(path(format!("/v1/drive/resources/{}", id)))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;
    }

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        mybox_pat: "test_pat".to_string(),
        mybox_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpassword".to_string(),
        nextcloud_base_dir: "/Cloud-Backup".to_string(),
        rate_limit_rps: 200.0,
        concurrency: 2,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    db.upsert_files(&[
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "nc_ok".to_string(),
            name: "ok.pdf".to_string(),
            parent_path: "/Docs".to_string(),
            size: 100,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "nc_mismatch".to_string(),
            name: "mismatch.pdf".to_string(),
            parent_path: "/Docs".to_string(),
            size: 200,
            created_time: "2026-01-02T00:00:00Z".to_string(),
            modified_time: "2026-01-02T00:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "imm_trashed".to_string(),
            name: "trashed.jpg".to_string(),
            parent_path: "/Photos".to_string(),
            size: 300,
            created_time: "2026-01-03T00:00:00Z".to_string(),
            modified_time: "2026-01-03T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "imm_healed".to_string(),
            name: "healed.jpg".to_string(),
            parent_path: "/Photos".to_string(),
            size: 400,
            created_time: "2026-01-04T00:00:00Z".to_string(),
            modified_time: "2026-01-04T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "imm_missing".to_string(),
            name: "missing.jpg".to_string(),
            parent_path: "/Photos".to_string(),
            size: 500,
            created_time: "2026-01-05T00:00:00Z".to_string(),
            modified_time: "2026-01-05T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ])
    .await
    .unwrap();

    db.mark_file_uploaded(
        "mybox",
        "nc_ok",
        "h_nc_ok",
        "/Cloud-Backup/MyBox/Docs/ok.pdf",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "nc_mismatch",
        "h_nc_mm",
        "/Cloud-Backup/MyBox/Docs/mismatch.pdf",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "imm_trashed",
        "1111111111111111111111111111111111111111",
        "uuid-trashed",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "imm_healed",
        "2222222222222222222222222222222222222222",
        "uuid-healed",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "imm_missing",
        "3333333333333333333333333333333333333333",
        "uuid-missing",
        "created",
    )
    .await
    .unwrap();

    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state.clone(), cfg, "mybox").unwrap();

    // 1. Dry-run heals `imm_healed` SHA-1 in SQLite without deleting anything
    let dry_stats = pipeline.run_delete_with_options(true, false).await.unwrap();
    assert_eq!(dry_stats.deleted_files, 0);
    let after_dry = state
        .db
        .get_uploaded_files_for_delete("mybox", 10)
        .await
        .unwrap();
    let healed_rec = after_dry
        .iter()
        .find(|r| r.resource_id == "imm_healed")
        .unwrap();
    assert_eq!(
        healed_rec.sha1_hash.as_deref(),
        Some("0000000000000000000000000000000000000000")
    );

    // 2. Actual delete with `include_target_deleted = false`:
    // Deletes `nc_ok`, `imm_trashed`, `imm_healed`; holds back `nc_mismatch` and `imm_missing`.
    let stats_strict = pipeline
        .run_delete_with_options(false, false)
        .await
        .unwrap();
    assert_eq!(stats_strict.deleted_files, 3);

    // 3. Actual delete with `include_target_deleted = true`:
    // `imm_missing` gets deleted while `nc_mismatch` (SizeMismatch) stays held back!
    let stats_inc = pipeline.run_delete_with_options(false, true).await.unwrap();
    assert_eq!(stats_inc.deleted_files, 4);

    let remaining = state
        .db
        .get_uploaded_files_for_delete("mybox", 10)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].resource_id, "nc_mismatch");

    // 4. Circuit Breaker test: 5 Immich items where ALL 5 return 404 (0 alive, >= 5 total) -> blocked!
    let cb_mock = MockServer::start().await;
    let cb_dir = TempDir::new().unwrap();
    let cb_db_path = cb_dir.path().join("cb.db");

    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "cb_0", "action": "accept" },
                { "id": "cb_1", "action": "accept" },
                { "id": "cb_2", "action": "accept" },
                { "id": "cb_3", "action": "accept" },
                { "id": "cb_4", "action": "accept" }
            ]
        })))
        .mount(&cb_mock)
        .await;

    for i in 0..5 {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/cb-uuid-{}", i)))
            .respond_with(ResponseTemplate::new(404))
            .mount(&cb_mock)
            .await;
        Mock::given(method("DELETE"))
            .and(path(format!("/v1/drive/resources/cb_{}", i)))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&cb_mock)
            .await;
    }

    let cb_cfg = AppConfig {
        db_path: cb_db_path.to_str().unwrap().to_string(),
        tmp_dir: cb_dir.path().join("tmp").to_str().unwrap().to_string(),
        mybox_pat: "test_pat".to_string(),
        mybox_api_base: cb_mock.uri(),
        immich_url: cb_mock.uri(),
        immich_api_key: "test_key".to_string(),
        enable_nextcloud: false,
        rate_limit_rps: 200.0,
        concurrency: 2,
        ..AppConfig::default()
    };
    let cb_db = CheckpointDB::connect(&cb_cfg.db_path).await.unwrap();
    let cb_upserts: Vec<FileUpsert> = (0..5)
        .map(|i| FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: format!("cb_{}", i),
            name: format!("img_{}.jpg", i),
            parent_path: "/Photos".to_string(),
            size: 1000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        })
        .collect();
    cb_db.upsert_files(&cb_upserts).await.unwrap();
    for i in 0..5 {
        cb_db
            .mark_file_uploaded(
                "mybox",
                &format!("cb_{}", i),
                &format!("{:040x}", i + 1),
                &format!("cb-uuid-{}", i),
                "created",
            )
            .await
            .unwrap();
    }

    let cb_state = AppState::new(cb_db, cb_cfg.clone());
    let cb_pipeline = SyncPipeline::from_config(cb_state, cb_cfg, "mybox").unwrap();
    let cb_stats = cb_pipeline
        .run_delete_with_options(false, true)
        .await
        .unwrap();
    assert_eq!(cb_stats.deleted_files, 0);
}

#[tokio::test]
async fn test_sync_extracts_zip_disguised_heic_livephoto_from_mybox() {
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_disguised_zip_sync.db");
    let tmp_download_dir = temp_dir.path().join("tmp_disguised_sync");

    let heic_bytes = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00fake_heic_payload";
    let mov_bytes = b"\x00\x00\x00\x14ftypqt  \x20\x05\x03\x00fake_mov_payload";
    let expected_image_sha1 = hex::encode(Sha1::digest(heic_bytes));

    let mut zip_buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut zip_buf);
        let opts = SimpleFileOptions::default();
        zip.start_file(
            "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.mov",
            opts,
        )
        .unwrap();
        zip.write_all(mov_bytes).unwrap();
        zip.start_file(
            "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic",
            opts,
        )
        .unwrap();
        zip.write_all(heic_bytes).unwrap();
        zip.finish().unwrap();
    }
    let zip_bytes = zip_buf.into_inner();
    let zip_len = zip_bytes.len() as i64;

    Mock::given(method("GET"))
        .and(path("/v1/drive/resources"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fileCount": 1,
            "subFolderCount": 0,
            "resources": [
                {
                    "resourceId": "mybox_disguised_1",
                    "name": "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic",
                    "type": "file",
                    "size": zip_len,
                    "createdAt": "2020-06-18T14:59:25Z",
                    "modifiedAt": "2020-06-18T14:59:25Z"
                }
            ]
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/drive/files/mybox_disguised_1/download"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "downloadUrl": format!("{}/v1/storage/download/mybox_disguised_1", mock_server.uri()),
            "expiresIn": 600
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/storage/download/mybox_disguised_1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_bytes))
        .expect(1)
        .mount(&mock_server)
        .await;

    // 1 upload for .mov + 1 upload for .heic = 2 POST /api/assets
    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "immich_lp_asset",
            "status": "created"
        })))
        .expect(2)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        mybox_pat: "test_pat".to_string(),
        mybox_api_base: mock_server.uri(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_immich_key".to_string(),
        enable_nextcloud: false,
        rate_limit_rps: 200.0,
        concurrency: 1,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let pipeline = SyncPipeline::from_config(state.clone(), cfg, "mybox").unwrap();

    let scan1 = pipeline.run_scan().await.unwrap();
    assert_eq!(scan1.pending_files, 1);

    let sync_stats = pipeline.run_sync().await.unwrap();
    assert_eq!(sync_stats.uploaded_immich_created, 1);
    assert_eq!(sync_stats.failed_files, 0);

    let uploaded = state
        .db
        .get_uploaded_files_for_delete("mybox", 10)
        .await
        .unwrap();
    assert_eq!(uploaded.len(), 1);
    assert_eq!(
        uploaded[0].sha1_hash.as_deref(),
        Some(expected_image_sha1.as_str())
    );
    assert_eq!(uploaded[0].size, zip_len);
    assert_eq!(
        uploaded[0].remote_target_id.as_deref(),
        Some("immich_lp_asset")
    );

    // Incremental MYBOX rescan must keep pending_files == 0 (preserving original MYBOX ZIP size)
    let scan2 = pipeline.run_scan().await.unwrap();
    assert_eq!(scan2.pending_files, 0);
}

#[tokio::test]
async fn test_repair_immich_broken_assets_recovers_zip_livephoto_dedups_and_stages_standalone() {
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::pipeline::run_repair_immich_broken_assets;
    use serde_json::Value;
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use wiremock::matchers::body_json;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_broken_assets.db");
    let tmp_download_dir = temp_dir.path().join("tmp_broken_assets");

    let heic_new = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00new_heic_bytes";
    let mov_new = b"\x00\x00\x00\x14ftypqt  \x20\x05\x03\x00new_mov_bytes";
    let mut zip_new_buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut zip_new_buf);
        let opts = SimpleFileOptions::default();
        zip.start_file(
            "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.mov",
            opts,
        )
        .unwrap();
        zip.write_all(mov_new).unwrap();
        zip.start_file(
            "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic",
            opts,
        )
        .unwrap();
        zip.write_all(heic_new).unwrap();
        zip.finish().unwrap();
    }
    let zip_new_bytes = zip_new_buf.into_inner();
    let new_image_sha1 = hex::encode(Sha1::digest(heic_new));

    let heic_dup = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00existing_dup_heic";
    let mov_dup = b"\x00\x00\x00\x14ftypqt  \x20\x05\x03\x00existing_dup_mov";
    let mut zip_dup_buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut zip_dup_buf);
        let opts = SimpleFileOptions::default();
        zip.start_file("IMG_8888.heic", opts).unwrap();
        zip.write_all(heic_dup).unwrap();
        zip.start_file("IMG_8888.mov", opts).unwrap();
        zip.write_all(mov_dup).unwrap();
        zip.finish().unwrap();
    }
    let zip_dup_bytes = zip_dup_buf.into_inner();
    let dup_image_sha1 = hex::encode(Sha1::digest(heic_dup));

    // 1. Metadata search endpoint returning 1 healthy + 4 broken assets
    let search_items = json!({
        "assets": {
            "items": [
                {
                    "id": "healthy-existing",
                    "originalFileName": "IMG_8888.heic",
                    "fileCreatedAt": "2020-06-18T10:00:00.000Z",
                    "isTrashed": false,
                    "isOffline": false,
                    "type": "IMAGE",
                    "thumbhash": "IQgK0000",
                    "livePhotoVideoId": null,
                    "exifInfo": {
                        "fileSizeInByte": heic_dup.len(),
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2020-06-18T10:00:00.000Z"
                    }
                },
                {
                    "id": "broken-zip-new",
                    "deviceAssetId": "mybox_zip_new_1",
                    "originalFileName": "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic",
                    "fileCreatedAt": "2020-06-18T14:59:25.000Z",
                    "isFavorite": true,
                    "isTrashed": false,
                    "isOffline": false,
                    "type": "IMAGE",
                    "thumbhash": null,
                    "tags": [{ "id": "tag-trip", "name": "여행" }],
                    "exifInfo": {
                        "fileSizeInByte": zip_new_bytes.len(),
                        "rating": 5
                    }
                },
                {
                    "id": "broken-zip-dup",
                    "deviceAssetId": "mybox_zip_dup_1",
                    "originalFileName": "IMG_8888+1.heic",
                    "fileCreatedAt": "2020-06-18T10:00:05.000Z",
                    "isTrashed": false,
                    "isOffline": false,
                    "type": "IMAGE",
                    "thumbhash": null,
                    "exifInfo": {
                        "fileSizeInByte": zip_dup_bytes.len()
                    }
                },
                {
                    "id": "broken-nonzip-dup",
                    "deviceAssetId": "mybox_corrupt_dup_1",
                    "originalFileName": "IMG_8888 (1).jpg",
                    "fileCreatedAt": "2020-06-18T10:05:00.000Z",
                    "isTrashed": false,
                    "isOffline": false,
                    "type": "IMAGE",
                    "thumbhash": null,
                    "exifInfo": {
                        "fileSizeInByte": 12
                    }
                },
                {
                    "id": "broken-standalone",
                    "deviceAssetId": "mybox_corrupt_solo_1",
                    "originalFileName": "SOLO_BROKEN.jpg",
                    "fileCreatedAt": "2021-01-01T00:00:00.000Z",
                    "isTrashed": false,
                    "isOffline": false,
                    "type": "IMAGE",
                    "thumbhash": null,
                    "exifInfo": {
                        "fileSizeInByte": 0
                    }
                }
            ],
            "nextPage": null
        }
    });

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(search_items))
        .mount(&mock_server)
        .await;

    // 2. Thumbnail health probes
    for (id, status_code) in [
        ("broken-zip-new", 500u16),
        ("broken-zip-dup", 500u16),
        ("broken-nonzip-dup", 404u16),
        ("broken-standalone", 404u16),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", id)))
            .respond_with(ResponseTemplate::new(status_code))
            .mount(&mock_server)
            .await;
    }

    // 3. Original file downloads
    Mock::given(method("GET"))
        .and(path("/api/assets/broken-zip-new/original"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_new_bytes))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-zip-dup/original"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_dup_bytes))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-nonzip-dup/original"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"corrupt_data".as_slice()))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-standalone/original"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    // 4. Bulk upload check: only dup_image_sha1 rejects as `healthy-existing`
    let dup_sha1_clone = dup_image_sha1.clone();
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(move |req: &wiremock::Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            let mut results = Vec::new();
            if let Some(assets) = body.get("assets").and_then(|v| v.as_array()) {
                for item in assets {
                    let id = item.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    let checksum = item.get("checksum").and_then(|v| v.as_str()).unwrap_or("");
                    if checksum == dup_sha1_clone {
                        results.push(json!({
                            "id": id,
                            "action": "reject",
                            "assetId": "healthy-existing"
                        }));
                    } else {
                        results.push(json!({
                            "id": id,
                            "action": "accept"
                        }));
                    }
                }
            }
            ResponseTemplate::new(200).set_body_json(json!({ "results": results }))
        })
        .mount(&mock_server)
        .await;

    // 5. Asset detail lookups
    Mock::given(method("GET"))
        .and(path("/api/assets/healthy-existing"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "healthy-existing",
            "originalFileName": "IMG_8888.heic",
            "isTrashed": false,
            "livePhotoVideoId": null
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-zip-new"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "broken-zip-new",
            "deviceAssetId": "mybox_zip_new_1",
            "originalFileName": "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic",
            "isFavorite": true,
            "isTrashed": false,
            "tags": [{ "id": "tag-trip", "name": "여행" }],
            "exifInfo": { "rating": 5 }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-zip-dup"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "broken-zip-dup",
            "deviceAssetId": "mybox_zip_dup_1",
            "originalFileName": "IMG_8888+1.heic",
            "isTrashed": false
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-nonzip-dup"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "broken-nonzip-dup",
            "deviceAssetId": "mybox_corrupt_dup_1",
            "originalFileName": "IMG_8888 (1).jpg",
            "isTrashed": false
        })))
        .mount(&mock_server)
        .await;

    // 6. Mutation mocks (must NOT be hit during Dry-Run, MUST be hit during Execute)
    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .and(query_param("assetId", "broken-zip-new"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            { "id": "album-fam", "albumName": "가족", "assetCount": 1 }
        ])))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .and(query_param("assetId", "broken-zip-dup"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .and(query_param("assetId", "broken-nonzip-dup"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(move |req: &wiremock::Request| {
            let body_text = String::from_utf8_lossy(&req.body);
            let id = if body_text.contains("mybox_zip_new_1#extracted#livevideo") {
                "recovered-mov-1"
            } else if body_text.contains("mybox_zip_new_1#extracted") {
                "recovered-new-photo"
            } else if body_text.contains("mybox_zip_dup_1#extracted-livevideo") {
                "recovered-dup-mov"
            } else {
                panic!(
                    "Unexpected deviceAssetId in POST /api/assets: {}",
                    body_text
                );
            };
            ResponseTemplate::new(201).set_body_json(json!({
                "id": id,
                "status": "created"
            }))
        })
        .expect(3)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/assets/healthy-existing"))
        .and(body_json(
            json!({ "livePhotoVideoId": "recovered-dup-mov" }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/assets"))
        .and(body_json(json!({
            "ids": ["recovered-new-photo"],
            "isFavorite": true,
            "rating": 5
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/albums/album-fam/assets"))
        .and(body_json(json!({ "ids": ["recovered-new-photo"] })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/tags/tag-trip/assets"))
        .and(body_json(json!({ "ids": ["recovered-new-photo"] })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Trash calls: only the 3 recoverable/duplicate broken assets, NEVER broken-standalone!
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(
            json!({ "ids": ["broken-zip-new"], "force": false }),
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(
            json!({ "ids": ["broken-zip-dup"], "force": false }),
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(
            json!({ "ids": ["broken-nonzip-dup"], "force": false }),
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Album staging for standalone broken asset
    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/albums"))
        .and(body_json(json!({ "albumName": "broken-assets" })))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "album-broken-1",
            "albumName": "broken-assets",
            "assetCount": 0
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/albums/album-broken-1/assets"))
        .and(body_json(json!({ "ids": ["broken-standalone"] })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 200.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    db.upsert_files(&[
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "mybox_zip_new_1".to_string(),
            name: "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic".to_string(),
            parent_path: "/2020".to_string(),
            size: 1000,
            created_time: "2020-06-18T14:59:25Z".to_string(),
            modified_time: "2020-06-18T14:59:25Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("old_zip_sha1_new".to_string()),
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "mybox_zip_dup_1".to_string(),
            name: "IMG_8888+1.heic".to_string(),
            parent_path: "/2020".to_string(),
            size: 1000,
            created_time: "2020-06-18T10:00:05Z".to_string(),
            modified_time: "2020-06-18T10:00:05Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("old_zip_sha1_dup".to_string()),
        },
    ])
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "mybox_zip_new_1",
        "old_zip_sha1_new",
        "broken-zip-new",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "mybox_zip_dup_1",
        "old_zip_sha1_dup",
        "broken-zip-dup",
        "created",
    )
    .await
    .unwrap();

    let state = AppState::new(db, cfg.clone());

    // Step 1: Dry-Run classifies all 4 broken assets with ZERO mutations
    let dry_count = run_repair_immich_broken_assets(state.clone(), cfg.clone(), true)
        .await
        .unwrap();
    assert_eq!(dry_count, 4);

    let reqs_after_dry = mock_server.received_requests().await.unwrap();
    for req in &reqs_after_dry {
        let p = req.url.path();
        let m = req.method.as_str();
        assert!(
            !(m == "POST" && (p == "/api/assets" || p == "/api/albums"))
                && m != "PUT"
                && m != "DELETE",
            "Dry-Run must not perform mutation request: {} {}",
            m,
            p
        );
    }

    // Step 2: Execute fixes all 4 broken assets and remaps SQLite DB
    let exec_count = run_repair_immich_broken_assets(state.clone(), cfg, false)
        .await
        .unwrap();
    assert_eq!(exec_count, 4);

    let db_rows = state
        .db
        .get_uploaded_files_for_delete("mybox", 10)
        .await
        .unwrap();
    let rec_new = db_rows
        .iter()
        .find(|r| r.resource_id == "mybox_zip_new_1")
        .unwrap();
    assert_eq!(
        rec_new.remote_target_id.as_deref(),
        Some("recovered-new-photo")
    );
    assert_eq!(rec_new.sha1_hash.as_deref(), Some(new_image_sha1.as_str()));

    let rec_dup = db_rows
        .iter()
        .find(|r| r.resource_id == "mybox_zip_dup_1")
        .unwrap();
    assert_eq!(
        rec_dup.remote_target_id.as_deref(),
        Some("healthy-existing")
    );
    assert_eq!(rec_dup.sha1_hash.as_deref(), Some(dup_image_sha1.as_str()));
}

#[tokio::test]
async fn test_repair_immich_broken_assets_skips_live_photo_mov_and_prevents_cross_type_dedup() {
    use mybox_immich_sync::pipeline::run_repair_immich_broken_assets;
    use wiremock::matchers::body_json;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_lp_mov_skip.db");
    let tmp_download_dir = temp_dir.path().join("tmp_lp_mov_skip");

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "heic-live-1",
                        "originalFileName": "IMG_0480.HEIC",
                        "fileCreatedAt": "2023-05-01T10:00:00.000Z",
                        "isTrashed": false,
                        "isOffline": false,
                        "type": "IMAGE",
                        "thumbhash": "ok_thumbhash",
                        "livePhotoVideoId": "lp-mov-1",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "dateTimeOriginal": "2023-05-01T10:00:00.000Z"
                        }
                    },
                    {
                        "id": "lp-mov-1",
                        "originalFileName": "IMG_0480.MOV",
                        "fileCreatedAt": "2023-05-01T10:00:00.000Z",
                        "isTrashed": false,
                        "isOffline": false,
                        "type": "VIDEO",
                        "visibility": null,
                        "thumbhash": null
                    },
                    {
                        "id": "hidden-mov-2",
                        "originalFileName": "IMG_0481.MOV",
                        "fileCreatedAt": "2023-05-01T10:05:00.000Z",
                        "isTrashed": false,
                        "isOffline": false,
                        "type": "VIDEO",
                        "visibility": "hidden",
                        "thumbhash": null
                    },
                    {
                        "id": "broken-mov-3",
                        "originalFileName": "IMG_0480.MOV",
                        "fileCreatedAt": "2023-05-01T10:00:00.000Z",
                        "isTrashed": false,
                        "isOffline": false,
                        "type": "VIDEO",
                        "visibility": "timeline",
                        "thumbhash": null
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // Live photo companion & hidden videos must NEVER even be thumbnail-probed
    Mock::given(method("GET"))
        .and(path("/api/assets/lp-mov-1/thumbnail"))
        .respond_with(ResponseTemplate::new(404))
        .expect(0)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/hidden-mov-2/thumbnail"))
        .respond_with(ResponseTemplate::new(404))
        .expect(0)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-mov-3/thumbnail"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/broken-mov-3/original"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;

    // NONE of the .MOVs may be trashed (broken-mov-3 must NOT match heic-live-1)
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/albums"))
        .and(body_json(json!({ "albumName": "broken-assets" })))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "album-broken-only",
            "albumName": "broken-assets",
            "assetCount": 0
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/api/albums/album-broken-only/assets"))
        .and(body_json(json!({ "ids": ["broken-mov-3"] })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 200.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());

    let handled = run_repair_immich_broken_assets(state, cfg, false)
        .await
        .unwrap();
    assert_eq!(handled, 1);
}

#[tokio::test]
async fn test_restore_immich_trashed_movs_restores_only_trashed_mov_videos() {
    use mybox_immich_sync::pipeline::run_restore_immich_trashed_movs;
    use wiremock::matchers::body_json;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_restore_movs.db");
    let tmp_download_dir = temp_dir.path().join("tmp_restore_movs");

    // Pass 1: default search with withDeleted=true & type=VIDEO
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_json(json!({
            "withDeleted": true,
            "trashedAfter": "1970-01-01T00:00:00.000Z",
            "type": "VIDEO",
            "size": 500,
            "page": 1
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "active-mov-1",
                        "originalFileName": "IMG_0001.MOV",
                        "isTrashed": false,
                        "type": "VIDEO"
                    },
                    {
                        "id": "trashed-mov-1",
                        "originalFileName": "IMG_0480.MOV",
                        "isTrashed": true,
                        "type": "VIDEO"
                    },
                    {
                        "id": "trashed-mp4-1",
                        "originalFileName": "CLIP_0001.mp4",
                        "isTrashed": true,
                        "type": "VIDEO"
                    },
                    {
                        "id": "trashed-heic-1",
                        "originalFileName": "BROKEN.heic",
                        "isTrashed": true,
                        "type": "IMAGE"
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // Pass 2: visibility="hidden" search returns duplicate trashed-mov-1 + hidden trashed-mov-2
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_json(json!({
            "withDeleted": true,
            "trashedAfter": "1970-01-01T00:00:00.000Z",
            "type": "VIDEO",
            "visibility": "hidden",
            "size": 500,
            "page": 1
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "trashed-mov-1",
                        "originalFileName": "IMG_0480.MOV",
                        "isTrashed": true,
                        "type": "VIDEO"
                    },
                    {
                        "id": "trashed-mov-2",
                        "originalFileName": "IMG_0477.mov",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "visibility": "hidden"
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 200.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());

    // Step 1: Dry-run must find 2 targets and send ZERO restore requests
    let dry_count = run_restore_immich_trashed_movs(state.clone(), cfg.clone(), true)
        .await
        .unwrap();
    assert_eq!(dry_count, 2);
    let recorded = mock_server.received_requests().await.unwrap();
    assert!(
        recorded
            .iter()
            .all(|r| r.url.path() != "/api/trash/restore/assets"),
        "Dry-run must not call /api/trash/restore/assets"
    );

    // Step 2: Execute must restore exact deduplicated .MOV IDs
    Mock::given(method("POST"))
        .and(path("/api/trash/restore/assets"))
        .and(body_json(
            json!({ "ids": ["trashed-mov-1", "trashed-mov-2"] }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "count": 2 })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let exec_count = run_restore_immich_trashed_movs(state, cfg, false)
        .await
        .unwrap();
    assert_eq!(exec_count, 2);
}

#[tokio::test]
async fn test_audit_immich_trash_archive_matching_reverify_guard_and_video_exclusion() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{
        run_audit_immich_trash_with_limit, TrashAuditResolution, TrashAuditVerdict,
    };
    use std::io::Cursor;
    use wiremock::matchers::{body_json, body_partial_json, query_param};

    fn make_scene(seed: u8, w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if seed == 1 {
                    if fy < 0.4 {
                        ((30.0 + fx * 70.0) as u8, (120.0 + fy * 120.0) as u8, 225)
                    } else if fx < 0.5 {
                        (200, (50.0 + fy * 60.0) as u8, 45)
                    } else {
                        (45, (150.0 + fx * 60.0) as u8, 55)
                    }
                } else if seed == 2 {
                    if fx < 0.45 {
                        (230, (170.0 + fy * 50.0) as u8, 40)
                    } else {
                        (50, 70, (180.0 + fy * 50.0) as u8)
                    }
                } else {
                    let stripe = if ((x / 10) + (y / 10)) % 2 == 0 {
                        220
                    } else {
                        30
                    };
                    (stripe, 40, (255 - stripe))
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut cur = Cursor::new(Vec::new());
        img.write_to(&mut cur, fmt).unwrap();
        cur.into_inner()
    }

    let scene1 = make_scene(1, 160, 120);
    let scene1_png = encode(&scene1, ImageFormat::Png);
    let scene1_jpg = encode(&scene1, ImageFormat::Jpeg);
    let scene1_crop = encode(
        &image::imageops::crop_imm(&scene1, 0, 0, 100, 120).to_image(),
        ImageFormat::Png,
    );
    let scene2_png = encode(&make_scene(2, 160, 120), ImageFormat::Png);
    let scene3_png = encode(&make_scene(3, 160, 120), ImageFormat::Png);

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_audit.db");
    let tmp_download_dir = temp_dir.path().join("tmp");

    // 1. Trashed assets search (timeline pass returns 4 images + 1 video; archive pass returns 400 -> safely skipped)
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(400))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "trashed-dup-arch",
                        "originalFileName": "IMG_1001+1.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-arch-group",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "trashed-dup-reverify-fail",
                        "originalFileName": "IMG_2002+1.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "exifInfo": { "exifImageWidth": 3000, "exifImageHeight": 2000, "fileSizeInByte": 1500000, "dateTimeOriginal": "2025-05-02T10:00:00Z" }
                    },
                    {
                        "id": "trashed-restored-externally",
                        "originalFileName": "IMG_1001+2.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-arch-group",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1900000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "trashed-crop-review",
                        "originalFileName": "IMG_3003_crop.png",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-crop-group",
                        "exifInfo": { "exifImageWidth": 1000, "exifImageHeight": 1200, "fileSizeInByte": 800000, "dateTimeOriginal": "2025-05-03T10:00:00Z" }
                    },
                    {
                        "id": "trashed-solo-nomatch",
                        "originalFileName": "SOLO_9999.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "exifInfo": { "exifImageWidth": 1600, "exifImageHeight": 1200, "fileSizeInByte": 500000, "dateTimeOriginal": "2025-05-04T10:00:00Z" }
                    },
                    {
                        "id": "trashed-audio-skip",
                        "originalFileName": "MEMO_0001.m4a",
                        "isTrashed": true,
                        "type": "AUDIO"
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // 2. Active images search: archive pass has `active-arch-winner`; timeline pass has `active-gone-winner` and `active-full-crop`
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE",
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "active-arch-winner",
                        "originalFileName": "IMG_1001.heic",
                        "isTrashed": false,
                        "isArchived": true,
                        "visibility": "archive",
                        "type": "IMAGE",
                        "duplicateId": "dup-arch-group",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "active-gone-winner",
                        "originalFileName": "IMG_2002.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "exifInfo": { "exifImageWidth": 3000, "exifImageHeight": 2000, "fileSizeInByte": 1600000, "dateTimeOriginal": "2025-05-02T10:00:00Z" }
                    },
                    {
                        "id": "active-full-crop",
                        "originalFileName": "IMG_3003.png",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-crop-group",
                        "exifInfo": { "exifImageWidth": 1600, "exifImageHeight": 1200, "fileSizeInByte": 1200000, "dateTimeOriginal": "2025-05-03T10:00:00Z" }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // 3. Smart Search: hits for `trashed-dup-reverify-fail`, 404/empty for others (fallback)
    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .and(body_partial_json(
            json!({ "queryAssetId": "trashed-dup-reverify-fail" }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "active-gone-winner",
                        "originalFileName": "IMG_2002.heic",
                        "isTrashed": false,
                        "type": "IMAGE"
                    }
                ]
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    // 4. Thumbnails
    let thumbs: &[(&str, &[u8], &str)] = &[
        ("trashed-dup-arch", &scene1_jpg, "image/jpeg"),
        ("trashed-restored-externally", &scene1_jpg, "image/jpeg"),
        ("active-arch-winner", &scene1_png, "image/png"),
        ("trashed-dup-reverify-fail", &scene2_png, "image/png"),
        ("active-gone-winner", &scene2_png, "image/png"),
        ("trashed-crop-review", &scene1_crop, "image/png"),
        ("active-full-crop", &scene1_png, "image/png"),
        ("trashed-solo-nomatch", &scene3_png, "image/png"),
    ];
    for (id, bytes, ct) in thumbs {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", id)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(bytes.to_vec(), ct))
            .mount(&mock_server)
            .await;
    }

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 200.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());

    // Step 1: Dry-run scan
    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg.clone(), true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 3);

    // Report JSON persisted on disk & loaded into AppState
    assert!(cfg.trash_audit_report_path().exists());
    let report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(report.summary.total_trashed_images, 5);
    assert_eq!(report.summary.skipped_videos, 1);
    assert_eq!(report.summary.safe_duplicate, 3);
    assert_eq!(report.summary.needs_review, 1);
    assert_eq!(report.summary.no_match, 1);
    assert_eq!(report.summary.pending_safe_duplicate, 3);
    assert_eq!(report.summary.smart_search_hits, 1);
    assert_eq!(report.summary.smart_search_fallback, 4);

    // Reloading AppState from disk restores persisted report automatically
    let db_reloaded = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state_reloaded = AppState::new(db_reloaded, cfg.clone());
    assert!(state_reloaded.trash_audit_report.read().await.is_some());

    // Verify dry-run sent ZERO DELETE /api/assets requests
    let recorded_dry = mock_server.received_requests().await.unwrap();
    assert!(recorded_dry
        .iter()
        .all(|r| !(r.method == wiremock::http::Method::DELETE && r.url.path() == "/api/assets")));

    // Step 2: Execute permanent delete
    // - `trashed-dup-arch` is still trashed AND `active-arch-winner` is still alive -> DELETE
    // - `trashed-restored-externally` was externally restored in Immich UI (`isTrashed: false`) -> MUST NOT DELETE
    // - `trashed-dup-reverify-fail` is still trashed, but `active-gone-winner` was suddenly moved to Trash -> HOLD BACK
    Mock::given(method("GET"))
        .and(path("/api/assets/trashed-dup-arch"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "trashed-dup-arch",
            "isTrashed": true
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/trashed-restored-externally"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "trashed-restored-externally",
            "isTrashed": false
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/trashed-dup-reverify-fail"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "trashed-dup-reverify-fail",
            "isTrashed": true
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/active-arch-winner"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "active-arch-winner",
            "isTrashed": false
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/active-gone-winner"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "active-gone-winner",
            "isTrashed": true
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({
            "ids": ["trashed-dup-arch"],
            "force": true
        })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let deleted_now = run_audit_immich_trash_with_limit(state.clone(), cfg.clone(), false, None)
        .await
        .unwrap();
    assert_eq!(deleted_now, 1);

    let after_report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(after_report.summary.deleted_count, 1);
    assert_eq!(after_report.summary.restored_count, 1);
    assert_eq!(after_report.summary.pending_safe_duplicate, 0);

    let e_arch = after_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "trashed-dup-arch")
        .unwrap();
    assert_eq!(e_arch.resolution, TrashAuditResolution::Deleted);

    let e_restored = after_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "trashed-restored-externally")
        .unwrap();
    assert_eq!(e_restored.resolution, TrashAuditResolution::Restored);

    let e_gone = after_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "trashed-dup-reverify-fail")
        .unwrap();
    assert_eq!(e_gone.verdict, TrashAuditVerdict::NeedsReview);
    assert_eq!(e_gone.resolution, TrashAuditResolution::Pending);
}

#[tokio::test]
async fn test_audit_immich_trash_stop_during_reverify_skips_destructive_delete() {
    use mybox_immich_sync::trash_audit::{
        run_audit_immich_trash_with_limit, TrashAuditAssetSummary, TrashAuditEntry,
        TrashAuditReport, TrashAuditResolution, TrashAuditSummary, TrashAuditVerdict,
    };

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_stop.db");
    let tmp_download_dir = temp_dir.path().join("tmp");

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_download_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test_key".to_string(),
        rate_limit_rps: 200.0,
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());

    let mut seeded = TrashAuditReport {
        generated_at: "2026-11-27T12:00:00Z".to_string(),
        immich_url: cfg.immich_url.clone(),
        policy_version: mybox_immich_sync::trash_audit::TRASH_AUDIT_POLICY_VERSION,
        summary: TrashAuditSummary::default(),
        entries: vec![
            TrashAuditEntry {
                trashed: TrashAuditAssetSummary {
                    id: "t-stop-1".to_string(),
                    original_file_name: "IMG_1.jpg".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(1000),
                    height: Some(1000),
                    file_size: Some(100_000),
                    capture_time: None,
                    duration_secs: None,
                    live_photo_video_id: None,
                    duplicate_id: None,
                },
                matched: Some(TrashAuditAssetSummary {
                    id: "m-stop-1".to_string(),
                    original_file_name: "IMG_1.heic".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(1000),
                    height: Some(1000),
                    file_size: Some(120_000),
                    capture_time: None,
                    duration_secs: None,
                    live_photo_video_id: None,
                    duplicate_id: None,
                }),
                verdict: TrashAuditVerdict::SafeDuplicate,
                resolution: TrashAuditResolution::Pending,
                match_source: Some("duplicate_id".to_string()),
                dhash_distance: Some(0),
                similarity_score: Some(0.99),
                chroma_mae: Some(0.0),
                max_patch_mae: Some(0.0),
                p98_luma_diff: Some(0.0),
                aspect_ratio_diff: Some(0.0),
                reason: "ok".to_string(),
            },
            TrashAuditEntry {
                trashed: TrashAuditAssetSummary {
                    id: "t-stop-2".to_string(),
                    original_file_name: "IMG_2.jpg".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(1000),
                    height: Some(1000),
                    file_size: Some(100_000),
                    capture_time: None,
                    duration_secs: None,
                    live_photo_video_id: None,
                    duplicate_id: None,
                },
                matched: Some(TrashAuditAssetSummary {
                    id: "m-stop-2".to_string(),
                    original_file_name: "IMG_2.heic".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(1000),
                    height: Some(1000),
                    file_size: Some(120_000),
                    capture_time: None,
                    duration_secs: None,
                    live_photo_video_id: None,
                    duplicate_id: None,
                }),
                verdict: TrashAuditVerdict::SafeDuplicate,
                resolution: TrashAuditResolution::Pending,
                match_source: Some("duplicate_id".to_string()),
                dhash_distance: Some(0),
                similarity_score: Some(0.99),
                chroma_mae: Some(0.0),
                max_patch_mae: Some(0.0),
                p98_luma_diff: Some(0.0),
                aspect_ratio_diff: Some(0.0),
                reason: "ok".to_string(),
            },
        ],
    };
    seeded.recompute_summary();
    *state.trash_audit_report.write().await = Some(seeded);

    // First asset verifies ok, then stop_flag triggers during second asset re-verify -> ZERO DELETE /api/assets calls!
    Mock::given(method("GET"))
        .and(path("/api/assets/t-stop-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "t-stop-1",
            "isTrashed": true
        })))
        .mount(&mock_server)
        .await;

    let state_for_hook = state.clone();
    Mock::given(method("GET"))
        .and(path("/api/assets/m-stop-1"))
        .respond_with(move |_req: &wiremock::Request| {
            state_for_hook
                .stop_flag
                .store(true, std::sync::atomic::Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(json!({
                "id": "m-stop-1",
                "isTrashed": false
            }))
        })
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let deleted = run_audit_immich_trash_with_limit(state.clone(), cfg.clone(), false, None)
        .await
        .unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(
        *state.job_state.read().await,
        mybox_immich_sync::state::JobState::Idle
    );
}

#[tokio::test]
async fn test_merge_immich_duplicates_visual_guard_blocks_text_and_aspect_ratio_mismatches() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use std::io::Cursor;
    use wiremock::matchers::body_json;

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_photo(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (50, (120.0 + fy * 120.0) as u8, 220)
                } else if fx < 0.5 {
                    (200, 65, 50)
                } else {
                    (40, 165, 70)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    fn make_screenshot(variant_text: bool) -> RgbImage {
        let (w, h) = (256u32, 256u32);
        let mut img = RgbImage::from_pixel(w, h, Rgb([248, 248, 250]));
        for y in 0..32 {
            for x in 0..w {
                img.put_pixel(x, y, Rgb([36, 48, 72]));
            }
        }
        for row_idx in 0..5u32 {
            let y0 = 50 + row_idx * 34;
            for y in y0..(y0 + 12) {
                for x in 24..232 {
                    let glyph = if row_idx == 2 && variant_text {
                        ((x / 5) % 3 == 0) && (x > 100)
                    } else if row_idx == 2 {
                        ((x / 4) % 2 == 0) && (x < 160)
                    } else {
                        (x / 4) % 3 != 0
                    };
                    if glyph {
                        img.put_pixel(x, y, Rgb([25, 25, 30]));
                    }
                }
            }
        }
        img
    }

    let photo = make_photo(200, 150);
    let photo_png = encode(&photo, ImageFormat::Png);
    let photo_jpg = encode(&photo, ImageFormat::Jpeg);
    let cropped_png = encode(
        &image::imageops::crop_imm(&photo, 0, 0, 150, 150).to_image(),
        ImageFormat::Png,
    );
    let shot_a = encode(&make_screenshot(false), ImageFormat::Png);
    let shot_b = encode(&make_screenshot(true), ImageFormat::Png);

    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-true",
                "assets": [
                    {
                        "id": "win-true",
                        "originalFileName": "IMG_100.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "lose-true",
                        "originalFileName": "IMG_100.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-text-diff",
                "assets": [
                    {
                        "id": "win-text",
                        "originalFileName": "Screenshot_A.png",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1080, "exifImageHeight": 1920, "fileSizeInByte": 500000 }
                    },
                    {
                        "id": "lose-text",
                        "originalFileName": "Screenshot_B.png",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1080, "exifImageHeight": 1920, "fileSizeInByte": 480000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-aspect-diff",
                "assets": [
                    {
                        "id": "win-aspect",
                        "originalFileName": "IMG_200.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "lose-aspect",
                        "originalFileName": "IMG_200_crop.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 3000, "exifImageHeight": 3000, "fileSizeInByte": 1200000 }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    for (aid, ct, bytes) in [
        ("win-true", "image/png", photo_png.clone()),
        ("lose-true", "image/jpeg", photo_jpg),
        ("win-text", "image/png", shot_a),
        ("lose-text", "image/png", shot_b),
        ("win-aspect", "image/png", photo_png),
        ("lose-aspect", "image/png", cropped_png),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(bytes, ct))
            .mount(&mock_server)
            .await;
    }

    // ONLY `lose-true` should be trashed; `lose-text` and `lose-aspect` MUST be blocked by the visual guard!
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({ "ids": ["lose-true"], "force": false })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("dup_guard.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 1,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let merged = run_merge_immich_duplicates(state, cfg, false)
        .await
        .unwrap();
    assert_eq!(
        merged, 1,
        "only the true duplicate group should be merged; text-diff and aspect-ratio-diff must be held back"
    );
}

#[tokio::test]
async fn test_merge_immich_duplicates_video_guards_stack_guard_and_report_api_actions() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use mybox_immich_sync::web::build_router;
    use std::io::Cursor;
    use tower::ServiceExt;
    use wiremock::matchers::body_json;

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_scene(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (40, (110.0 + fy * 140.0) as u8, 220)
                } else if fx < 0.5 {
                    (205, 65, 50)
                } else {
                    (45, 170, 75)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    let scene = make_scene(160, 120);
    let scene_png = encode(&scene, ImageFormat::Png);
    let scene_jpg = encode(&scene, ImageFormat::Jpeg);

    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-vid-ok",
                "assets": [
                    {
                        "id": "vid-win-ok",
                        "originalFileName": "CLIP_100.mp4",
                        "type": "VIDEO",
                        "duration": "0:01:00.000000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 20000000 }
                    },
                    {
                        "id": "vid-lose-ok",
                        "originalFileName": "CLIP_100_copy.mp4",
                        "type": "VIDEO",
                        "duration": "0:00:59.500000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 15000000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-vid-dur-mismatch",
                "assets": [
                    {
                        "id": "vid-win-long",
                        "originalFileName": "TRIP_FULL.mp4",
                        "type": "VIDEO",
                        "duration": "0:03:00.000000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 50000000 }
                    },
                    {
                        "id": "vid-lose-short",
                        "originalFileName": "TRIP_CLIP.mp4",
                        "type": "VIDEO",
                        "duration": "0:00:10.000000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 5000000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-vid-missing-thumb",
                "assets": [
                    {
                        "id": "vid-win-nothumb",
                        "originalFileName": "NO_THUMB_A.mp4",
                        "type": "VIDEO",
                        "duration": "0:00:30.000000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                    },
                    {
                        "id": "vid-lose-nothumb",
                        "originalFileName": "NO_THUMB_B.mp4",
                        "type": "VIDEO",
                        "duration": "0:00:30.000000",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 8000000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-stack-protected",
                "assets": [
                    {
                        "id": "img-win-free",
                        "originalFileName": "IMG_700.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "img-lose-stacked",
                        "originalFileName": "IMG_700.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "stack": { "id": "stack-99", "assetCount": 2 },
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    for (aid, ct, bytes) in [
        ("vid-win-ok", "image/png", scene_png.clone()),
        ("vid-lose-ok", "image/jpeg", scene_jpg.clone()),
        ("vid-win-long", "image/png", scene_png.clone()),
        ("vid-lose-short", "image/jpeg", scene_jpg.clone()),
        ("img-win-free", "image/png", scene_png.clone()),
        ("img-lose-stacked", "image/jpeg", scene_jpg.clone()),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(bytes, ct))
            .mount(&mock_server)
            .await;
    }

    // Missing thumbnail -> 404 (must Fail-Closed for video!)
    for aid in ["vid-win-nothumb", "vid-lose-nothumb"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;
    }

    // Only `vid-lose-ok` should be trashed automatically
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({ "ids": ["vid-lose-ok"], "force": false })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Dismissing held-back group via API must call DELETE /api/duplicates/{id}
    Mock::given(method("DELETE"))
        .and(path("/api/duplicates/dup-vid-dur-mismatch"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp.path().join("dup_v2.db").to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 1,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let merged = run_merge_immich_duplicates(state.clone(), cfg, false)
        .await
        .unwrap();
    assert_eq!(merged, 1, "only matching video should be auto-merged");

    let app = build_router(state);

    // 1. Report endpoint returns all 4 groups (1 merged, 3 held back)
    let rep_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/duplicate-merge/report")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rep_resp.status(), StatusCode::OK);
    let rep_bytes = axum::body::to_bytes(rep_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let rep_json: serde_json::Value = serde_json::from_slice(&rep_bytes).unwrap();
    assert_eq!(rep_json["report"]["summary"]["total_groups"], 4);
    assert_eq!(rep_json["report"]["summary"]["merged_groups"], 1);
    assert_eq!(rep_json["report"]["summary"]["held_back_groups"], 3);

    // 2. Dismiss action removes false-positive group in Immich & updates report summary
    let dismiss_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/duplicate-merge/action")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "duplicate_id": "dup-vid-dur-mismatch",
                        "action": "dismiss"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dismiss_resp.status(), StatusCode::OK);
    let dismiss_bytes = axum::body::to_bytes(dismiss_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let dismiss_json: serde_json::Value = serde_json::from_slice(&dismiss_bytes).unwrap();
    assert_eq!(dismiss_json["resolution"], "dismissed");
    assert_eq!(dismiss_json["summary"]["dismissed_groups"], 1);
}

#[tokio::test]
async fn test_merge_immich_duplicates_partial_hold_manual_merge_toctou_and_device_id_remap() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use mybox_immich_sync::web::build_router;
    use std::io::Cursor;
    use tower::ServiceExt;
    use wiremock::matchers::body_json;

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_scene(w: u32, h: u32, flip_colors: bool) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if flip_colors {
                    if fx < 0.5 {
                        (20, 210, 180)
                    } else {
                        (230, 180, 30)
                    }
                } else if fy < 0.4 {
                    (40, (110.0 + fy * 140.0) as u8, 220)
                } else if fx < 0.5 {
                    (205, 65, 50)
                } else {
                    (45, 170, 75)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    let scene_a = make_scene(160, 120, false);
    let scene_b = make_scene(160, 120, true);
    let scene_a_png = encode(&scene_a, ImageFormat::Png);
    let scene_a_jpg = encode(&scene_a, ImageFormat::Jpeg);
    let scene_b_png = encode(&scene_b, ImageFormat::Png);

    let mock_server = MockServer::start().await;

    // 3-asset group:
    // - `win-10mp-jpg` (10.0MP JPG, winner because `held-12mp` is video/different visual? Actually use 12MP held-back image!)
    // Wait: if `held-12mp` is 12MP offline=false it would be winner; make `win-main` 12MP JPG, `lose-ok` 11.8MP HEIC (verified, external device_id),
    // and `lose-held` 10MP different photo (held back!).
    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-partial-3",
                "assets": [
                    {
                        "id": "win-main",
                        "originalFileName": "IMG_800.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 3000000 }
                    },
                    {
                        "id": "lose-ok",
                        "deviceId": "ios-mobile-app",
                        "deviceAssetId": "mybox_unrelated_res",
                        "originalFileName": "IMG_800.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "lose-held",
                        "originalFileName": "IMG_800_other.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 3000, "exifImageHeight": 2250, "fileSizeInByte": 1500000 }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    for (aid, ct, bytes) in [
        ("win-main", "image/png", scene_a_png),
        ("lose-ok", "image/jpeg", scene_a_jpg),
        ("lose-held", "image/png", scene_b_png),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(bytes, ct))
            .mount(&mock_server)
            .await;
    }

    // Auto-merge must ONLY trash `lose-ok` (holding `lose-held` back!)
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({ "ids": ["lose-ok"], "force": false })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    // Seed an unrelated local DB record whose resource_id happens to match mobile-app's deviceAssetId
    db.upsert_files(&[FileUpsert {
        source_type: "mybox".to_string(),
        resource_id: "mybox_unrelated_res".to_string(),
        name: "OTHER.jpg".to_string(),
        parent_path: "/".to_string(),
        size: 1000,
        created_time: "2024-01-01T00:00:00Z".to_string(),
        modified_time: "2024-01-01T00:00:00Z".to_string(),
        target_type: "immich".to_string(),
        sha1_hash: Some("unrelated_sha1".to_string()),
    }])
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "mybox_unrelated_res",
        "unrelated_sha1",
        "asset-unrelated-999",
        "created",
    )
    .await
    .unwrap();

    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("dup_partial.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 1,
        ..AppConfig::default()
    };
    let state = AppState::new(db.clone(), cfg.clone());

    let merged = run_merge_immich_duplicates(state.clone(), cfg, false)
        .await
        .unwrap();
    assert_eq!(merged, 1);

    // 1. Verify external device_id (`ios-mobile-app`) did NOT clobber unrelated local DB record
    let unrelated = db
        .get_uploaded_files_for_delete("mybox", 100)
        .await
        .unwrap()
        .into_iter()
        .find(|f| f.resource_id == "mybox_unrelated_res")
        .unwrap();
    assert_eq!(
        unrelated.remote_target_id.as_deref(),
        Some("asset-unrelated-999"),
        "external mobile deviceAssetId must not remap unrelated local DB rows"
    );

    // 2. Report marks partial hold as `partially_merged` (still actionable!) with per-loser `trashed` flags
    let app = build_router(state.clone());
    let rep_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/duplicate-merge/report")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let rep_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(rep_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let entry = &rep_json["report"]["entries"][0];
    assert_eq!(entry["verdict"], "partial_hold");
    assert_eq!(entry["resolution"], "partially_merged");
    assert_eq!(entry["losers"].as_array().unwrap().len(), 2);

    // 3. Manual merge TOCTOU check rejects when expected_loser_ids does not match current Immich state
    // (mock_server still returns both lose-ok + lose-held, whereas client passes only ["lose-held"])
    let toctou_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/duplicate-merge/action")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "duplicate_id": "dup-partial-3",
                        "action": "merge",
                        "expected_winner_id": "win-main",
                        "expected_loser_ids": ["lose-held"]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(toctou_resp.status(), StatusCode::BAD_GATEWAY);
    let toctou_body = String::from_utf8(
        axum::body::to_bytes(toctou_resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        toctou_body.contains("구성 자산이 변경되어"),
        "expected TOCTOU mismatch rejection, got: {}",
        toctou_body
    );

    // 4. Manual merge succeeds when expected_winner_id + expected_loser_ids match live Immich group
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(
            json!({ "ids": ["lose-ok", "lose-held"], "force": false }),
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let ok_merge_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/duplicate-merge/action")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "duplicate_id": "dup-partial-3",
                        "action": "merge",
                        "expected_winner_id": "win-main",
                        "expected_loser_ids": ["lose-ok", "lose-held"]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_merge_resp.status(), StatusCode::OK);
    let ok_merge_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(ok_merge_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ok_merge_json["resolution"], "merged");
    assert_eq!(ok_merge_json["summary"]["merged_groups"], 1);
}

#[tokio::test]
async fn test_immich_inspect_exists_batch_separates_trashed_from_present_on_bulk_reject() {
    use mybox_immich_sync::db::FileRecord;
    use mybox_immich_sync::limiter::RateLimiter;
    use mybox_immich_sync::targets::immich::ImmichTarget;
    use mybox_immich_sync::targets::{TargetProvider, VerifyStatus};

    let mock_server = MockServer::start().await;

    // Immich bulk-upload-check returns "reject" for BOTH active and trashed assets
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "res_active", "action": "reject", "assetId": "asset-active-1" },
                { "id": "res_trashed", "action": "reject", "assetId": "asset-trashed-2" }
            ]
        })))
        .mount(&mock_server)
        .await;

    // Immich search/metadata (trashed assets) reports asset-trashed-2 as trashed
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "asset-trashed-2",
                        "originalFileName": "trashed.jpg",
                        "isTrashed": true,
                        "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    let target = ImmichTarget::new(
        mock_server.uri(),
        "api-key".to_string(),
        RateLimiter::new(100.0, 1),
    );

    let make_rec = |res_id: &str, sha1: &str| FileRecord {
        source_type: "takeout".to_string(),
        resource_id: res_id.to_string(),
        name: format!("{}.jpg", res_id),
        parent_path: "/".to_string(),
        size: 100,
        created_time: "2025-01-01T00:00:00Z".to_string(),
        modified_time: "2025-01-01T00:00:00Z".to_string(),
        target_type: "immich".to_string(),
        sha1_hash: Some(sha1.to_string()),
        remote_target_id: None,
        sync_result: Some("created".to_string()),
        status: "UPLOADED".to_string(),
        retry_count: 0,
        error_msg: None,
        updated_at: "2025-01-01T00:00:00Z".to_string(),
    };

    let files = vec![
        make_rec("res_active", "1111111111111111111111111111111111111111"),
        make_rec("res_trashed", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    ];

    let map = target.inspect_exists_batch(&files).await;
    assert!(matches!(
        map.get("res_active"),
        Some(VerifyStatus::Present { .. })
    ));
    assert_eq!(map.get("res_trashed"), Some(&VerifyStatus::TrashedOnTarget));
}

#[tokio::test]
async fn test_takeout_reconcile_winner_skip_trash_warn_restore_album_dedup_and_missing_upload() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::takeout_reconcile::run_takeout_reconcile;
    use mybox_immich_sync::web::build_router;
    use sha1::{Digest, Sha1};
    use std::fs::File;
    use std::io::Write;
    use tower::ServiceExt;
    use wiremock::matchers::body_json;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("reconcile.db");
    let tmp_dir = temp_dir.path().join("tmp");
    let takeout_dir = temp_dir.path().join("takeout");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let active_bytes = b"active_photo_bytes_111";
    let winner_loser_bytes = b"merged_loser_jpg_bytes_222";
    let trashed_bytes = b"trashed_photo_bytes_333";
    let missing_bytes = b"missing_photo_bytes_444";

    let sha_trashed = hex::encode(Sha1::digest(trashed_bytes));

    // Build a Takeout ZIP with:
    // 1. active.jpg (in both year folder AND album folder -> must dedup album copy!)
    // 2. merged_loser.jpg (original SHA-1 not in Immich, but DB points to alive winner asset -> must SKIP!)
    // 3. trashed.jpg (SHA-1 in Immich Trash -> must WARN & NOT auto-restore/re-upload!)
    // 4. missing.jpg + sidecar with GPS/description/favorited -> truly missing -> upload in Step 2!
    // 5. Google Photos/휴지통/ignored.jpg -> must skip as trash folder
    // 6. Drive/config.json -> preserved as Nextcloud file (missing -> uploaded to Nextcloud in Step 2!)
    let zip_path = takeout_dir.join("takeout-20261128-001.zip");
    {
        let f = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(f);
        let opts = SimpleFileOptions::default();

        zip.start_file("Takeout/Google 포토/Photos from 2024/active.jpg", opts)
            .unwrap();
        zip.write_all(active_bytes).unwrap();
        // Exact album duplicate of active.jpg
        zip.start_file("Takeout/Google 포토/제주여행/active.jpg", opts)
            .unwrap();
        zip.write_all(active_bytes).unwrap();

        zip.start_file(
            "Takeout/Google 포토/Photos from 2024/merged_loser.jpg",
            opts,
        )
        .unwrap();
        zip.write_all(winner_loser_bytes).unwrap();

        zip.start_file("Takeout/Google 포토/Photos from 2024/trashed.jpg", opts)
            .unwrap();
        zip.write_all(trashed_bytes).unwrap();

        zip.start_file("Takeout/Google 포토/Photos from 2024/missing.jpg", opts)
            .unwrap();
        zip.write_all(missing_bytes).unwrap();
        zip.start_file(
            "Takeout/Google 포토/Photos from 2024/missing.jpg.supplemental-metadata.json",
            opts,
        )
        .unwrap();
        zip.write_all(
            r#"{"title":"missing.jpg","description":"복구 사진","favorited":true,"photoTakenTime":{"timestamp":"1735689600"},"geoData":{"latitude":37.5665,"longitude":126.9780}}"#.as_bytes(),
        )
        .unwrap();

        zip.start_file("Takeout/Google 포토/휴지통/ignored.jpg", opts)
            .unwrap();
        zip.write_all(b"trash_folder_bytes").unwrap();

        zip.start_file("Takeout/드라이브/개발/config.json", opts)
            .unwrap();
        zip.write_all(br#"{"ok":true}"#).unwrap();

        zip.finish().unwrap();
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    // Seed prior DB state (all marked DELETED from previous run!)
    // merged_loser.jpg was remapped to winner `asset-heic-winner`
    db.upsert_files(&[FileUpsert {
        source_type: "takeout".to_string(),
        resource_id: "Takeout/Google 포토/Photos from 2024/merged_loser.jpg".to_string(),
        name: "merged_loser.jpg".to_string(),
        parent_path: "/Photos from 2024".to_string(),
        size: winner_loser_bytes.len() as i64,
        created_time: "2024-05-01T00:00:00Z".to_string(),
        modified_time: "2024-05-01T00:00:00Z".to_string(),
        target_type: "immich".to_string(),
        sha1_hash: Some("winner_heic_sha1".to_string()),
    }])
    .await
    .unwrap();
    db.mark_file_uploaded(
        "takeout",
        "Takeout/Google 포토/Photos from 2024/merged_loser.jpg",
        "winner_heic_sha1",
        "asset-heic-winner",
        "duplicate",
    )
    .await
    .unwrap();
    db.mark_file_deleted(
        "takeout",
        "Takeout/Google 포토/Photos from 2024/merged_loser.jpg",
    )
    .await
    .unwrap();

    // Mock Immich trashed index: trashed.jpg is in Immich Trash
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "asset-in-trash-3",
                        "originalFileName": "trashed.jpg",
                        "isTrashed": true,
                        "checksum": sha_trashed
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // Mock Immich bulk-upload-check: active -> reject, trashed -> reject, merged_loser -> accept, missing -> accept
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "id": "Takeout/Google 포토/Photos from 2024/active.jpg", "action": "reject", "assetId": "asset-active-1" },
                { "id": "Takeout/Google 포토/Photos from 2024/trashed.jpg", "action": "reject", "assetId": "asset-in-trash-3" },
                { "id": "Takeout/Google 포토/Photos from 2024/merged_loser.jpg", "action": "accept" },
                { "id": "Takeout/Google 포토/Photos from 2024/missing.jpg", "action": "accept" }
            ]
        })))
        .mount(&mock_server)
        .await;

    // Mock GET /api/assets/asset-heic-winner -> alive (!isTrashed)
    Mock::given(method("GET"))
        .and(path("/api/assets/asset-heic-winner"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "asset-heic-winner",
            "isTrashed": false
        })))
        .mount(&mock_server)
        .await;

    // Mock Nextcloud PROPFIND (missing) + MKCOL + PUT for config.json
    Mock::given(method("PROPFIND"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;
    Mock::given(method("MKCOL"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/GoogleDrive/%EA%B0%9C%EB%B0%9C/config.json",
        ))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Mock Immich upload for missing.jpg ONLY (expect exactly 1 upload!)
    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "asset-missing-restored-4",
            "status": "created"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Mock GET detail (no EXIF GPS/desc yet) + PUT metadata for sidecar GPS/desc/favorite
    Mock::given(method("GET"))
        .and(path("/api/assets/asset-missing-restored-4"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "asset-missing-restored-4",
            "originalFileName": "missing.jpg",
            "isFavorite": false,
            "isTrashed": false,
            "exifInfo": {}
        })))
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/assets"))
        .and(body_json(json!({
            "ids": ["asset-missing-restored-4"],
            "isFavorite": true,
            "latitude": 37.5665,
            "longitude": 126.978,
            "description": "복구 사진"
        })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Mock single trash restore endpoint for asset-in-trash-3
    Mock::given(method("POST"))
        .and(path("/api/trash/restore/assets"))
        .and(body_json(json!({ "ids": ["asset-in-trash-3"] })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        enable_nextcloud: true,
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpw".to_string(),
        nextcloud_base_dir: "/".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 1,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    // Step 1: Dry-Run
    let missing_count = run_takeout_reconcile(state.clone(), cfg.clone(), true)
        .await
        .unwrap();
    assert_eq!(missing_count, 2, "1 missing Immich + 1 missing Nextcloud");

    let rep = state
        .takeout_reconcile_report
        .read()
        .await
        .clone()
        .expect("reconcile report must be saved");
    assert_eq!(rep.summary.deduped_album_copies, 1);
    assert_eq!(rep.summary.skipped_trash_folder, 1);
    assert_eq!(rep.summary.already_in_immich, 1);
    assert_eq!(rep.summary.covered_by_merged_winner, 1);
    assert_eq!(rep.summary.in_immich_trash, 1);
    assert_eq!(rep.summary.missing_immich, 1);
    assert_eq!(rep.summary.missing_nextcloud, 1);
    assert!(zip_path.exists(), "Dry-run must preserve ZIP");

    // Step 2: Execute missing-only upload (reuses saved report without re-hashing!)
    let uploaded = run_takeout_reconcile(state.clone(), cfg.clone(), false)
        .await
        .unwrap();
    assert_eq!(uploaded, 2);
    assert!(zip_path.exists(), "Reconcile must preserve ZIP");

    let rep_after = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert_eq!(rep_after.summary.uploaded_immich, 1);
    assert_eq!(rep_after.summary.uploaded_nextcloud, 1);
    assert_eq!(rep_after.summary.missing_immich, 0);
    assert_eq!(rep_after.summary.missing_nextcloud, 0);
    assert_eq!(rep_after.summary.in_immich_trash, 1);

    // Step 3: Single-click restore of `asset-in-trash-3` via POST /api/takeout/reconcile-restore
    let app = build_router(state.clone());
    let restore_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/takeout/reconcile-restore")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "asset_id": "asset-in-trash-3" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(restore_resp.status(), StatusCode::OK);
    let restore_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(restore_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(restore_json["restored_entries"], 1);
    assert_eq!(restore_json["summary"]["restored_from_trash"], 1);
    assert_eq!(restore_json["summary"]["in_immich_trash"], 0);
}

#[tokio::test]
async fn test_takeout_reconcile_edge_cases_incomplete_cache_winner_error_and_retry() {
    use mybox_immich_sync::db::FileUpsert;
    use mybox_immich_sync::limiter::RateLimiter;
    use mybox_immich_sync::sources::SidecarAssetMetadata;
    use mybox_immich_sync::takeout_reconcile::{
        run_takeout_reconcile, run_takeout_reconcile_with_limit, TakeoutReconcileResolution,
        TakeoutReconcileVerdict,
    };
    use mybox_immich_sync::targets::immich::ImmichTarget;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("reconcile_edge.db");
    let tmp_dir = temp_dir.path().join("tmp");
    let takeout_dir = temp_dir.path().join("takeout");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let zip_path = takeout_dir.join("takeout-edge-001.zip");
    {
        let file = std::fs::File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let opts = SimpleFileOptions::default();

        zip.start_file("Takeout/Google 포토/Photos from 2024/loser_err.jpg", opts)
            .unwrap();
        zip.write_all(b"loser_winner_503_bytes").unwrap();

        zip.start_file("Takeout/Google 포토/Photos from 2024/retry_me.jpg", opts)
            .unwrap();
        zip.write_all(b"retry_upload_bytes").unwrap();

        zip.finish().unwrap();
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    db.upsert_files(&[FileUpsert {
        source_type: "takeout".to_string(),
        resource_id: "Takeout/Google 포토/Photos from 2024/loser_err.jpg".to_string(),
        name: "loser_err.jpg".to_string(),
        parent_path: "/Photos from 2024".to_string(),
        size: 22,
        created_time: "2024-05-01T00:00:00Z".to_string(),
        modified_time: "2024-05-01T00:00:00Z".to_string(),
        target_type: "immich".to_string(),
        sha1_hash: Some("winner_503_sha1".to_string()),
    }])
    .await
    .unwrap();
    db.mark_file_uploaded(
        "takeout",
        "Takeout/Google 포토/Photos from 2024/loser_err.jpg",
        "winner_503_sha1",
        "asset-winner-503",
        "duplicate",
    )
    .await
    .unwrap();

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
            "results": [
                { "id": "Takeout/Google 포토/Photos from 2024/loser_err.jpg", "action": "accept" },
                { "id": "Takeout/Google 포토/Photos from 2024/retry_me.jpg", "action": "accept" }
            ]
        })))
        .mount(&mock_server)
        .await;

    // Winner status returns 503 -> must be classified as Failed (NOT MissingImmich!)
    Mock::given(method("GET"))
        .and(path("/api/assets/asset-winner-503"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock_server)
        .await;

    // First POST /api/assets fails with 400 (non-retryable), second succeeds with 201!
    let upload_attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&upload_attempts);
    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(move |_req: &wiremock::Request| {
            let n = attempts_clone.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                ResponseTemplate::new(400).set_body_string("simulated transient failure")
            } else {
                ResponseTemplate::new(201).set_body_json(json!({
                    "id": "asset-retry-ok",
                    "status": "created"
                }))
            }
        })
        .mount(&mock_server)
        .await;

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
    let state = AppState::new(db, cfg.clone());

    // 1. Limited Dry-Run (limit = 1) must set `is_complete = false`
    let _ = run_takeout_reconcile_with_limit(state.clone(), cfg.clone(), true, Some(1))
        .await
        .unwrap();
    let limited_rep = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert!(
        !limited_rep.is_complete,
        "Limited dry-run report must not be marked complete"
    );

    // 2. Full Step 2 must NOT reuse the incomplete limited report; it scans both files,
    //    classifies `loser_err.jpg` as Failed (winner 503), and tries uploading ONLY `retry_me.jpg` (which fails on attempt 1)
    let uploaded_first = run_takeout_reconcile(state.clone(), cfg.clone(), false)
        .await
        .unwrap();
    assert_eq!(uploaded_first, 0);
    assert_eq!(upload_attempts.load(Ordering::SeqCst), 1);

    let rep_after_fail = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert!(rep_after_fail.is_complete);
    assert_eq!(rep_after_fail.summary.missing_immich, 1);
    assert_eq!(
        rep_after_fail.summary.failed, 2,
        "1 winner-503 failure + 1 upload failure"
    );
    let loser_entry = rep_after_fail
        .entries
        .iter()
        .find(|e| e.name == "loser_err.jpg")
        .unwrap();
    assert_eq!(loser_entry.verdict, TakeoutReconcileVerdict::Failed);
    let retry_entry = rep_after_fail
        .entries
        .iter()
        .find(|e| e.name == "retry_me.jpg")
        .unwrap();
    assert_eq!(retry_entry.verdict, TakeoutReconcileVerdict::MissingImmich);
    assert_eq!(retry_entry.resolution, TakeoutReconcileResolution::Failed);

    // 3. Re-running Step 2 reuses the complete report and retries the previously Failed missing entry!
    let uploaded_retry = run_takeout_reconcile(state.clone(), cfg.clone(), false)
        .await
        .unwrap();
    assert_eq!(uploaded_retry, 1);
    assert_eq!(upload_attempts.load(Ordering::SeqCst), 2);

    let rep_after_retry = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert_eq!(rep_after_retry.summary.uploaded_immich, 1);
    assert_eq!(rep_after_retry.summary.missing_immich, 0);
    assert_eq!(
        rep_after_retry.summary.failed, 1,
        "Retry success must decrement upload failure while keeping winner-503 failure"
    );

    // 4. `apply_sidecar_metadata_if_missing` must NOT PUT when `get_asset_detail` fails (503)
    let immich = ImmichTarget::new(
        mock_server.uri(),
        "test-key".to_string(),
        RateLimiter::new(200.0, 0),
    );
    let meta = SidecarAssetMetadata {
        latitude: Some(37.5),
        longitude: Some(127.0),
        description: Some("should not overwrite".to_string()),
        is_favorite: Some(true),
    };
    let err_res = immich
        .apply_sidecar_metadata_if_missing("asset-winner-503", &meta)
        .await;
    assert!(
        err_res.is_err(),
        "Transient get_asset_detail failure must propagate error instead of overwriting metadata"
    );
}

#[tokio::test]
async fn test_strict_burst_guard_and_second_pass_high_res_preview_in_merge_and_trash_audit() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use mybox_immich_sync::trash_audit::{run_audit_immich_trash_with_limit, TrashAuditVerdict};
    use std::io::Cursor;
    use wiremock::matchers::body_partial_json;

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_base_scene(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (40, (110.0 + fy * 140.0) as u8, 220)
                } else if fx < 0.5 {
                    (200, 65, 50)
                } else {
                    (45, 165, 70)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    // Identical low-res thumbnails (160x120), but high-res preview (320x240) has a localized pose/expression diff
    let thumb_same = encode(&make_base_scene(160, 120), ImageFormat::Png);
    let preview_base = make_base_scene(320, 240);
    let mut preview_micro_diff = preview_base.clone();
    for y in 108..124 {
        for x in 148..164 {
            preview_micro_diff.put_pixel(x, y, Rgb([245, 240, 230]));
        }
    }
    let preview_a_png = encode(&preview_base, ImageFormat::Png);
    let preview_b_diff_png = encode(&preview_micro_diff, ImageFormat::Png);

    let mock_server = MockServer::start().await;

    // 1. Duplicate Smart-Merge (#3):
    //    - Group 1 (`dup-burst-seq`): identical 250px thumbs, no `size=preview` (404 -> PreviewUnavailable), sequential IMG_5001 vs IMG_5002 -> HELD BACK (fail-closed)
    //    - Group 2 (`dup-hires-diff`): identical low-res thumbnail, but micro-diff in size=preview -> HELD BACK by 2nd-pass preview
    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-burst-seq",
                "assets": [
                    {
                        "id": "seq-win",
                        "originalFileName": "IMG_5001.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-06-01T10:00:00Z" }
                    },
                    {
                        "id": "seq-lose",
                        "originalFileName": "IMG_5002.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1900000, "dateTimeOriginal": "2025-06-01T10:00:00Z" }
                    }
                ]
            },
            {
                "duplicateId": "dup-hires-diff",
                "assets": [
                    {
                        "id": "hi-win",
                        "originalFileName": "IMG_6000.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-06-02T10:00:00Z" }
                    },
                    {
                        "id": "hi-lose",
                        "originalFileName": "IMG_6000.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1800000, "dateTimeOriginal": "2025-06-02T10:00:00Z" }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    for aid in ["seq-win", "seq-lose", "hi-win", "hi-lose"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(thumb_same.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/assets/hi-win/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_a_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/hi-lose/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(preview_b_diff_png.clone(), "image/png"),
        )
        .mount(&mock_server)
        .await;

    // Neither group should be auto-trashed!
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("strict_guard.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 1,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let merged = run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
        .await
        .unwrap();
    assert_eq!(
        merged, 0,
        "both burst-sequential and high-res preview mismatch groups must be held back"
    );

    let merge_report = state.duplicate_merge_report.read().await.clone().unwrap();
    assert_eq!(merge_report.summary.held_back_groups, 2);
    let seq_entry = merge_report
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-burst-seq")
        .unwrap();
    assert!(seq_entry.reason.contains("연속 촬영(연사) 의심"));
    let hi_entry = merge_report
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-hires-diff")
        .unwrap();
    assert!(hi_entry.reason.contains("고해상도 프리뷰 정밀 비교 보류"));

    // 2. Trash Reverse-Audit (#5):
    //    - `t-burst-time`: same thumbnail, 5s capture-time diff -> NeedsReview
    //    - `t-hires-diff`: same thumbnail & name, subtle micro-diff in size=preview -> downgraded to NeedsReview
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(400))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "t-burst-time",
                        "originalFileName": "media_0.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-burst",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000, "dateTimeOriginal": "2025-07-01T10:00:05Z" }
                    },
                    {
                        "id": "t-hires-diff",
                        "originalFileName": "IMG_7777.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-hires",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000, "dateTimeOriginal": "2025-07-02T10:00:00Z" }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE",
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "a-burst-time",
                        "originalFileName": "media_0.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-burst",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1600000, "dateTimeOriginal": "2025-07-01T10:00:00Z" }
                    },
                    {
                        "id": "a-hires-diff",
                        "originalFileName": "IMG_7777.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-hires",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1800000, "dateTimeOriginal": "2025-07-02T10:00:00Z" }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    for aid in [
        "t-burst-time",
        "a-burst-time",
        "t-hires-diff",
        "a-hires-diff",
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(thumb_same.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/assets/t-hires-diff/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_b_diff_png, "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-hires-diff/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_a_png, "image/png"))
        .mount(&mock_server)
        .await;

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, true, None)
        .await
        .unwrap();
    assert_eq!(
        safe_found, 0,
        "neither burst-timestamp nor preview-diff trashed photo should be classified SafeDuplicate"
    );

    let audit_report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(audit_report.summary.needs_review, 2);
    let e_burst = audit_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-burst-time")
        .unwrap();
    assert_eq!(e_burst.verdict, TrashAuditVerdict::NeedsReview);
    assert!(e_burst.reason.contains("촬영시각 5초 차이"));
    let e_hi = audit_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-hires-diff")
        .unwrap();
    assert_eq!(e_hi.verdict, TrashAuditVerdict::NeedsReview);
    assert!(e_hi
        .reason
        .contains("고해상도 프리뷰 정밀 비교에서 미세 차이 감지"));
}

#[tokio::test]
async fn test_preview_transient_500_fails_closed_positive_preview_passes_and_legacy_report_rescans()
{
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use mybox_immich_sync::trash_audit::{
        run_audit_immich_trash_with_limit, TrashAuditAssetSummary, TrashAuditEntry,
        TrashAuditReport, TrashAuditResolution, TrashAuditSummary, TrashAuditVerdict,
        TRASH_AUDIT_POLICY_VERSION,
    };
    use std::io::Cursor;
    use wiremock::matchers::{body_json, body_partial_json, query_param};

    fn encode(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_scene(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (40, (110.0 + fy * 140.0) as u8, 220)
                } else if fx < 0.5 {
                    (200, 65, 50)
                } else {
                    (45, 165, 70)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    let thumb_png = encode(&make_scene(160, 120), ImageFormat::Png);
    let preview_png = encode(&make_scene(320, 240), ImageFormat::Png);
    let preview_jpg = encode(&make_scene(320, 240), ImageFormat::Jpeg);

    let mock_server = MockServer::start().await;

    // 1. Step #3:
    //    - `dup-ok-hi`: passes both thumbnail & high-res preview -> auto-merged!
    //    - `dup-500-hi`: passes thumbnail, preview returns HTTP 500 -> Fail-Closed (HELD BACK)!
    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-ok-hi",
                "assets": [
                    {
                        "id": "ok-win",
                        "originalFileName": "IMG_8100.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "ok-lose",
                        "originalFileName": "IMG_8100.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-500-hi",
                "assets": [
                    {
                        "id": "err-win",
                        "originalFileName": "IMG_8200.heic",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "err-lose",
                        "originalFileName": "IMG_8200.jpg",
                        "type": "IMAGE",
                        "isTrashed": false,
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    for aid in ["ok-win", "ok-lose", "err-win", "err-lose"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(thumb_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/assets/ok-win/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/ok-lose/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_jpg.clone(), "image/jpeg"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/err-win/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/err-lose/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_jpg.clone(), "image/jpeg"))
        .mount(&mock_server)
        .await;

    // Only `ok-lose` is trashed; `err-lose` must be Fail-Closed held back!
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({ "ids": ["ok-lose"], "force": false })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("fail_closed.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let merged = run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
        .await
        .unwrap();
    assert_eq!(merged, 1);

    let merge_rep = state.duplicate_merge_report.read().await.clone().unwrap();
    let ok_entry = merge_rep
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-ok-hi")
        .unwrap();
    assert!(ok_entry.losers[0].reason.contains("고해상도 프리뷰"));
    assert!(ok_entry.losers[0].p98_luma_diff.is_some());

    let err_entry = merge_rep
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-500-hi")
        .unwrap();
    assert!(!err_entry.losers[0].verified);
    assert!(err_entry.reason.contains("Fail-Closed"));

    // 2. Step #5: Seed a legacy pre-upgrade report (policy_version = 0) with a stale SafeDuplicate.
    //    Execute mode MUST NOT reuse it; it must run a fresh scan where `t-500` fails closed (NeedsReview)
    //    and `t-ok` passes high-res preview (SafeDuplicate -> deleted).
    let mut legacy_report = TrashAuditReport {
        generated_at: "2026-11-01T00:00:00Z".to_string(),
        immich_url: cfg.immich_url.clone(),
        policy_version: 0,
        summary: TrashAuditSummary::default(),
        entries: vec![TrashAuditEntry {
            trashed: TrashAuditAssetSummary {
                id: "stale-burst-id".to_string(),
                original_file_name: "IMG_0001.jpg".to_string(),
                media_kind: "IMAGE".to_string(),
                width: Some(1000),
                height: Some(1000),
                file_size: Some(100_000),
                capture_time: None,
                duration_secs: None,
                live_photo_video_id: None,
                duplicate_id: None,
            },
            matched: Some(TrashAuditAssetSummary {
                id: "stale-match-id".to_string(),
                original_file_name: "IMG_0002.jpg".to_string(),
                media_kind: "IMAGE".to_string(),
                width: Some(1000),
                height: Some(1000),
                file_size: Some(100_000),
                capture_time: None,
                duration_secs: None,
                live_photo_video_id: None,
                duplicate_id: None,
            }),
            verdict: TrashAuditVerdict::SafeDuplicate,
            resolution: TrashAuditResolution::Pending,
            match_source: Some("duplicate_id".to_string()),
            dhash_distance: Some(5),
            similarity_score: Some(0.965),
            chroma_mae: Some(0.01),
            max_patch_mae: Some(0.05),
            p98_luma_diff: None,
            aspect_ratio_diff: Some(0.0),
            reason: "stale pre-upgrade verdict".to_string(),
        }],
    };
    legacy_report.recompute_summary();
    *state.trash_audit_report.write().await = Some(legacy_report);

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(
            json!({ "withDeleted": true, "visibility": "archive" }),
        ))
        .respond_with(ResponseTemplate::new(400))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "t-ok",
                        "originalFileName": "IMG_9100.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-ok",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    },
                    {
                        "id": "t-500",
                        "originalFileName": "IMG_9200.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-500",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(
            json!({ "isTrashed": false, "type": "IMAGE", "visibility": "archive" }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "type": "IMAGE" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "a-ok",
                        "originalFileName": "IMG_9100.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-ok",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "a-500",
                        "originalFileName": "IMG_9200.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-t-500",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    for aid in ["t-ok", "a-ok", "t-500", "a-500"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(thumb_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/assets/t-ok/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_jpg, "image/jpeg"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-ok/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/t-500/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-500/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(preview_png, "image/png"))
        .mount(&mock_server)
        .await;

    // Reverify endpoints for fresh-scanned `t-ok` -> `a-ok`
    Mock::given(method("GET"))
        .and(path("/api/assets/t-ok"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "id": "t-ok", "isTrashed": true })),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-ok"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "id": "a-ok", "isTrashed": false })),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({ "ids": ["t-ok"], "force": true })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let deleted = run_audit_immich_trash_with_limit(state.clone(), cfg, false, None)
        .await
        .unwrap();
    assert_eq!(
        deleted, 1,
        "legacy report must rescan; only t-ok passes high-res preview"
    );

    let fresh_rep = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(fresh_rep.policy_version, TRASH_AUDIT_POLICY_VERSION);
    let e_ok = fresh_rep
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-ok")
        .unwrap();
    assert_eq!(e_ok.verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(e_ok.reason.contains("고해상도 프리뷰 정밀 검증 통과"));
    assert!(e_ok.p98_luma_diff.is_some());

    let e_500 = fresh_rep
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-500")
        .unwrap();
    assert_eq!(e_500.verdict, TrashAuditVerdict::NeedsReview);
    assert!(e_500.reason.contains("Fail-Closed"));
}

#[tokio::test]
async fn test_logging_pipeline_separation_redaction_hydration_and_job_run_guard() {
    use mybox_immich_sync::state::{
        redact_sensitive_urls, EventKind, JobRunStatus, LogLevel, MAX_RECENT_LOGS,
    };
    use std::sync::atomic::Ordering;

    // 1. Constants, enum helpers, and URL redaction edge cases
    assert_eq!(MAX_RECENT_LOGS, 200);
    assert_eq!(LogLevel::Info.as_str(), "info");
    assert_eq!(LogLevel::Warn.as_str(), "warn");
    assert_eq!(LogLevel::Error.as_str(), "error");
    assert_eq!(LogLevel::Info.as_upper(), "INFO");
    assert_eq!(LogLevel::Warn.as_upper(), "WARN");
    assert_eq!(LogLevel::Error.as_upper(), "ERROR");
    assert_eq!(LogLevel::from_str_lossy("warn"), LogLevel::Warn);
    assert_eq!(LogLevel::from_str_lossy("ERROR"), LogLevel::Error);
    assert_eq!(LogLevel::from_str_lossy("unknown"), LogLevel::Info);
    assert_eq!(JobRunStatus::Completed.as_str(), "completed");
    assert_eq!(JobRunStatus::Stopped.as_str(), "stopped");
    assert_eq!(JobRunStatus::Failed.as_str(), "failed");
    assert_eq!(JobRunStatus::Interrupted.as_str(), "interrupted");

    assert_eq!(
        redact_sensitive_urls(
            "다운로드 https://takeout.google.com/dl/archive.zip?token=secret&sig=xyz123 완료"
        ),
        "다운로드 https://takeout.google.com/dl/archive.zip?*** 완료"
    );
    assert_eq!(
        redact_sensitive_urls(
            "(http://a.b/c?k=1), [https://d.e/f?k=2], \"https://g.h/i?k=3\", 'http://j.k/l?k=4', <https://m.n/o?k=5>"
        ),
        "(http://a.b/c?***), [https://d.e/f?***], \"https://g.h/i?***\", 'http://j.k/l?***', <https://m.n/o?***>"
    );
    assert_eq!(
        redact_sensitive_urls("https://immich.local/api/assets — 정말 삭제할까요? 확인"),
        "https://immich.local/api/assets — 정말 삭제할까요? 확인"
    );

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test_state_logging.db");
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        ..AppConfig::default()
    };

    let db = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state = AppState::new(db, cfg.clone());
    let mut rx = state.event_tx.subscribe();

    // 2. Active run + progress/log separation + run_id isolation
    let guard1 = state.start_job_run("web", "sync", "mybox", false).await;
    let rid1 = state.active_run_id.load(Ordering::SeqCst);
    assert!(rid1 > 0);

    state
        .emit_progress_throttled("mybox", JobState::Syncing, Some("tick.jpg".into()), || {
            "진행 틱 1/10".to_string()
        })
        .await;

    let progress_ev = rx.try_recv().expect("SSE must receive progress event");
    assert_eq!(progress_ev.kind, EventKind::Progress);
    assert_eq!(progress_ev.level, LogLevel::Info);
    assert_eq!(progress_ev.id, None);
    assert_eq!(progress_ev.run_id, Some(rid1));
    assert_eq!(progress_ev.current_file.as_deref(), Some("tick.jpg"));
    assert_eq!(state.current_file.read().await.as_deref(), Some("tick.jpg"));
    assert!(
        state.recent_logs.read().await.is_empty(),
        "emit_progress_throttled must NOT push to recent_logs"
    );
    assert!(
        state
            .db
            .get_event_logs(None, None, None, 50)
            .await
            .unwrap()
            .is_empty(),
        "emit_progress_throttled must NOT write to SQLite event_logs"
    );

    state
        .emit_event(
            "mybox",
            JobState::Syncing,
            Some("photo.jpg".into()),
            "URL https://dl.example.com/photo.jpg?auth=secret_token 업로드 시작",
        )
        .await;
    state
        .emit_warn("mybox", JobState::Syncing, None, "재시도 경고 발생")
        .await;
    state
        .emit_error("mybox", JobState::Syncing, None, "업로드 오류 발생")
        .await;

    // Detached and system logs must stay isolated (run_id = None, no error_count bump)
    state
        .emit_detached_log(
            LogLevel::Error,
            "mybox",
            JobState::Syncing,
            None,
            "단발 액션 오류",
        )
        .await;
    state
        .emit_event("system", JobState::Syncing, None, "시스템 설정 변경")
        .await;

    assert_eq!(
        state.active_run_errors.load(Ordering::SeqCst),
        1,
        "only attached run error must increment active_run_errors"
    );

    let ev_info = rx.try_recv().unwrap();
    assert_eq!(ev_info.kind, EventKind::Log);
    assert_eq!(ev_info.level, LogLevel::Info);
    assert!(ev_info.id.is_some());
    assert_eq!(ev_info.run_id, Some(rid1));
    assert!(ev_info
        .message
        .contains("https://dl.example.com/photo.jpg?***"));
    assert!(!ev_info.message.contains("secret_token"));

    let ev_warn = rx.try_recv().unwrap();
    assert_eq!(ev_warn.level, LogLevel::Warn);
    assert_eq!(ev_warn.run_id, Some(rid1));

    let ev_err = rx.try_recv().unwrap();
    assert_eq!(ev_err.level, LogLevel::Error);
    assert_eq!(ev_err.run_id, Some(rid1));

    let ev_detached = rx.try_recv().unwrap();
    assert_eq!(ev_detached.level, LogLevel::Error);
    assert_eq!(ev_detached.run_id, None);

    let ev_sys = rx.try_recv().unwrap();
    assert_eq!(ev_sys.source, "system");
    assert_eq!(ev_sys.run_id, None);

    assert_eq!(state.recent_logs.read().await.len(), 5);
    let run1_logs = state
        .db
        .get_event_logs(None, Some(rid1), None, 50)
        .await
        .unwrap();
    assert_eq!(run1_logs.len(), 3);
    assert!(run1_logs[0]
        .message
        .contains("https://dl.example.com/photo.jpg?***"));
    assert!(!run1_logs[0].message.contains("secret_token"));

    guard1
        .finish(
            true,
            Some(17),
            Some("완료 https://dl.example.com/done?sig=hidden".to_string()),
        )
        .await;
    assert_eq!(state.active_run_id.load(Ordering::SeqCst), 0);

    let ev_post_commit = rx
        .try_recv()
        .expect("JobRunGuard::finish must emit post-commit SSE progress event");
    assert_eq!(ev_post_commit.kind, EventKind::Progress);
    assert_eq!(ev_post_commit.id, None);
    assert_eq!(ev_post_commit.run_id, Some(rid1));
    assert_eq!(
        ev_post_commit.message,
        "완료 https://dl.example.com/done?***"
    );
    let runs_after_finish1 = state.db.get_recent_job_runs(10).await.unwrap();
    assert_eq!(
        runs_after_finish1
            .iter()
            .find(|r| r.id == rid1)
            .unwrap()
            .status,
        "completed",
        "job_runs row must already be committed as completed when post-commit SSE event arrives"
    );
    assert_eq!(
        state.recent_logs.read().await.len(),
        5,
        "post-commit SSE progress event must not append to recent_logs"
    );
    assert_eq!(
        state
            .db
            .get_event_logs(None, None, None, 50)
            .await
            .unwrap()
            .len(),
        5,
        "post-commit SSE progress event must not insert into event_logs"
    );

    // 3. Stopped run via request_stop + finish_job
    let guard2 = state.start_job_run("web", "auto", "mybox", false).await;
    let rid2 = state.active_run_id.load(Ordering::SeqCst);
    state.begin_phase("mybox", JobState::Syncing, 5).await;
    state.processed_files.store(3, Ordering::SeqCst);
    assert!(state.request_stop().await);
    assert!(state.active_run_stopped.load(Ordering::SeqCst));
    state.finish_job("mybox", "안전 정지로 종료됨").await;
    guard2.finish(true, None, None).await;
    assert_eq!(state.active_run_id.load(Ordering::SeqCst), 0);

    // 4. Failed run via finish_job_error
    let guard3 = state
        .start_job_run("web", "takeout_fetch", "takeout", false)
        .await;
    let rid3 = state.active_run_id.load(Ordering::SeqCst);
    state.begin_phase("takeout", JobState::Syncing, 2).await;
    state
        .finish_job_error(
            "takeout",
            "다운로드 실패 https://storage.example.com/a.zip?token=leakme",
        )
        .await;
    assert_eq!(*state.job_state.read().await, JobState::Idle);
    assert!(state.current_file.read().await.is_none());
    assert_eq!(state.active_run_errors.load(Ordering::SeqCst), 1);
    guard3.finish(false, Some(0), None).await;
    assert_eq!(state.active_run_id.load(Ordering::SeqCst), 0);

    // 5. Unfinished JobRunGuard Drop -> resets active_run_id and marks run interrupted
    let rid4 = {
        let guard4 = state
            .start_job_run("scheduler", "auto", "mybox", false)
            .await;
        let rid = state.active_run_id.load(Ordering::SeqCst);
        assert!(rid > 0);
        drop(guard4);
        rid
    };
    assert_eq!(
        state.active_run_id.load(Ordering::SeqCst),
        0,
        "JobRunGuard::Drop must immediately reset active_run_id to 0"
    );

    let mut run4_interrupted = false;
    for _ in 0..50 {
        let runs = state.db.get_recent_job_runs(20).await.unwrap();
        if let Some(r4) = runs.iter().find(|r| r.id == rid4) {
            if r4.status == "interrupted" {
                assert_eq!(
                    r4.summary.as_deref(),
                    Some("작업이 예기치 않게 중단되었습니다.")
                );
                run4_interrupted = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        run4_interrupted,
        "JobRunGuard::Drop must persist status='interrupted'"
    );

    let runs = state.db.get_recent_job_runs(20).await.unwrap();
    let r1 = runs.iter().find(|r| r.id == rid1).unwrap();
    assert_eq!(r1.status, "completed");
    assert_eq!(r1.processed_count, 17);
    assert_eq!(r1.error_count, 1);
    assert_eq!(
        r1.summary.as_deref(),
        Some("완료 https://dl.example.com/done?***")
    );

    let r2 = runs.iter().find(|r| r.id == rid2).unwrap();
    assert_eq!(r2.status, "stopped");
    assert_eq!(r2.processed_count, 3);
    assert_eq!(r2.summary.as_deref(), Some("안전 정지로 종료됨"));

    let r3 = runs.iter().find(|r| r.id == rid3).unwrap();
    assert_eq!(r3.status, "failed");
    assert_eq!(r3.processed_count, 0);
    assert_eq!(r3.error_count, 1);
    assert_eq!(
        r3.summary.as_deref(),
        Some("다운로드 실패 https://storage.example.com/a.zip?***")
    );

    // 6. Startup hydration & interrupted web/scheduler recovery (preserving cli)
    let stale_web = state
        .db
        .create_job_run("web", "scan", "mybox", false)
        .await
        .unwrap();
    let active_cli = state
        .db
        .create_job_run("cli", "sync", "mybox", false)
        .await
        .unwrap();

    let db2 = CheckpointDB::connect(&cfg.db_path).await.unwrap();
    let state2 = AppState::new(db2, cfg.clone());
    assert!(state2.recent_logs.read().await.is_empty());

    state2.initialize_log_state().await;

    let hydrated = state2.recent_logs.read().await.clone();
    assert!(
        hydrated.len() >= 6,
        "hydrated recent_logs must include persisted logs plus recovery warning"
    );
    let last_log = hydrated.back().unwrap();
    assert_eq!(last_log.source, "system");
    assert_eq!(last_log.level, LogLevel::Warn);
    assert_eq!(last_log.run_id, None);
    assert!(last_log.message.contains("1건"));
    assert!(last_log.message.contains("중단됨"));

    let runs_after = state2.db.get_recent_job_runs(20).await.unwrap();
    assert_eq!(
        runs_after
            .iter()
            .find(|r| r.id == stale_web)
            .unwrap()
            .status,
        "interrupted"
    );
    assert_eq!(
        runs_after
            .iter()
            .find(|r| r.id == active_cli)
            .unwrap()
            .status,
        "running"
    );
}

#[derive(Clone, Copy)]
enum MockRenameMode {
    Success,
    RowMismatch,
    Infrastructure,
    SuccessThenInfrastructure { succeed_first_n: usize },
    RowMismatchThenSuccess { fail_first_n: usize },
}

struct MockFilenameUpdater {
    calls: std::sync::Arc<std::sync::Mutex<Vec<(String, String, String, String)>>>,
    mode: MockRenameMode,
    schema: mybox_immich_sync::immich_db::ImmichAssetTableSchema,
}

impl MockFilenameUpdater {
    fn new(mode: MockRenameMode) -> Self {
        Self {
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            mode,
            schema: mybox_immich_sync::immich_db::ImmichAssetTableSchema {
                table_name: "asset".to_string(),
                stores_extension: true,
                can_update_updated_at: true,
                checksum_is_bytea: true,
            },
        }
    }
}

#[async_trait::async_trait]
impl mybox_immich_sync::immich_db::ImmichFilenameUpdater for MockFilenameUpdater {
    async fn rename_asset_original_file_name(
        &self,
        duplicate_id: &str,
        asset_id: &str,
        expected_api_old_name: &str,
        new_api_name: &str,
    ) -> std::result::Result<(), mybox_immich_sync::immich_db::ImmichDbRenameError> {
        let idx = {
            let mut guard = self.calls.lock().unwrap();
            let current = guard.len();
            guard.push((
                duplicate_id.to_string(),
                asset_id.to_string(),
                expected_api_old_name.to_string(),
                new_api_name.to_string(),
            ));
            current
        };
        match self.mode {
            MockRenameMode::Success => Ok(()),
            MockRenameMode::RowMismatch => Err(
                mybox_immich_sync::immich_db::ImmichDbRenameError::RowMismatch {
                    asset_id: asset_id.to_string(),
                    expected_db_value: expected_api_old_name.to_string(),
                },
            ),
            MockRenameMode::Infrastructure => Err(
                mybox_immich_sync::immich_db::ImmichDbRenameError::Infrastructure(
                    "mock postgres connection lost".to_string(),
                ),
            ),
            MockRenameMode::SuccessThenInfrastructure { succeed_first_n } => {
                if idx < succeed_first_n {
                    Ok(())
                } else {
                    Err(
                        mybox_immich_sync::immich_db::ImmichDbRenameError::Infrastructure(
                            "mock postgres connection lost mid-batch".to_string(),
                        ),
                    )
                }
            }
            MockRenameMode::RowMismatchThenSuccess { fail_first_n } => {
                if idx < fail_first_n {
                    Err(
                        mybox_immich_sync::immich_db::ImmichDbRenameError::RowMismatch {
                            asset_id: asset_id.to_string(),
                            expected_db_value: expected_api_old_name.to_string(),
                        },
                    )
                } else {
                    Ok(())
                }
            }
        }
    }

    fn schema(&self) -> &mybox_immich_sync::immich_db::ImmichAssetTableSchema {
        &self.schema
    }
}

#[tokio::test]
async fn test_execute_duplicate_merge_plan_with_updater_success_and_row_mismatch_fail_closed() {
    use mybox_immich_sync::limiter::RateLimiter;
    use mybox_immich_sync::pipeline::{
        execute_duplicate_merge_plan_with_updater, DuplicateMergeExecutionError,
    };
    use mybox_immich_sync::targets::immich::{
        evaluate_duplicate_group, DuplicateGroupEvaluation, ImmichDuplicateGroupDto, ImmichTarget,
    };
    use wiremock::matchers::body_json;

    let group: ImmichDuplicateGroupDto = serde_json::from_value(json!({
        "duplicateId": "dup-1",
        "assets": [
            {
                "id": "winner-1",
                "originalFileName": "P20251222_UUID.JPG",
                "type": "IMAGE",
                "isFavorite": false,
                "isTrashed": false,
                "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
            },
            {
                "id": "lose-1",
                "originalFileName": "IMG_3434.JPG",
                "type": "IMAGE",
                "isFavorite": true,
                "isTrashed": false,
                "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
            }
        ]
    }))
    .unwrap();

    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("expected merge plan");
    };
    assert_eq!(plan.winner.id, "winner-1");
    assert_eq!(
        plan.merged_original_file_name.as_deref(),
        Some("IMG_3434.JPG")
    );

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("exec_plan.db")
            .to_str()
            .unwrap()
            .to_string(),
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg);

    // 1. Success mode: metadata PUT -> DB rename -> DELETE /api/assets called once
    {
        let mock_server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["lose-1"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        let target = ImmichTarget::new(
            mock_server.uri(),
            "secret-key".to_string(),
            RateLimiter::new(200.0, 0),
        );
        let updater = MockFilenameUpdater::new(MockRenameMode::Success);
        let res = execute_duplicate_merge_plan_with_updater(
            &state,
            &target,
            &plan,
            &[],
            "테스트",
            JobState::Syncing,
            Some(&updater),
        )
        .await
        .expect("success mode should succeed");
        assert_eq!(res.as_deref(), Some("IMG_3434.JPG"));
        let calls = updater.calls.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![(
                "dup-1".to_string(),
                "winner-1".to_string(),
                "P20251222_UUID.JPG".to_string(),
                "IMG_3434.JPG".to_string(),
            )]
        );
    }

    // 2. RowMismatch mode: Fail-Closed -> GroupHeld, DELETE /api/assets called 0 times
    {
        let mock_server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&mock_server)
            .await;

        let target = ImmichTarget::new(
            mock_server.uri(),
            "secret-key".to_string(),
            RateLimiter::new(200.0, 0),
        );
        let updater = MockFilenameUpdater::new(MockRenameMode::RowMismatch);
        let res = execute_duplicate_merge_plan_with_updater(
            &state,
            &target,
            &plan,
            &[],
            "테스트",
            JobState::Syncing,
            Some(&updater),
        )
        .await;
        assert!(matches!(
            res,
            Err(DuplicateMergeExecutionError::GroupHeld(_))
        ));
    }

    // 3. Infrastructure mode: DbInfrastructure, DELETE /api/assets called 0 times
    {
        let mock_server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&mock_server)
            .await;

        let target = ImmichTarget::new(
            mock_server.uri(),
            "secret-key".to_string(),
            RateLimiter::new(200.0, 0),
        );
        let updater = MockFilenameUpdater::new(MockRenameMode::Infrastructure);
        let res = execute_duplicate_merge_plan_with_updater(
            &state,
            &target,
            &plan,
            &[],
            "테스트",
            JobState::Syncing,
            Some(&updater),
        )
        .await;
        assert!(matches!(
            res,
            Err(DuplicateMergeExecutionError::DbInfrastructure(_))
        ));
    }
}

#[tokio::test]
async fn test_single_duplicate_merge_dismiss_succeeds_even_when_unofficial_db_unavailable() {
    use mybox_immich_sync::duplicate_merge::{
        execute_single_duplicate_merge_action, DuplicateMergeResolution, DuplicateMergeSingleAction,
    };

    let mock_server = MockServer::start().await;
    Mock::given(method("DELETE"))
        .and(path("/api/duplicates/dup-dismiss-1"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("single_action.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        enable_immich_db_rename: true,
        immich_db_url: String::new(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg);

    let dismiss_res = execute_single_duplicate_merge_action(
        &state,
        "dup-dismiss-1",
        DuplicateMergeSingleAction::Dismiss,
        None,
        None,
    )
    .await
    .expect("Dismiss must succeed even when unofficial DB is unavailable");
    assert_eq!(dismiss_res.resolution, DuplicateMergeResolution::Dismissed);
    assert!(
        state
            .connection_status
            .read()
            .await
            .get("immich_db")
            .is_none(),
        "Dismiss must not probe or alter immich_db connection status"
    );

    let merge_err = execute_single_duplicate_merge_action(
        &state,
        "dup-merge-1",
        DuplicateMergeSingleAction::Merge,
        None,
        None,
    )
    .await
    .expect_err(
        "Merge must fail DB Preflight when enable_immich_db_rename is true and DB URL is empty",
    );
    let err_str = merge_err.to_string();
    assert!(
        err_str.contains("Preflight") || err_str.contains("Immich PostgreSQL URL"),
        "expected DB preflight failure message, got: {}",
        err_str
    );
    let db_status = state
        .connection_status
        .read()
        .await
        .get("immich_db")
        .cloned()
        .expect("Failed preflight must record immich_db status");
    assert!(db_status.verified);
    assert!(!db_status.ok);
}

#[tokio::test]
async fn test_merge_immich_duplicates_preflight_blocks_when_unofficial_db_unconfigured() {
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates_with_limit;

    let mock_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(0)
        .mount(&mock_server)
        .await;

    let tmp = TempDir::new().unwrap();
    let db = CheckpointDB::connect(":memory:").await.unwrap();
    let cfg = AppConfig {
        db_path: tmp
            .path()
            .join("preflight.db")
            .to_str()
            .unwrap()
            .to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "secret-key".to_string(),
        enable_immich_db_rename: true,
        immich_db_url: String::new(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let err = run_merge_immich_duplicates_with_limit(state.clone(), cfg, true, None)
        .await
        .expect_err("Preflight must fail before fetching duplicates");
    let err_str = err.to_string();
    assert!(
        err_str.contains("Preflight") || err_str.contains("Immich PostgreSQL URL"),
        "expected preflight failure message, got: {}",
        err_str
    );
    let db_status = state
        .connection_status
        .read()
        .await
        .get("immich_db")
        .cloned()
        .expect("Preflight failure must record immich_db status");
    assert!(db_status.verified);
    assert!(!db_status.ok);
}

#[tokio::test]
async fn test_merge_immich_duplicates_batch_circuit_breaker_row_mismatch_and_report_sync() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::duplicate_merge::{
        execute_single_duplicate_merge_action_with_updater, load_duplicate_merge_report,
        DuplicateMergeResolution, DuplicateMergeSingleAction, DuplicateMergeVerdict,
    };
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates_with_updater;
    use mybox_immich_sync::state::LogLevel;
    use std::io::Cursor;
    use wiremock::matchers::body_json;

    fn encode_png(w: u32, h: u32) -> Vec<u8> {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (50, (120.0 + fy * 120.0) as u8, 220)
                } else if fx < 0.5 {
                    (200, 65, 50)
                } else {
                    (40, 165, 70)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, ImageFormat::Png).unwrap();
        buf.into_inner()
    }

    let thumb = encode_png(160, 120);

    // 1. Batch Circuit-Breaker: Group 1 succeeds (renamed & trashed), Group 2 hits Infrastructure ->
    //    aborts immediately BEFORE Group 3, records immich_db ok=false, emits Error log, persists partial report!
    {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-cb-1",
                    "assets": [
                        {
                            "id": "win-cb-1",
                            "originalFileName": "P20251222_UUID.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
                        },
                        {
                            "id": "lose-cb-1",
                            "originalFileName": "img_3434.jpg",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-cb-2",
                    "assets": [
                        {
                            "id": "win-cb-2",
                            "originalFileName": "P20251223_UUID.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
                        },
                        {
                            "id": "lose-cb-2",
                            "originalFileName": "IMG_3435.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-cb-3",
                    "assets": [
                        {
                            "id": "win-cb-3",
                            "originalFileName": "P20251224_UUID.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
                        },
                        {
                            "id": "lose-cb-3",
                            "originalFileName": "IMG_3436.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                        }
                    ]
                }
            ])))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&mock_server)
            .await;

        for aid in [
            "win-cb-1",
            "lose-cb-1",
            "win-cb-2",
            "lose-cb-2",
            "win-cb-3",
            "lose-cb-3",
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(ResponseTemplate::new(200).set_body_raw(thumb.clone(), "image/png"))
                .mount(&mock_server)
                .await;
        }

        // Only Group 1's loser may be trashed
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["lose-cb-1"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;
        for untouched in ["lose-cb-2", "lose-cb-3"] {
            Mock::given(method("DELETE"))
                .and(path("/api/assets"))
                .and(body_json(json!({ "ids": [untouched], "force": false })))
                .respond_with(ResponseTemplate::new(204))
                .expect(0)
                .mount(&mock_server)
                .await;
        }

        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("cb_batch.db").to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            enable_immich_db_rename: true,
            immich_db_url: "postgres://u:p@localhost:5432/immich".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());
        state
            .record_connection_result("immich_db", true, "initial ok")
            .await;

        let updater = MockFilenameUpdater::new(MockRenameMode::SuccessThenInfrastructure {
            succeed_first_n: 1,
        });
        let err = run_merge_immich_duplicates_with_updater(
            state.clone(),
            cfg.clone(),
            false,
            None,
            Some(&updater),
        )
        .await
        .expect_err("DbInfrastructure must trigger Circuit-Breaker");
        assert!(
            err.to_string().contains("Circuit-Breaker"),
            "expected Circuit-Breaker error, got: {}",
            err
        );

        let cb_calls = updater.calls.lock().unwrap().clone();
        assert_eq!(
            cb_calls.len(),
            2,
            "Group 3 must never be attempted after Circuit-Breaker on Group 2"
        );

        let status = state
            .connection_status
            .read()
            .await
            .get("immich_db")
            .cloned()
            .unwrap();
        assert!(!status.ok);
        assert!(status.message.contains("mock postgres connection lost"));

        let has_cb_error_log = state
            .recent_logs
            .read()
            .await
            .iter()
            .any(|l| l.level == LogLevel::Error && l.message.contains("Circuit-Breaker"));
        assert!(
            has_cb_error_log,
            "must emit LogLevel::Error on Circuit-Breaker"
        );

        let disk_report = load_duplicate_merge_report(&cfg.duplicate_merge_report_path())
            .expect("partial report must be persisted to disk");
        let mem_report = state
            .duplicate_merge_report
            .read()
            .await
            .clone()
            .expect("partial report must be stored in memory");
        assert_eq!(disk_report.entries.len(), 1);
        assert_eq!(mem_report.entries.len(), 1);
        let entry1 = &disk_report.entries[0];
        assert_eq!(entry1.duplicate_id, "dup-cb-1");
        assert_eq!(entry1.resolution, DuplicateMergeResolution::Merged);
        assert_eq!(entry1.renamed_from.as_deref(), Some("P20251222_UUID.JPG"));
        assert_eq!(entry1.winner.original_file_name, "IMG_3434.JPG");
        assert_eq!(entry1.target_file_name.as_deref(), Some("IMG_3434.JPG"));
        assert!(entry1
            .absorbed_summary
            .contains("파일명(비공식 DB)=IMG_3434.JPG"));
    }

    // 2. Batch RowMismatch continues + Manual merge updates report entry on rename
    {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-row-1",
                    "assets": [
                        {
                            "id": "win-row-1",
                            "originalFileName": "P20251222_ROW.PNG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
                        },
                        {
                            "id": "lose-row-1",
                            "originalFileName": "IMG_0208.jpeg",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-ok-2",
                    "assets": [
                        {
                            "id": "win-ok-2",
                            "originalFileName": "P20251225_OK.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 4000000 }
                        },
                        {
                            "id": "lose-ok-2",
                            "originalFileName": "IMG_4444.JPG",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1500000 }
                        }
                    ]
                }
            ])))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&mock_server)
            .await;

        for aid in ["win-row-1", "lose-row-1", "win-ok-2", "lose-ok-2"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(ResponseTemplate::new(200).set_body_raw(thumb.clone(), "image/png"))
                .mount(&mock_server)
                .await;
        }

        // Batch trashes ONLY lose-ok-2 (lose-row-1 held back by RowMismatch)
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["lose-ok-2"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        // Manual merge later trashes lose-row-1
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["lose-row-1"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("row_mismatch.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            enable_immich_db_rename: true,
            immich_db_url: "postgres://u:p@localhost:5432/immich".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());

        let updater =
            MockFilenameUpdater::new(MockRenameMode::RowMismatchThenSuccess { fail_first_n: 1 });
        let merged = run_merge_immich_duplicates_with_updater(
            state.clone(),
            cfg.clone(),
            false,
            None,
            Some(&updater),
        )
        .await
        .expect("RowMismatch must hold back group 1 and continue to group 2");
        assert_eq!(merged, 1);

        let report_after_batch = state.duplicate_merge_report.read().await.clone().unwrap();
        let row_entry = report_after_batch
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-row-1")
            .unwrap();
        assert_eq!(row_entry.verdict, DuplicateMergeVerdict::HeldBack);
        assert_eq!(row_entry.resolution, DuplicateMergeResolution::Pending);
        assert!(row_entry.renamed_from.is_none());

        let ok_entry = report_after_batch
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-ok-2")
            .unwrap();
        assert_eq!(ok_entry.resolution, DuplicateMergeResolution::Merged);
        assert_eq!(ok_entry.renamed_from.as_deref(), Some("P20251225_OK.JPG"));
        assert_eq!(ok_entry.winner.original_file_name, "IMG_4444.JPG");

        // Now manual merge on dup-row-1 succeeds and updates report entry with winner extension preserved (.PNG)
        let manual_updater = MockFilenameUpdater::new(MockRenameMode::Success);
        let manual_res = execute_single_duplicate_merge_action_with_updater(
            &state,
            "dup-row-1",
            DuplicateMergeSingleAction::Merge,
            Some("win-row-1"),
            Some(&["lose-row-1".to_string()]),
            Some(&manual_updater),
        )
        .await
        .expect("manual merge should succeed");
        assert_eq!(manual_res.resolution, DuplicateMergeResolution::Merged);
        let updated_entry = manual_res.entry.unwrap();
        assert_eq!(
            updated_entry.renamed_from.as_deref(),
            Some("P20251222_ROW.PNG")
        );
        assert_eq!(updated_entry.winner.original_file_name, "IMG_0208.PNG");
        assert_eq!(
            updated_entry.target_file_name.as_deref(),
            Some("IMG_0208.PNG")
        );
    }
}

#[tokio::test]
async fn test_takeout_reconcile_ignore_merged_winners_and_nextcloud_sha1_checksum() {
    use mybox_immich_sync::db::{FileRecord, FileUpsert};
    use mybox_immich_sync::limiter::RateLimiter;
    use mybox_immich_sync::takeout_reconcile::{
        run_takeout_reconcile_with_options, TakeoutReconcileResolution, TakeoutReconcileVerdict,
    };
    use mybox_immich_sync::targets::nextcloud::NextcloudTarget;
    use mybox_immich_sync::targets::{TargetProvider, VerifyStatus};
    use sha1::{Digest, Sha1};
    use std::fs::File;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use wiremock::matchers::{body_string_contains, header};
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("reconcile_strict.db");
    let tmp_dir = temp_dir.path().join("tmp");
    let takeout_dir = temp_dir.path().join("takeout");
    std::fs::create_dir_all(&takeout_dir).unwrap();

    let active_bytes = b"strict_active_photo_bytes_111";
    let loser_bytes = b"strict_loser_photo_bytes_222";
    let doc_same_bytes = b"SAME_CONTENT_16B";
    let doc_diff_bytes = b"DIFF_CONTENT_16B";
    let doc_nochecksum_bytes = b"NO_CHECKSUM_16BB";
    assert_eq!(doc_same_bytes.len(), doc_diff_bytes.len());
    assert_eq!(doc_same_bytes.len(), doc_nochecksum_bytes.len());

    let sha_active = hex::encode(Sha1::digest(active_bytes));
    let sha_doc_same = hex::encode(Sha1::digest(doc_same_bytes));
    let sha_doc_remote_other = hex::encode(Sha1::digest(b"OTHER_REMOTE_16B"));

    let zip_path = takeout_dir.join("takeout-strict-001.zip");
    {
        let f = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(f);
        let opts = SimpleFileOptions::default();

        zip.start_file("Takeout/Google 포토/Photos from 2024/active.jpg", opts)
            .unwrap();
        zip.write_all(active_bytes).unwrap();

        zip.start_file(
            "Takeout/Google 포토/Photos from 2024/previously_merged_loser.jpg",
            opts,
        )
        .unwrap();
        zip.write_all(loser_bytes).unwrap();

        zip.start_file("Takeout/드라이브/Docs/doc_same.txt", opts)
            .unwrap();
        zip.write_all(doc_same_bytes).unwrap();

        zip.start_file("Takeout/드라이브/Docs/doc_diff.txt", opts)
            .unwrap();
        zip.write_all(doc_diff_bytes).unwrap();

        zip.start_file("Takeout/드라이브/Docs/doc_nochecksum.txt", opts)
            .unwrap();
        zip.write_all(doc_nochecksum_bytes).unwrap();

        zip.finish().unwrap();
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let loser_rid = "Takeout/Google 포토/Photos from 2024/previously_merged_loser.jpg";
    db.upsert_files(&[FileUpsert {
        source_type: "takeout".to_string(),
        resource_id: loser_rid.to_string(),
        name: "previously_merged_loser.jpg".to_string(),
        parent_path: "/Photos from 2024".to_string(),
        size: loser_bytes.len() as i64,
        created_time: "2024-05-01T00:00:00Z".to_string(),
        modified_time: "2024-05-01T00:00:00Z".to_string(),
        target_type: "immich".to_string(),
        sha1_hash: None,
    }])
    .await
    .unwrap();
    let winner_id = "11111111-1111-4111-8111-111111111111";
    db.mark_file_uploaded(
        "takeout",
        loser_rid,
        "old_winner_sha1",
        winner_id,
        "duplicate",
    )
    .await
    .unwrap();
    db.mark_file_deleted("takeout", loser_rid).await.unwrap();

    // Empty Immich trash
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    // Immich bulk-upload-check: only `active.jpg` SHA-1 exists in Immich
    let sha_active_clone = sha_active.clone();
    Mock::given(method("POST"))
        .and(path("/api/assets/bulk-upload-check"))
        .respond_with(move |req: &wiremock::Request| {
            let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let mut results = Vec::new();
            for item in body["assets"].as_array().unwrap() {
                let id = item["id"].as_str().unwrap();
                let checksum = item["checksum"].as_str().unwrap();
                if checksum == sha_active_clone {
                    results.push(json!({
                        "id": id,
                        "action": "reject",
                        "assetId": "22222222-2222-4222-8222-222222222222",
                        "reason": "duplicate"
                    }));
                } else {
                    results.push(json!({ "id": id, "action": "accept" }));
                }
            }
            ResponseTemplate::new(200).set_body_json(json!({ "results": results }))
        })
        .mount(&mock_server)
        .await;

    // Winner asset is ALIVE in Immich
    Mock::given(method("GET"))
        .and(path(format!("/api/assets/{}", winner_id)))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": winner_id,
            "isTrashed": false
        })))
        .mount(&mock_server)
        .await;

    // Immich asset upload endpoint
    let immich_uploads = Arc::new(AtomicUsize::new(0));
    let immich_uploads_c = immich_uploads.clone();
    Mock::given(method("POST"))
        .and(path("/api/assets"))
        .respond_with(move |_req: &wiremock::Request| {
            immich_uploads_c.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(201).set_body_json(json!({
                "id": "33333333-3333-4333-8333-333333333333",
                "status": "created"
            }))
        })
        .mount(&mock_server)
        .await;

    // Nextcloud PROPFIND must explicitly request `<oc:checksums/>` with XML Content-Type.
    // Returns 3 identical-size docs:
    //  - `doc_same.txt`: matching SHA-1 -> Present
    //  - `doc_diff.txt`: different SHA-1 -> ChecksumMismatch (MissingNextcloud)
    //  - `doc_nochecksum.txt`: omitted `<oc:checksums/>` -> size fallback -> Present
    let propfind_xml = format!(
        r#"<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns">
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Backup/GoogleDrive/Docs/doc_same.txt</d:href>
    <d:propstat>
      <d:prop>
        <d:resourcetype/>
        <d:getcontentlength>{len}</d:getcontentlength>
        <oc:checksums><oc:checksum>SHA1:{same}</oc:checksum></oc:checksums>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Backup/GoogleDrive/Docs/doc_diff.txt</d:href>
    <d:propstat>
      <d:prop>
        <d:resourcetype/>
        <d:getcontentlength>{len}</d:getcontentlength>
        <oc:checksums><oc:checksum>SHA1:{diff}</oc:checksum></oc:checksums>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/remote.php/dav/files/ncuser/Backup/GoogleDrive/Docs/doc_nochecksum.txt</d:href>
    <d:propstat>
      <d:prop>
        <d:resourcetype/>
        <d:getcontentlength>{len}</d:getcontentlength>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>"#,
        len = doc_same_bytes.len(),
        same = sha_doc_same,
        diff = sha_doc_remote_other
    );
    let propfind_calls = Arc::new(AtomicUsize::new(0));
    let propfind_calls_c = propfind_calls.clone();
    Mock::given(method("PROPFIND"))
        .and(path(
            "/remote.php/dav/files/ncuser/Backup/GoogleDrive/Docs/",
        ))
        .and(header("content-type", "application/xml; charset=utf-8"))
        .and(body_string_contains("<oc:checksums/>"))
        .respond_with(move |_req: &wiremock::Request| {
            propfind_calls_c.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(207).set_body_string(propfind_xml.clone())
        })
        .mount(&mock_server)
        .await;

    Mock::given(method("MKCOL"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&mock_server)
        .await;

    let nc_uploads = Arc::new(AtomicUsize::new(0));
    let nc_uploads_c = nc_uploads.clone();
    Mock::given(method("PUT"))
        .and(path(
            "/remote.php/dav/files/ncuser/Backup/GoogleDrive/Docs/doc_diff.txt",
        ))
        .respond_with(move |_req: &wiremock::Request| {
            nc_uploads_c.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(201)
        })
        .mount(&mock_server)
        .await;

    // 0. Direct NextcloudTarget::inspect_exists_batch check:
    //    - matching sha1_hash must NOT emit redundant `healed_sha1`
    //    - missing sha1_hash emits `healed_sha1 = Some(remote_sha1)`
    //    - mismatched sha1_hash emits `VerifyStatus::ChecksumMismatch`
    let nc_target = NextcloudTarget::new(
        mock_server.uri(),
        "ncuser".to_string(),
        "ncpass".to_string(),
        "/Backup".to_string(),
        RateLimiter::new(200.0, 0),
    );
    let probe_records = vec![
        FileRecord {
            source_type: "takeout".to_string(),
            resource_id: "nc_same_matched".to_string(),
            name: "doc_same.txt".to_string(),
            parent_path: "/Docs".to_string(),
            size: doc_same_bytes.len() as i64,
            created_time: String::new(),
            modified_time: String::new(),
            target_type: "nextcloud".to_string(),
            sha1_hash: Some(sha_doc_same.clone()),
            remote_target_id: Some("/Backup/GoogleDrive/Docs/doc_same.txt".to_string()),
            sync_result: None,
            status: "UPLOADED".to_string(),
            retry_count: 0,
            error_msg: None,
            updated_at: String::new(),
        },
        FileRecord {
            source_type: "takeout".to_string(),
            resource_id: "nc_same_missing_hash".to_string(),
            name: "doc_same.txt".to_string(),
            parent_path: "/Docs".to_string(),
            size: doc_same_bytes.len() as i64,
            created_time: String::new(),
            modified_time: String::new(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
            remote_target_id: Some("/Backup/GoogleDrive/Docs/doc_same.txt".to_string()),
            sync_result: None,
            status: "UPLOADED".to_string(),
            retry_count: 0,
            error_msg: None,
            updated_at: String::new(),
        },
        FileRecord {
            source_type: "takeout".to_string(),
            resource_id: "nc_diff_hash".to_string(),
            name: "doc_diff.txt".to_string(),
            parent_path: "/Docs".to_string(),
            size: doc_diff_bytes.len() as i64,
            created_time: String::new(),
            modified_time: String::new(),
            target_type: "nextcloud".to_string(),
            sha1_hash: Some(hex::encode(Sha1::digest(doc_diff_bytes))),
            remote_target_id: Some("/Backup/GoogleDrive/Docs/doc_diff.txt".to_string()),
            sync_result: None,
            status: "UPLOADED".to_string(),
            retry_count: 0,
            error_msg: None,
            updated_at: String::new(),
        },
    ];
    let probe_map = nc_target.inspect_exists_batch(&probe_records).await;
    assert_eq!(
        probe_map.get("nc_same_matched"),
        Some(&VerifyStatus::Present {
            healed_target_id: None,
            healed_sha1: None,
        }),
        "unchanged Nextcloud SHA-1 must not trigger redundant DB heal writes"
    );
    assert_eq!(
        probe_map.get("nc_same_missing_hash"),
        Some(&VerifyStatus::Present {
            healed_target_id: None,
            healed_sha1: Some(sha_doc_same.clone()),
        })
    );
    assert!(matches!(
        probe_map.get("nc_diff_hash"),
        Some(VerifyStatus::ChecksumMismatch { .. })
    ));

    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        tmp_dir: tmp_dir.to_str().unwrap().to_string(),
        takeout_dir: takeout_dir.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        nextcloud_url: mock_server.uri(),
        nextcloud_user: "ncuser".to_string(),
        nextcloud_app_password: "ncpass".to_string(),
        nextcloud_base_dir: "/Backup".to_string(),
        enable_nextcloud: true,
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    // Reset PROPFIND scan counter after Step 0 direct probe
    propfind_calls.store(0, Ordering::SeqCst);

    // 1. Standard mode Dry-Run (`ignore_merged_winners = false`):
    //    - `previously_merged_loser.jpg` is skipped via `covered_by_merged_winner`
    //    - `doc_same.txt` (matching SHA-1) and `doc_nochecksum.txt` (size fallback) are present
    //    - `doc_diff.txt` is caught by Nextcloud SHA-1 mismatch even though byte size matches
    let missing_std =
        run_takeout_reconcile_with_options(state.clone(), cfg.clone(), true, None, false)
            .await
            .unwrap();
    assert_eq!(missing_std, 1, "only doc_diff.txt missing in standard mode");
    assert_eq!(propfind_calls.load(Ordering::SeqCst), 1);

    let std_rep = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert!(!std_rep.ignore_merged_winners);
    assert_eq!(std_rep.summary.already_in_immich, 1);
    assert_eq!(std_rep.summary.covered_by_merged_winner, 1);
    assert_eq!(std_rep.summary.missing_immich, 0);
    assert_eq!(std_rep.summary.already_in_nextcloud, 2);
    assert_eq!(std_rep.summary.missing_nextcloud, 1);
    let nc_entry = std_rep
        .entries
        .iter()
        .find(|e| e.name == "doc_diff.txt")
        .unwrap();
    assert_eq!(nc_entry.verdict, TakeoutReconcileVerdict::MissingNextcloud);
    assert!(nc_entry.reason.contains("SHA-1"));

    // 2. Strict exact-match mode Dry-Run (`ignore_merged_winners = true`):
    //    - Must NOT skip `previously_merged_loser.jpg` via old winner mapping
    let missing_strict =
        run_takeout_reconcile_with_options(state.clone(), cfg.clone(), true, None, true)
            .await
            .unwrap();
    assert_eq!(missing_strict, 2);
    assert_eq!(propfind_calls.load(Ordering::SeqCst), 2);

    let strict_dry_rep = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert!(strict_dry_rep.ignore_merged_winners);
    assert_eq!(strict_dry_rep.summary.already_in_immich, 1);
    assert_eq!(strict_dry_rep.summary.covered_by_merged_winner, 0);
    assert_eq!(strict_dry_rep.summary.missing_immich, 1);
    assert_eq!(strict_dry_rep.summary.already_in_nextcloud, 2);
    assert_eq!(strict_dry_rep.summary.missing_nextcloud, 1);

    // 3. Strict exact-match mode Execute (`ignore_merged_winners = true`, `dry_run = false`):
    //    - Must reuse the matching strict-mode Dry-Run report (0 extra scan PROPFIND calls!)
    //    - Must upload BOTH `previously_merged_loser.jpg` (Immich) AND `doc_diff.txt` (Nextcloud)
    let uploaded_strict =
        run_takeout_reconcile_with_options(state.clone(), cfg.clone(), false, None, true)
            .await
            .unwrap();
    assert_eq!(uploaded_strict, 2);
    assert_eq!(
        propfind_calls.load(Ordering::SeqCst),
        2,
        "Step 2 in strict mode must reuse the matching strict Dry-Run report without re-scanning"
    );
    assert_eq!(immich_uploads.load(Ordering::SeqCst), 1);
    assert_eq!(nc_uploads.load(Ordering::SeqCst), 1);

    let strict_rep = state.takeout_reconcile_report.read().await.clone().unwrap();
    assert!(strict_rep.ignore_merged_winners);
    assert_eq!(strict_rep.summary.already_in_immich, 1);
    assert_eq!(strict_rep.summary.covered_by_merged_winner, 0);
    assert_eq!(strict_rep.summary.uploaded_immich, 1);
    assert_eq!(strict_rep.summary.already_in_nextcloud, 2);
    assert_eq!(strict_rep.summary.uploaded_nextcloud, 1);
    assert_eq!(strict_rep.summary.missing_immich, 0);
    assert_eq!(strict_rep.summary.missing_nextcloud, 0);
    assert!(strict_rep.entries.iter().any(|e| {
        e.name == "previously_merged_loser.jpg"
            && e.verdict == TakeoutReconcileVerdict::MissingImmich
            && e.resolution == TakeoutReconcileResolution::Uploaded
    }));

    // 4. Verify mode mismatch cache isolation: running Step 2 in standard mode (`ignore_merged_winners = false`)
    //    must NOT reuse the strict-mode cached report (triggers a fresh scan -> `propfind_calls` becomes 3).
    let _ = run_takeout_reconcile_with_options(state.clone(), cfg, false, None, false)
        .await
        .unwrap();
    assert_eq!(
        propfind_calls.load(Ordering::SeqCst),
        3,
        "mode mismatch between cached strict report and standard execute must force a fresh scan"
    );
}

#[tokio::test]
async fn test_duplicate_merge_allows_same_unique_stem_and_exif_stripped_time_delta_when_visually_identical(
) {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::duplicate_merge::DuplicateMergeVerdict;
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use std::io::Cursor;

    let mock_server = MockServer::start().await;
    let temp = TempDir::new().unwrap();
    let db_path = temp.path().join("merge_same_stem.db");

    // Generate a high-detail colorful test image so both 1st-pass thumbnail & 2nd-pass preview pass strictly
    let mut img = RgbImage::new(256, 256);
    for (x, y, px) in img.enumerate_pixels_mut() {
        let r = ((x * 5 + y * 3) % 256) as u8;
        let g = ((x * 2 + y * 7 + 40) % 256) as u8;
        let b = (((x ^ y) * 3 + 90) % 256) as u8;
        *px = Rgb([r, g, b]);
    }
    let mut png_bytes = Vec::new();
    img.write_to(&mut Cursor::new(&mut png_bytes), ImageFormat::Png)
        .unwrap();

    // Subtle handheld burst change (~3% of pixels shifted by +16 luma across blocks):
    // passes standard guard (max_patch <= 3.5%, p98 <= 9%), MUST fail ultra-strict burst-override (p98 <= 4%)!
    let mut subtle_burst_img = img.clone();
    for y in (0..256).step_by(6) {
        for x in (0..256).step_by(6) {
            let p = subtle_burst_img.get_pixel(x, y);
            subtle_burst_img.put_pixel(
                x,
                y,
                Rgb([
                    p[0].saturating_add(16),
                    p[1].saturating_add(16),
                    p[2].saturating_add(16),
                ]),
            );
        }
    }
    let mut subtle_burst_png = Vec::new();
    subtle_burst_img
        .write_to(&mut Cursor::new(&mut subtle_burst_png), ImageFormat::Png)
        .unwrap();

    // Real-world duplicate groups that must be ReadyToMerge:
    // 1. Same unique Samsung filename `20190131_122747.jpg` with 15s capture delta
    // 2. Takeout `(1)` suffix without space `Notes_180822_050441_069_1.jpg` vs `...(1).jpg`
    // 3. Asymmetric camera EXIF (original with Make/Model vs EXIF-stripped copy)
    // 4. Pair 1: `IMG_0998.JPG` vs `IMG_1007.JPG` (sequential delta 9, 20m apart, pixel-identical preview) -> burst override!
    // 5. Pair 3: `IMG_20180905_005814_707.jpg` vs `IMG_20180905_005616090.jpg` (118s filename diff, pixel-identical preview) -> burst override!
    // 6. Pair 4: `3472392193379624237_...jpg` vs `20181225_021812.jpg` (25s EXIF diff, both samsung SM-N950N, pixel-identical preview) -> burst override!
    // Plus 1 genuine sequential burst group (`IMG_5001.jpg` vs `IMG_5002.jpg`) with subtle 2.7% preview shift -> MUST remain HeldBack!
    Mock::given(method("GET"))
        .and(path("/api/duplicates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "duplicateId": "dup-same-unique-stem",
                "assets": [
                    {
                        "id": "u-win",
                        "originalFileName": "20190131_122747.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 3024,
                            "exifImageHeight": 4032,
                            "fileSizeInByte": 2306867,
                            "make": "samsung",
                            "model": "SM-G960N",
                            "dateTimeOriginal": "2019-01-31T12:27:32+10:00"
                        }
                    },
                    {
                        "id": "u-lose",
                        "originalFileName": "20190131_122747.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 3024,
                            "exifImageHeight": 4032,
                            "fileSizeInByte": 266035,
                            "make": "samsung",
                            "model": "SM-G960N",
                            "dateTimeOriginal": "2019-01-31T12:27:47+10:00"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-takeout-paren1",
                "assets": [
                    {
                        "id": "n-win",
                        "originalFileName": "Notes_180822_050441_069_1.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 2560,
                            "fileSizeInByte": 900000,
                            "dateTimeOriginal": "2018-08-22T05:04:41+09:00"
                        }
                    },
                    {
                        "id": "n-lose",
                        "originalFileName": "Notes_180822_050441_069_1(1).jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 2560,
                            "fileSizeInByte": 450000,
                            "dateTimeOriginal": "2018-08-22T05:05:01+09:00"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-asymmetric-exif",
                "assets": [
                    {
                        "id": "e-win",
                        "originalFileName": "orig_camera.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 3000000,
                            "make": "Apple",
                            "model": "iPhone 13 Pro",
                            "dateTimeOriginal": "2023-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "e-lose",
                        "originalFileName": "kakao_saved.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 350000,
                            "dateTimeOriginal": "2023-05-01T10:00:25Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-pair1-seq-resave",
                "assets": [
                    {
                        "id": "p1-win",
                        "originalFileName": "IMG_0998.JPG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 720,
                            "exifImageHeight": 960,
                            "fileSizeInByte": 117750,
                            "dateTimeOriginal": "2020-07-30T13:42:42+00:00"
                        }
                    },
                    {
                        "id": "p1-lose",
                        "originalFileName": "IMG_1007.JPG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 720,
                            "exifImageHeight": 960,
                            "fileSizeInByte": 117731,
                            "dateTimeOriginal": "2020-07-30T14:03:02+00:00"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-pair3-app-resave",
                "assets": [
                    {
                        "id": "p3-win",
                        "originalFileName": "IMG_20180905_005814_707.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 1440,
                            "fileSizeInByte": 47858,
                            "dateTimeOriginal": "2018-09-04T15:58:15+00:00"
                        }
                    },
                    {
                        "id": "p3-lose",
                        "originalFileName": "IMG_20180905_005616090.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 1440,
                            "fileSizeInByte": 36780,
                            "make": "JP Brothers",
                            "model": "CandyCamera",
                            "dateTimeOriginal": "2018-09-04T15:56:16+00:00"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-pair4-exif-25s-drift",
                "assets": [
                    {
                        "id": "p4-win",
                        "originalFileName": "3472392193379624237_20231225155639119.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 3350667,
                            "make": "samsung",
                            "model": "SM-N950N",
                            "dateTimeOriginal": "2018-12-24T17:17:47+00:00"
                        }
                    },
                    {
                        "id": "p4-lose",
                        "originalFileName": "20181225_021812.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 932428,
                            "make": "samsung",
                            "model": "SM-N950N",
                            "dateTimeOriginal": "2018-12-24T17:18:12.027+00:00"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-png-hires-burst",
                "assets": [
                    {
                        "id": "png-win",
                        "originalFileName": "IMG_7001.png",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1080,
                            "exifImageHeight": 1920,
                            "fileSizeInByte": 500000,
                            "dateTimeOriginal": "2023-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "png-lose",
                        "originalFileName": "IMG_7002.png",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1080,
                            "exifImageHeight": 1920,
                            "fileSizeInByte": 480000,
                            "dateTimeOriginal": "2023-05-01T10:00:03Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-burst-preview-500",
                "assets": [
                    {
                        "id": "err-win",
                        "originalFileName": "IMG_8001.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2500000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "err-lose",
                        "originalFileName": "IMG_8002.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2400000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-01T10:00:03Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-real-seq-burst",
                "assets": [
                    {
                        "id": "b-win",
                        "originalFileName": "IMG_5001.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2500000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "b-lose",
                        "originalFileName": "IMG_5002.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2400000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-01T10:00:03Z"
                        }
                    }
                ]
            }
        ])))
        .mount(&mock_server)
        .await;

    use wiremock::matchers::query_param;
    for aid in [
        "u-win", "u-lose", "n-win", "n-lose", "e-win", "e-lose", "p1-win", "p1-lose", "p3-win",
        "p3-lose", "p4-win", "p4-lose", "png-win", "png-lose", "b-win",
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    // `err-win` / `err-lose`: identical 250px thumbnail, HTTP 500 on `size=preview` -> MUST fail closed!
    for aid in ["err-win", "err-lose"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    // Real burst loser `b-lose`: identical 250px thumbnail, subtle distributed luma shift on high-res preview
    Mock::given(method("GET"))
        .and(path("/api/assets/b-lose/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(subtle_burst_png.clone(), "image/png"),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/b-lose/thumbnail"))
        .and(query_param("size", "thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/albums"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&mock_server)
        .await;

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let ready_count = run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
        .await
        .unwrap();
    assert_eq!(
        ready_count, 7,
        "all 7 identical duplicate groups (including Pair 1/3/4 and already_hires PNG override) must be ReadyToMerge while subtle burst and preview-500 stay held"
    );

    let report = state.duplicate_merge_report.read().await.clone().unwrap();
    assert_eq!(report.summary.ready_groups, 7);
    // dup-real-seq-burst is a burst candidate and is no longer double-counted as held back.
    assert_eq!(report.summary.held_back_groups, 1);
    assert_eq!(report.summary.burst_candidate_groups, 1);

    for ready_id in [
        "dup-same-unique-stem",
        "dup-takeout-paren1",
        "dup-asymmetric-exif",
        "dup-pair1-seq-resave",
        "dup-pair3-app-resave",
        "dup-pair4-exif-25s-drift",
        "dup-png-hires-burst",
    ] {
        let entry = report
            .entries
            .iter()
            .find(|e| e.duplicate_id == ready_id)
            .unwrap();
        assert_eq!(entry.verdict, DuplicateMergeVerdict::ReadyToMerge);
    }
    let burst_entry = report
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-real-seq-burst")
        .unwrap();
    assert_eq!(burst_entry.verdict, DuplicateMergeVerdict::HeldBack);
    assert!(burst_entry.burst_candidate);
    assert!(burst_entry.reason.contains("연번 파일명"));
    assert!(burst_entry.reason.contains("고해상도 초고정밀 미달"));

    let err_500_entry = report
        .entries
        .iter()
        .find(|e| e.duplicate_id == "dup-burst-preview-500")
        .unwrap();
    assert_eq!(err_500_entry.verdict, DuplicateMergeVerdict::HeldBack);
    assert!(err_500_entry.reason.contains("연번 파일명"));
    assert!(err_500_entry.reason.contains("고해상도 프리뷰 조회 오류"));

    // 2. Verify Trash Reverse-Audit applies the exact same rules end-to-end:
    //    - `t-notes` (`Notes_180822_050441_069_1(1).jpg`, 20s delta) matches `a-notes` via normalized stem -> SafeDuplicate
    //    - `t-noexif` (EXIF `dateTimeOriginal: null`, `fileCreatedAt` 20s later) matches `a-orig` -> SafeDuplicate
    //    - `t-p4` (25s EXIF drift, identical high-res preview) -> SafeDuplicate via ultra-strict burst override
    //    - `t-seq` (`IMG_5002.jpg`, subtle preview shift) vs `a-seq` (`IMG_5001.jpg`) -> NeedsReview
    //    - `t-p500` (burst-flagged, HTTP 500 on `size=preview`) -> NeedsReview (fail-closed)
    //    - `t-res-burst` (4032x3024 vs 800x600 active + burst) -> NeedsReview (resolution downgrade blocks override)
    use mybox_immich_sync::trash_audit::{run_audit_immich_trash_with_limit, TrashAuditVerdict};
    use wiremock::matchers::body_partial_json;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "t-notes",
                        "originalFileName": "Notes_180822_050441_069_1(1).jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 2560,
                            "fileSizeInByte": 450000,
                            "dateTimeOriginal": "2018-08-22T05:05:01+09:00"
                        }
                    },
                    {
                        "id": "t-noexif",
                        "originalFileName": "kakao_stripped.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-noexif",
                        "fileCreatedAt": "2023-05-01T10:00:20Z",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 350000,
                            "dateTimeOriginal": null
                        }
                    },
                    {
                        "id": "t-p4",
                        "originalFileName": "20181225_021812.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-p4",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 932428,
                            "make": "samsung",
                            "model": "SM-N950N",
                            "dateTimeOriginal": "2018-12-24T17:18:12.027+00:00"
                        }
                    },
                    {
                        "id": "t-p500",
                        "originalFileName": "IMG_8102.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-p500",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2400000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-02T10:00:03Z"
                        }
                    },
                    {
                        "id": "t-res-burst",
                        "originalFileName": "IMG_8202.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-res-burst",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2400000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-03T10:00:03Z"
                        }
                    },
                    {
                        "id": "t-seq",
                        "originalFileName": "IMG_5002.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-seq",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2400000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-04T10:00:03Z"
                        }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "a-notes",
                        "originalFileName": "Notes_180822_050441_069_1.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 1440,
                            "exifImageHeight": 2560,
                            "fileSizeInByte": 900000,
                            "dateTimeOriginal": "2018-08-22T05:04:41+09:00"
                        }
                    },
                    {
                        "id": "a-orig",
                        "originalFileName": "orig_camera.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-noexif",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 3000000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "a-p4",
                        "originalFileName": "3472392193379624237_20231225155639119.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-p4",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 3350667,
                            "make": "samsung",
                            "model": "SM-N950N",
                            "dateTimeOriginal": "2018-12-24T17:17:47+00:00"
                        }
                    },
                    {
                        "id": "a-p500",
                        "originalFileName": "IMG_8101.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-p500",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2500000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-02T10:00:00Z"
                        }
                    },
                    {
                        "id": "a-res-burst",
                        "originalFileName": "IMG_8201.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-res-burst",
                        "exifInfo": {
                            "exifImageWidth": 800,
                            "exifImageHeight": 600,
                            "fileSizeInByte": 150000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-03T10:00:00Z"
                        }
                    },
                    {
                        "id": "a-seq",
                        "originalFileName": "IMG_5001.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-ta-seq",
                        "exifInfo": {
                            "exifImageWidth": 4032,
                            "exifImageHeight": 3024,
                            "fileSizeInByte": 2500000,
                            "make": "Apple",
                            "dateTimeOriginal": "2023-05-04T10:00:00Z"
                        }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    for aid in [
        "t-notes",
        "a-notes",
        "t-noexif",
        "a-orig",
        "t-p4",
        "a-p4",
        "t-res-burst",
        "a-res-burst",
        "a-seq",
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    // `t-p500` / `a-p500`: burst-flagged identical thumbnail, HTTP 500 on `size=preview` -> fail-closed NeedsReview!
    for aid in ["t-p500", "a-p500"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    // `t-seq` (real sequential burst): subtle preview shift -> stays NeedsReview!
    Mock::given(method("GET"))
        .and(path("/api/assets/t-seq/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(subtle_burst_png.clone(), "image/png"),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/t-seq/thumbnail"))
        .and(query_param("size", "thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
        .mount(&mock_server)
        .await;

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 3);

    let audit_report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(audit_report.summary.safe_duplicate, 3);
    assert_eq!(audit_report.summary.needs_review, 3);
    for safe_id in ["t-notes", "t-noexif", "t-p4"] {
        assert_eq!(
            audit_report
                .entries
                .iter()
                .find(|e| e.trashed.id == safe_id)
                .unwrap()
                .verdict,
            TrashAuditVerdict::SafeDuplicate,
            "expected {} to be SafeDuplicate",
            safe_id
        );
    }
    let seq_audit = audit_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-seq")
        .unwrap();
    assert_eq!(seq_audit.verdict, TrashAuditVerdict::NeedsReview);
    assert!(seq_audit.reason.contains("연번 파일명"));
    assert!(seq_audit.reason.contains("고해상도 초고정밀 미달"));

    let p500_audit = audit_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-p500")
        .unwrap();
    assert_eq!(p500_audit.verdict, TrashAuditVerdict::NeedsReview);
    assert!(p500_audit.reason.contains("연번 파일명"));
    assert!(p500_audit.reason.contains("고해상도 프리뷰 조회 오류"));

    let res_burst_audit = audit_report
        .entries
        .iter()
        .find(|e| e.trashed.id == "t-res-burst")
        .unwrap();
    assert_eq!(res_burst_audit.verdict, TrashAuditVerdict::NeedsReview);
    assert!(res_burst_audit.reason.contains("고해상도"));
}

#[tokio::test]
async fn test_audit_immich_trash_ignores_offline_active_assets() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{run_audit_immich_trash_with_limit, TrashAuditVerdict};
    use std::io::Cursor;
    use wiremock::matchers::body_partial_json;

    let mut img = RgbImage::new(160, 120);
    for y in 0..120u32 {
        for x in 0..160u32 {
            let r = if y < 40 { 40 } else { 200 };
            let g = if x < 80 { 120 } else { 60 };
            img.put_pixel(x, y, Rgb([r, g, ((x + y) % 255) as u8]));
        }
    }
    let mut cur = Cursor::new(Vec::new());
    img.write_to(&mut cur, ImageFormat::Png).unwrap();
    let png_bytes = cur.into_inner();

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_offline_guard.db");

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [{
                    "id": "trashed-only-healthy",
                    "originalFileName": "IMG_9001.jpg",
                    "isTrashed": true,
                    "type": "IMAGE",
                    "duplicateId": "dup-offline",
                    "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
                }],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    // Active asset shares identical duplicateId/stem/size, but `isOffline: true`
    let offline_active_meta = json!({
        "id": "active-offline",
        "originalFileName": "IMG_9001.jpg",
        "isTrashed": false,
        "isOffline": true,
        "type": "IMAGE",
        "duplicateId": "dup-offline",
        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
    });
    // Smart Search response intentionally OMITS `isOffline` so `ActiveImageIndex::offline_ids`
    // cross-checking is proven to block the bypass!
    let offline_active_smart_no_field = json!({
        "id": "active-offline",
        "originalFileName": "IMG_9001.jpg",
        "isTrashed": false,
        "type": "IMAGE",
        "duplicateId": "dup-offline",
        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000 }
    });

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [offline_active_meta], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [offline_active_smart_no_field], "nextPage": null }
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Cached thumbnails/previews exist for both so any `isOffline` filter regression would pass
    // visual checks and attempt permanent deletion!
    for aid in ["trashed-only-healthy", "active-offline"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(png_bytes.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }

    // Permanent delete MUST never be invoked when the only active match is offline
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, false, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 0);

    let report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(report.entries.len(), 1);
    assert_eq!(report.entries[0].verdict, TrashAuditVerdict::NoMatch);
    assert!(report.entries[0].matched.is_none());
    assert_eq!(report.summary.smart_search_hits, 0);
    assert_eq!(report.summary.smart_search_fallback, 1);
}

#[tokio::test]
async fn test_audit_immich_trash_execute_holds_when_matched_goes_offline_on_live_reverify() {
    use mybox_immich_sync::trash_audit::{
        load_report, run_audit_immich_trash_with_limit, save_report, TrashAuditAssetSummary,
        TrashAuditEntry, TrashAuditReport, TrashAuditResolution, TrashAuditSummary,
        TrashAuditVerdict, TRASH_AUDIT_POLICY_VERSION,
    };

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_live_reverify_offline.db");
    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let seeded_report = TrashAuditReport {
        generated_at: "2026-12-16T00:00:00Z".to_string(),
        immich_url: cfg.immich_url.clone(),
        policy_version: TRASH_AUDIT_POLICY_VERSION,
        summary: TrashAuditSummary {
            total_trashed_images: 1,
            safe_duplicate: 1,
            pending_safe_duplicate: 1,
            ..Default::default()
        },
        entries: vec![TrashAuditEntry {
            trashed: TrashAuditAssetSummary {
                id: "t-live-offline".to_string(),
                original_file_name: "IMG_7777.jpg".to_string(),
                media_kind: "IMAGE".to_string(),
                width: Some(4032),
                height: Some(3024),
                file_size: Some(2_000_000),
                capture_time: None,
                duration_secs: None,
                live_photo_video_id: None,
                duplicate_id: None,
            },
            matched: Some(TrashAuditAssetSummary {
                id: "a-went-offline".to_string(),
                original_file_name: "IMG_7777.heic".to_string(),
                media_kind: "IMAGE".to_string(),
                width: Some(4032),
                height: Some(3024),
                file_size: Some(2_500_000),
                capture_time: None,
                duration_secs: None,
                live_photo_video_id: None,
                duplicate_id: None,
            }),
            verdict: TrashAuditVerdict::SafeDuplicate,
            resolution: TrashAuditResolution::Pending,
            match_source: Some("duplicate_id".to_string()),
            dhash_distance: Some(0),
            similarity_score: Some(0.999),
            chroma_mae: Some(0.002),
            max_patch_mae: Some(0.004),
            p98_luma_diff: Some(0.008),
            aspect_ratio_diff: Some(0.0),
            reason: "cached".to_string(),
        }],
    };
    save_report(&cfg.trash_audit_report_path(), &seeded_report).unwrap();
    *state.trash_audit_report.write().await = Some(seeded_report);

    Mock::given(method("GET"))
        .and(path("/api/assets/t-live-offline"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "t-live-offline",
            "originalFileName": "IMG_7777.jpg",
            "isTrashed": true,
            "isOffline": false,
            "type": "IMAGE"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/assets/a-went-offline"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "a-went-offline",
            "originalFileName": "IMG_7777.heic",
            "isTrashed": false,
            "isOffline": true,
            "type": "IMAGE"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let deleted = run_audit_immich_trash_with_limit(state.clone(), cfg.clone(), false, None)
        .await
        .unwrap();
    assert_eq!(deleted, 0);

    let updated = load_report(&cfg.trash_audit_report_path()).unwrap();
    assert_eq!(updated.entries.len(), 1);
    assert_eq!(updated.entries[0].verdict, TrashAuditVerdict::NeedsReview);
    assert!(updated.entries[0].reason.contains("오프라인"));
    assert_eq!(updated.summary.safe_duplicate, 0);
    assert_eq!(updated.summary.needs_review, 1);
}

#[tokio::test]
async fn test_audit_immich_trash_large_duplicate_group_does_not_starve_stem_or_smart_search() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{run_audit_immich_trash_with_limit, TrashAuditVerdict};
    use std::io::Cursor;
    use wiremock::matchers::body_partial_json;

    fn encode_png(img: &RgbImage) -> Vec<u8> {
        let mut cur = Cursor::new(Vec::new());
        img.write_to(&mut cur, ImageFormat::Png).unwrap();
        cur.into_inner()
    }

    let mut target_img = RgbImage::new(160, 120);
    let mut noise_img = RgbImage::new(160, 120);
    for y in 0..120u32 {
        for x in 0..160u32 {
            let r = if y < 40 { 35 } else { 210 };
            let g = if x < 80 { 140 } else { 55 };
            target_img.put_pixel(x, y, Rgb([r, g, ((x * 2 + y) % 255) as u8]));
            let checker = ((x / 12) + (y / 12)) % 2 == 0;
            noise_img.put_pixel(
                x,
                y,
                if checker {
                    Rgb([250, 20, 210])
                } else {
                    Rgb([10, 25, 35])
                },
            );
        }
    }
    let target_png = encode_png(&target_img);
    let noise_png = encode_png(&noise_img);

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_mega_dup.db");

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [{
                    "id": "t-mega",
                    "originalFileName": "KakaoTalk_20250501_120000.jpg",
                    "isTrashed": true,
                    "type": "IMAGE",
                    "duplicateId": "dup-mega",
                    "exifInfo": {
                        "exifImageWidth": 1080,
                        "exifImageHeight": 1920,
                        "fileSizeInByte": 400000,
                        "dateTimeOriginal": "2025-05-01T12:00:00Z"
                    }
                }],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    // 5 unrelated active members in `dup-mega`, 5 unrelated SmartSearch hits, and the real stem match
    let mut active_items = Vec::new();
    for i in 0..5 {
        active_items.push(json!({
            "id": format!("dup-noise-{}", i),
            "originalFileName": format!("SMS_other_{}.png", i),
            "isTrashed": false,
            "isOffline": false,
            "type": "IMAGE",
            "duplicateId": "dup-mega",
            "exifInfo": {
                "exifImageWidth": 1080,
                "exifImageHeight": 2340,
                "fileSizeInByte": 300000,
                "dateTimeOriginal": format!("2024-01-0{}T09:00:00Z", i + 1)
            }
        }));
    }
    let mut smart_items = Vec::new();
    for i in 0..5 {
        let item = json!({
            "id": format!("smart-noise-{}", i),
            "originalFileName": format!("Random_chat_{}.png", i),
            "isTrashed": false,
            "isOffline": false,
            "type": "IMAGE",
            "exifInfo": {
                "exifImageWidth": 1080,
                "exifImageHeight": 2340,
                "fileSizeInByte": 310000,
                "dateTimeOriginal": format!("2024-02-0{}T09:00:00Z", i + 1)
            }
        });
        active_items.push(item.clone());
        smart_items.push(item);
    }
    active_items.push(json!({
        "id": "a-real-stem",
        "originalFileName": "KakaoTalk_20250501_120000.png",
        "isTrashed": false,
        "isOffline": false,
        "type": "IMAGE",
        "exifInfo": {
            "exifImageWidth": 1080,
            "exifImageHeight": 1920,
            "fileSizeInByte": 450000,
            "dateTimeOriginal": "2025-05-01T12:00:00Z"
        }
    }));

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": active_items, "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": smart_items, "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    for aid in ["t-mega", "a-real-stem"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(target_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(target_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    for i in 0..5 {
        for aid in [format!("dup-noise-{}", i), format!("smart-noise-{}", i)] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(noise_png.clone(), "image/png"),
                )
                .mount(&mock_server)
                .await;
        }
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 1);

    let report = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(report.entries.len(), 1);
    assert_eq!(report.entries[0].verdict, TrashAuditVerdict::SafeDuplicate);
    assert_eq!(
        report.entries[0].matched.as_ref().map(|m| m.id.as_str()),
        Some("a-real-stem")
    );
}

#[tokio::test]
async fn test_audit_immich_trash_video_verification_checksum_live_photo_and_regression_guards() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{
        run_audit_immich_trash_with_limit, TrashAuditResolution, TrashAuditVerdict,
    };
    use std::io::Cursor;
    use wiremock::matchers::{body_json, body_partial_json, query_param};

    fn make_frame(seed: u8, w: u32, h: u32) -> Vec<u8> {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let px = if seed == 1 {
                    if fy < 0.45 {
                        Rgb([35, (120.0 + fx * 110.0) as u8, 225])
                    } else if fx < 0.5 {
                        Rgb([205, 55, 45])
                    } else {
                        Rgb([45, 165, 65])
                    }
                } else {
                    let stripe = if ((x / 12) + (y / 12)) % 2 == 0 { 230 } else { 25 };
                    Rgb([stripe, 30, 255 - stripe])
                };
                img.put_pixel(x, y, px);
            }
        }
        let mut cur = Cursor::new(Vec::new());
        img.write_to(&mut cur, ImageFormat::Png).unwrap();
        cur.into_inner()
    }

    let frame1 = make_frame(1, 160, 120);
    let frame2 = make_frame(2, 160, 120);
    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_video_audit.db");

    let ck_same = "0123456789abcdef0123456789abcdef01234567";
    let ck_lp = "fedcba9876543210fedcba9876543210fedcba98";

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "withDeleted": true,
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "v-trashed-checksum",
                        "originalFileName": "CLIP_1001_dup.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "checksum": ck_same,
                        "duration": "0:00:15.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 12000000 }
                    },
                    {
                        "id": "v-trashed-visual",
                        "originalFileName": "CLIP_2002.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "checksum": "1111111111111111111111111111111111111111",
                        "duplicateId": "dup-vid-visual",
                        "duration": "0:00:20.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 14000000 }
                    },
                    {
                        "id": "v-trashed-longer",
                        "originalFileName": "CLIP_3003.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duplicateId": "dup-vid-longer",
                        "duration": "0:00:35.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 25000000 }
                    },
                    {
                        "id": "v-trashed-livephoto",
                        "originalFileName": "IMG_4004.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "checksum": ck_lp,
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 3000000 }
                    },
                    {
                        "id": "v-trashed-solo",
                        "originalFileName": "SOLO_5005.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duration": "0:00:12.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 8000000 }
                    },
                    {
                        "id": "v-trashed-stacked-lp-solo",
                        "originalFileName": "IMG_6006.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 2500000 }
                    },
                    {
                        "id": "t-trashed-review-lp-still",
                        "originalFileName": "IMG_7007.HEIC",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "livePhotoVideoId": "v-trashed-companion-of-review",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2500000 }
                    },
                    {
                        "id": "v-trashed-companion-of-review",
                        "originalFileName": "IMG_7007.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 2600000 }
                    },
                    {
                        "id": "v-trashed-preview-500",
                        "originalFileName": "CLIP_8008.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duplicateId": "dup-vid-p500",
                        "duration": "0:00:18.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                    },
                    {
                        "id": "t-trashed-rr-lp-still",
                        "originalFileName": "IMG_8100.HEIC",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-img-rr-lp",
                        "livePhotoVideoId": "v-trashed-companion-of-rr",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 3500000 }
                    },
                    {
                        "id": "v-trashed-companion-of-rr",
                        "originalFileName": "IMG_8100.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "checksum": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 2600000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // Active images include a Live Photo referencing `v-trashed-livephoto`
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE",
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "IMAGE",
            "withStacked": true
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "active-livephoto-still",
                        "originalFileName": "IMG_4004.HEIC",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "livePhotoVideoId": "v-trashed-livephoto"
                    },
                    {
                        "id": "active-stacked-livephoto-still",
                        "originalFileName": "IMG_6006.HEIC",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "stack": { "id": "stack-1", "assetCount": 2 },
                        "livePhotoVideoId": "v-trashed-stacked-lp-solo"
                    },
                    {
                        "id": "active-rr-lp-lowres",
                        "originalFileName": "IMG_8100.JPG",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-img-rr-lp",
                        "exifInfo": { "exifImageWidth": 800, "exifImageHeight": 600, "fileSizeInByte": 300000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    // Active videos
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "VIDEO",
            "visibility": "archive"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({
            "isTrashed": false,
            "type": "VIDEO"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "v-active-checksum",
                        "originalFileName": "CLIP_1001.mp4",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "checksum": ck_same,
                        "duration": "0:00:15.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 12000000 }
                    },
                    {
                        "id": "v-active-visual",
                        "originalFileName": "CLIP_2002.mov",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "checksum": "2222222222222222222222222222222222222222",
                        "duplicateId": "dup-vid-visual",
                        "duration": "0:00:20.200",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 15000000 }
                    },
                    {
                        "id": "v-active-shorter",
                        "originalFileName": "CLIP_3003.mp4",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "duplicateId": "dup-vid-longer",
                        "duration": "0:00:33.500",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                    },
                    {
                        "id": "v-active-lp-copy",
                        "originalFileName": "IMG_4004_copy.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "checksum": ck_lp,
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 3000000 }
                    },
                    {
                        "id": "v-active-companion-copy",
                        "originalFileName": "IMG_7007_copy.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 2600000 }
                    },
                    {
                        "id": "v-active-preview-500",
                        "originalFileName": "CLIP_8008.mp4",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "duplicateId": "dup-vid-p500",
                        "duration": "0:00:18.000",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                    },
                    {
                        "id": "v-active-rr-companion-copy",
                        "originalFileName": "IMG_8100_copy.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "checksum": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "duration": "0:00:03.000",
                        "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 2600000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    for aid in [
        "v-trashed-checksum",
        "v-active-checksum",
        "v-trashed-visual",
        "v-active-visual",
        "v-trashed-longer",
        "v-active-shorter",
        "v-trashed-livephoto",
        "v-active-lp-copy",
        "t-trashed-rr-lp-still",
        "active-rr-lp-lowres",
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(frame1.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(frame1.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/assets/v-trashed-solo/thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(frame2.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/t-trashed-review-lp-still/thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(frame2, "image/png"))
        .mount(&mock_server)
        .await;
    for aid in ["v-trashed-preview-500", "v-active-preview-500"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(frame1.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg.clone(), true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 2);

    let rep = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(rep.summary.total_trashed_images, 2);
    assert_eq!(rep.summary.total_trashed_videos, 9);
    assert_eq!(rep.summary.safe_duplicate, 2);
    assert_eq!(rep.summary.restore_recommended, 5);
    assert_eq!(rep.summary.pending_restore_recommended, 5);
    assert_eq!(rep.summary.needs_review, 2);
    assert_eq!(rep.summary.no_match, 2);

    let find = |id: &str| rep.entries.iter().find(|e| e.trashed.id == id).unwrap();
    assert_eq!(find("v-trashed-checksum").verdict, TrashAuditVerdict::SafeDuplicate);
    assert_eq!(find("v-trashed-checksum").match_source.as_deref(), Some("checksum"));
    assert_eq!(find("v-trashed-visual").verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(find("v-trashed-visual").reason.contains("고해상도 프리뷰 정밀 검증 통과"));
    assert_eq!(find("v-trashed-longer").verdict, TrashAuditVerdict::RestoreRecommended);
    assert!(find("v-trashed-longer").reason.contains("재생시간 역전"));
    assert_eq!(find("v-trashed-livephoto").verdict, TrashAuditVerdict::RestoreRecommended);
    assert!(find("v-trashed-livephoto").reason.contains("라이브포토"));
    assert_eq!(find("v-trashed-stacked-lp-solo").verdict, TrashAuditVerdict::RestoreRecommended);
    assert!(find("v-trashed-stacked-lp-solo").reason.contains("라이브포토"));
    assert!(find("v-trashed-stacked-lp-solo").matched.is_none());
    assert_eq!(find("v-trashed-companion-of-review").verdict, TrashAuditVerdict::NeedsReview);
    assert!(find("v-trashed-companion-of-review").reason.contains("라이브포토"));
    assert!(find("v-trashed-companion-of-review").reason.contains("자동 삭제 보호 보류"));
    assert_eq!(find("t-trashed-rr-lp-still").verdict, TrashAuditVerdict::RestoreRecommended);
    assert_eq!(find("v-trashed-companion-of-rr").verdict, TrashAuditVerdict::RestoreRecommended);
    assert!(find("v-trashed-companion-of-rr").reason.contains("라이브포토"));
    assert_eq!(find("v-trashed-preview-500").verdict, TrashAuditVerdict::NeedsReview);
    assert!(find("v-trashed-preview-500").reason.contains("고해상도 프리뷰"));
    assert_eq!(find("v-trashed-solo").verdict, TrashAuditVerdict::NoMatch);

    // Execute mode deletes ONLY `v-trashed-checksum` and `v-trashed-visual`
    for (id, is_trashed) in [
        ("v-trashed-checksum", true),
        ("v-active-checksum", false),
        ("v-trashed-visual", true),
        ("v-active-visual", false),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}", id)))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "id": id, "isTrashed": is_trashed })),
            )
            .expect(1)
            .mount(&mock_server)
            .await;
    }

    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .and(body_json(json!({
            "ids": ["v-trashed-checksum", "v-trashed-visual"],
            "force": true
        })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let deleted = run_audit_immich_trash_with_limit(state.clone(), cfg, false, None)
        .await
        .unwrap();
    assert_eq!(deleted, 2);

    let after = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(after.summary.deleted_count, 2);
    assert_eq!(
        after.entries.iter().find(|e| e.trashed.id == "v-trashed-livephoto").unwrap().resolution,
        TrashAuditResolution::Pending
    );
    assert_eq!(
        after.entries.iter().find(|e| e.trashed.id == "v-trashed-companion-of-review").unwrap().resolution,
        TrashAuditResolution::Pending
    );
}

#[tokio::test]
async fn test_audit_immich_trash_smart_merge_v7_image_parity_and_preview_retry() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{run_audit_immich_trash_with_limit, TrashAuditVerdict};
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use wiremock::matchers::{body_partial_json, query_param};

    fn make_natural_photo(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let r = (30.0 + fx * 190.0 + ((y as f32 * 0.13).sin() * 20.0)).clamp(0.0, 255.0) as u8;
                let g = (40.0 + fy * 170.0 + ((x as f32 * 0.11).cos() * 20.0)).clamp(0.0, 255.0) as u8;
                let b = (180.0 - fx * 90.0 + (((x + y) as f32 * 0.07).sin() * 25.0)).clamp(0.0, 255.0) as u8;
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    fn encode_png(img: &RgbImage) -> Vec<u8> {
        let mut cur = Cursor::new(Vec::new());
        img.write_to(&mut cur, ImageFormat::Png).unwrap();
        cur.into_inner()
    }

    let base = make_natural_photo(240, 180);
    let rot90 = image::imageops::rotate90(&base);
    let cropped = image::imageops::crop_imm(&base, 30, 0, 180, 180).to_image();

    let base_png = encode_png(&base);
    let rot_png = encode_png(&rot90);
    let crop_png = encode_png(&cropped);

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_v7_parity.db");

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true, "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "t-rot",
                        "originalFileName": "IMG_101.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-rot",
                        "exifInfo": { "exifImageWidth": 3024, "exifImageHeight": 4032, "fileSizeInByte": 1500000, "make": "Apple", "dateTimeOriginal": "2025-06-01T10:00:00Z" }
                    },
                    {
                        "id": "t-crop",
                        "originalFileName": "IMG_202_crop.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-crop",
                        "exifInfo": { "exifImageWidth": 3024, "exifImageHeight": 3024, "fileSizeInByte": 1400000, "make": "Apple", "dateTimeOriginal": "2025-06-02T10:00:00Z" }
                    },
                    {
                        "id": "t-rev-full",
                        "originalFileName": "IMG_303.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-rev",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000, "make": "Apple", "dateTimeOriginal": "2025-06-03T10:00:00Z" }
                    },
                    {
                        "id": "t-png-first",
                        "originalFileName": "SHOT_404.png",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-png",
                        "exifInfo": { "exifImageWidth": 1080, "exifImageHeight": 2340, "fileSizeInByte": 500000 }
                    },
                    {
                        "id": "t-retry-ok",
                        "originalFileName": "IMG_505.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-retry",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1800000, "make": "Apple", "dateTimeOriginal": "2025-06-05T10:00:00Z" }
                    },
                    {
                        "id": "t-404-no-retry",
                        "originalFileName": "IMG_606.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-404",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 1800000, "make": "Apple", "dateTimeOriginal": "2025-06-06T10:00:00Z" }
                    },
                    {
                        "id": "t-mix-jpg",
                        "originalFileName": "MIX_707.jpg",
                        "isTrashed": true,
                        "type": "IMAGE",
                        "duplicateId": "dup-mix",
                        "exifInfo": { "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 1200000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    // Active video search MUST NOT be called when zero trashed videos exist.
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "type": "VIDEO" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .expect(0)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "a-rot-orig",
                        "originalFileName": "IMG_101.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-rot",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2000000, "make": "Apple", "dateTimeOriginal": "2025-06-01T10:00:00Z" }
                    },
                    {
                        "id": "a-crop-full",
                        "originalFileName": "IMG_202.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-crop",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2200000, "make": "Apple", "dateTimeOriginal": "2025-06-02T10:00:00Z" }
                    },
                    {
                        "id": "a-rev-crop",
                        "originalFileName": "IMG_303_crop.jpg",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-rev",
                        "exifInfo": { "exifImageWidth": 3024, "exifImageHeight": 3024, "fileSizeInByte": 1400000, "make": "Apple", "dateTimeOriginal": "2025-06-03T10:00:00Z" }
                    },
                    {
                        "id": "a-png-first",
                        "originalFileName": "SHOT_404.png",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-png",
                        "exifInfo": { "exifImageWidth": 1080, "exifImageHeight": 2340, "fileSizeInByte": 550000 }
                    },
                    {
                        "id": "a-retry-ok",
                        "originalFileName": "IMG_505.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-retry",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2100000, "make": "Apple", "dateTimeOriginal": "2025-06-05T10:00:00Z" }
                    },
                    {
                        "id": "a-404-no-retry",
                        "originalFileName": "IMG_606.heic",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-404",
                        "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 2100000, "make": "Apple", "dateTimeOriginal": "2025-06-06T10:00:00Z" }
                    },
                    {
                        "id": "a-mix-png",
                        "originalFileName": "MIX_707.png",
                        "isTrashed": false,
                        "type": "IMAGE",
                        "duplicateId": "dup-mix",
                        "exifInfo": { "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 1500000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    // Rotation, crop, reverse-crop pairs
    for (aid, body) in [
        ("t-rot", rot_png.clone()),
        ("a-rot-orig", base_png.clone()),
        ("t-crop", crop_png.clone()),
        ("a-crop-full", base_png.clone()),
        ("t-rev-full", base_png.clone()),
        ("a-rev-crop", crop_png.clone()),
        ("t-retry-ok", base_png.clone()),
        ("a-retry-ok", base_png.clone()),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        if aid != "t-retry-ok" {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .and(query_param("size", "preview"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body, "image/png"))
                .mount(&mock_server)
                .await;
        }
    }

    // PNG / tall image: ONLY serve `size=preview` (thumbnail returns 500) to prove preview-first!
    for aid in ["t-png-first", "a-png-first"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&mock_server)
            .await;
    }

    // `t-retry-ok` preview returns 500 on 1st attempt, then 200 on retry
    let retry_counter = Arc::new(AtomicUsize::new(0));
    let retry_counter_clone = Arc::clone(&retry_counter);
    let retry_png = base_png.clone();
    Mock::given(method("GET"))
        .and(path("/api/assets/t-retry-ok/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(move |_req: &wiremock::Request| {
            let n = retry_counter_clone.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                ResponseTemplate::new(500)
            } else {
                ResponseTemplate::new(200).set_body_raw(retry_png.clone(), "image/png")
            }
        })
        .expect(2)
        .mount(&mock_server)
        .await;

    // `t-404-no-retry` preview returns 404 ONCE (must NOT be retried!)
    Mock::given(method("GET"))
        .and(path("/api/assets/t-404-no-retry/thumbnail"))
        .and(query_param("size", "thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/t-404-no-retry/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-404-no-retry/thumbnail"))
        .and(query_param("size", "thumbnail"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/a-404-no-retry/thumbnail"))
        .and(query_param("size", "preview"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
        .mount(&mock_server)
        .await;

    // Mixed JPG↔PNG pair: symmetric 1st-pass preview-first fetches `size=preview` for BOTH!
    for aid in ["t-mix-jpg", "a-mix-png"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&mock_server)
            .await;
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 6);

    let rep = state.trash_audit_report.read().await.clone().unwrap();
    let find = |id: &str| rep.entries.iter().find(|e| e.trashed.id == id).unwrap();
    assert_eq!(find("t-rot").verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(find("t-rot").reason.contains("회전 사본"));
    assert_eq!(find("t-crop").verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(find("t-crop").reason.contains("크롭·테두리 잘림 사본"));
    assert_ne!(find("t-rev-full").verdict, TrashAuditVerdict::SafeDuplicate);
    assert_eq!(find("t-png-first").verdict, TrashAuditVerdict::SafeDuplicate);
    assert_eq!(find("t-retry-ok").verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(find("t-retry-ok").reason.contains("고해상도 프리뷰 정밀 검증 통과"));
    assert_eq!(find("t-404-no-retry").verdict, TrashAuditVerdict::SafeDuplicate);
    assert_eq!(find("t-mix-jpg").verdict, TrashAuditVerdict::SafeDuplicate);
}

#[tokio::test]
async fn test_single_restore_live_photo_downgrades_pending_companion_video() {
    use mybox_immich_sync::trash_audit::{
        execute_single_trash_action, TrashAuditAssetSummary, TrashAuditEntry, TrashAuditReport,
        TrashAuditResolution, TrashAuditSummary, TrashAuditVerdict, TrashSingleAction,
        TRASH_AUDIT_POLICY_VERSION,
    };

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("restore_lp_guard.db");
    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let mut report = TrashAuditReport {
        generated_at: "2026-12-25T00:00:00Z".to_string(),
        immich_url: cfg.immich_url.clone(),
        policy_version: TRASH_AUDIT_POLICY_VERSION,
        summary: TrashAuditSummary::default(),
        entries: vec![
            TrashAuditEntry {
                trashed: TrashAuditAssetSummary {
                    id: "lp-still".to_string(),
                    original_file_name: "IMG_9001.HEIC".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(4032),
                    height: Some(3024),
                    file_size: Some(2_000_000),
                    capture_time: None,
                    duration_secs: None,
                    live_photo_video_id: Some("lp-mov".to_string()),
                    duplicate_id: None,
                },
                matched: None,
                verdict: TrashAuditVerdict::NeedsReview,
                resolution: TrashAuditResolution::Pending,
                match_source: None,
                dhash_distance: None,
                similarity_score: None,
                chroma_mae: None,
                max_patch_mae: None,
                p98_luma_diff: None,
                aspect_ratio_diff: None,
                reason: "review".to_string(),
            },
            TrashAuditEntry {
                trashed: TrashAuditAssetSummary {
                    id: "lp-mov".to_string(),
                    original_file_name: "IMG_9001.MOV".to_string(),
                    media_kind: "VIDEO".to_string(),
                    width: Some(1440),
                    height: Some(1920),
                    file_size: Some(3_000_000),
                    capture_time: None,
                    duration_secs: Some(3.0),
                    live_photo_video_id: None,
                    duplicate_id: None,
                },
                matched: Some(TrashAuditAssetSummary {
                    id: "lp-mov-active".to_string(),
                    original_file_name: "IMG_9001_copy.MOV".to_string(),
                    media_kind: "VIDEO".to_string(),
                    width: Some(1440),
                    height: Some(1920),
                    file_size: Some(3_000_000),
                    capture_time: None,
                    duration_secs: Some(3.0),
                    live_photo_video_id: None,
                    duplicate_id: None,
                }),
                verdict: TrashAuditVerdict::SafeDuplicate,
                resolution: TrashAuditResolution::Pending,
                match_source: Some("checksum".to_string()),
                dhash_distance: None,
                similarity_score: None,
                chroma_mae: None,
                max_patch_mae: None,
                p98_luma_diff: None,
                aspect_ratio_diff: None,
                reason: "checksum".to_string(),
            },
        ],
    };
    report.recompute_summary();
    *state.trash_audit_report.write().await = Some(report);

    Mock::given(method("POST"))
        .and(path("/api/trash/restore/assets"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "count": 1 })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let res = execute_single_trash_action(&state, "lp-still", TrashSingleAction::Restore)
        .await
        .unwrap();
    assert_eq!(res.resolution, TrashAuditResolution::Restored);

    let updated = state.trash_audit_report.read().await.clone().unwrap();
    let mov = updated.entries.iter().find(|e| e.trashed.id == "lp-mov").unwrap();
    assert_eq!(mov.verdict, TrashAuditVerdict::RestoreRecommended);
    assert!(mov.reason.contains("라이브포토"));
    assert_eq!(updated.summary.pending_safe_duplicate, 0);
    assert_eq!(updated.summary.restore_recommended, 1);
    assert_eq!(updated.summary.pending_restore_recommended, 1);
}

#[tokio::test]
async fn test_audit_immich_trash_bulk_restore_recommended_restores_only_recommended_items() {
    use mybox_immich_sync::trash_audit::{
        load_report, run_restore_recommended_trash_with_limit, save_report, TrashAuditAssetSummary,
        TrashAuditEntry, TrashAuditReport, TrashAuditResolution, TrashAuditSummary,
        TrashAuditVerdict, TRASH_AUDIT_POLICY_VERSION,
    };
    use wiremock::matchers::body_json;

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("bulk_restore_rec.db");
    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let make_entry = |id: &str, name: &str, kind: &str, verdict: TrashAuditVerdict| TrashAuditEntry {
        trashed: TrashAuditAssetSummary {
            id: id.to_string(),
            original_file_name: name.to_string(),
            media_kind: kind.to_string(),
            width: Some(1920),
            height: Some(1080),
            file_size: Some(20_000_000),
            capture_time: None,
            duration_secs: (kind == "VIDEO").then_some(15.0),
            live_photo_video_id: None,
            duplicate_id: None,
        },
        matched: None,
        verdict,
        resolution: TrashAuditResolution::Pending,
        match_source: None,
        dhash_distance: None,
        similarity_score: None,
        chroma_mae: None,
        max_patch_mae: None,
        p98_luma_diff: None,
        aspect_ratio_diff: None,
        reason: "seeded".to_string(),
    };

    let mut report = TrashAuditReport {
        generated_at: "2026-12-25T00:00:00Z".to_string(),
        immich_url: cfg.immich_url.clone(),
        policy_version: TRASH_AUDIT_POLICY_VERSION,
        summary: TrashAuditSummary::default(),
        entries: vec![
            make_entry("rr-ok", "ORIG.mp4", "VIDEO", TrashAuditVerdict::RestoreRecommended),
            make_entry("rr-already", "RESTORED.mp4", "VIDEO", TrashAuditVerdict::RestoreRecommended),
            make_entry("rr-gone", "DELETED.mp4", "VIDEO", TrashAuditVerdict::RestoreRecommended),
            make_entry("nr-hold", "AMBIG.mp4", "VIDEO", TrashAuditVerdict::NeedsReview),
            make_entry("sd-dup", "DUP.mp4", "VIDEO", TrashAuditVerdict::SafeDuplicate),
        ],
    };
    report.recompute_summary();
    save_report(&cfg.trash_audit_report_path(), &report).unwrap();
    *state.trash_audit_report.write().await = Some(report);

    Mock::given(method("GET"))
        .and(path("/api/assets/rr-ok"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "rr-ok", "isTrashed": true })))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/rr-already"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "rr-already", "isTrashed": false })))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/rr-gone"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/trash/restore/assets"))
        .and(body_json(json!({ "ids": ["rr-ok"] })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "count": 1 })))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/assets"))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&mock_server)
        .await;

    let restored = run_restore_recommended_trash_with_limit(state.clone(), cfg.clone(), false, None)
        .await
        .unwrap();
    assert_eq!(restored, 1);

    let after = load_report(&cfg.trash_audit_report_path()).unwrap();
    let find = |id: &str| after.entries.iter().find(|e| e.trashed.id == id).unwrap();
    assert_eq!(find("rr-ok").resolution, TrashAuditResolution::Restored);
    assert_eq!(find("rr-already").resolution, TrashAuditResolution::Restored);
    assert_eq!(find("rr-gone").resolution, TrashAuditResolution::Deleted);
    assert_eq!(find("nr-hold").resolution, TrashAuditResolution::Pending);
    assert_eq!(find("sd-dup").resolution, TrashAuditResolution::Pending);
    assert_eq!(after.summary.pending_restore_recommended, 0);
    assert_eq!(after.summary.restored_count, 2);
    assert_eq!(after.summary.deleted_count, 1);
}

#[tokio::test]
async fn test_audit_immich_trash_bulk_restore_recommended_edge_cases_and_companion_upgrade() {
    use mybox_immich_sync::trash_audit::{
        execute_single_trash_action, load_report, run_restore_recommended_trash_with_limit,
        save_report, TrashAuditAssetSummary, TrashAuditEntry, TrashAuditReport,
        TrashAuditResolution, TrashAuditSummary, TrashAuditVerdict, TrashSingleAction,
        TRASH_AUDIT_POLICY_VERSION,
    };
    use wiremock::matchers::body_partial_json;

    let make_entry = |id: &str, name: &str, kind: &str, verdict: TrashAuditVerdict, lp_vid: Option<&str>| {
        TrashAuditEntry {
            trashed: TrashAuditAssetSummary {
                id: id.to_string(),
                original_file_name: name.to_string(),
                media_kind: kind.to_string(),
                width: Some(1920),
                height: Some(1080),
                file_size: Some(20_000_000),
                capture_time: None,
                duration_secs: (kind == "VIDEO").then_some(15.0),
                live_photo_video_id: lp_vid.map(str::to_string),
                duplicate_id: None,
            },
            matched: None,
            verdict,
            resolution: TrashAuditResolution::Pending,
            match_source: None,
            dhash_distance: None,
            similarity_score: None,
            chroma_mae: None,
            max_patch_mae: None,
            p98_luma_diff: None,
            aspect_ratio_diff: None,
            reason: "seeded".to_string(),
        }
    };

    // 1. dry_run=true scans and returns count without calling POST /api/trash/restore/assets
    {
        let mock_server = MockServer::start().await;
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("dry.db");
        let db = CheckpointDB::connect(db_path.to_str().unwrap())
            .await
            .unwrap();
        let cfg = AppConfig {
            db_path: db_path.to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());

        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "withDeleted": true, "visibility": "archive" })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [], "nextPage": null }
            })))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "withDeleted": true })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [
                        {
                            "id": "dry-lp-vid",
                            "originalFileName": "IMG_1000.MOV",
                            "isTrashed": true,
                            "type": "VIDEO",
                            "duration": "0:00:03.000",
                            "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 3000000 }
                        }
                    ],
                    "nextPage": null
                }
            })))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "isTrashed": false, "type": "IMAGE", "visibility": "archive" })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [], "nextPage": null }
            })))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "isTrashed": false, "type": "IMAGE", "withStacked": true })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [
                        {
                            "id": "dry-active-lp",
                            "originalFileName": "IMG_1000.HEIC",
                            "isTrashed": false,
                            "type": "IMAGE",
                            "livePhotoVideoId": "dry-lp-vid"
                        }
                    ],
                    "nextPage": null
                }
            })))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "isTrashed": false, "type": "VIDEO" })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [], "nextPage": null }
            })))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/smart"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/trash/restore/assets"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&mock_server)
            .await;

        let count = run_restore_recommended_trash_with_limit(state.clone(), cfg, true, None)
            .await
            .unwrap();
        assert_eq!(count, 1);
    }

    // 2. Batch failure (HTTP 500) keeps entry Pending and returns 0
    {
        let mock_server = MockServer::start().await;
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("fail.db");
        let db = CheckpointDB::connect(db_path.to_str().unwrap()).await.unwrap();
        let cfg = AppConfig {
            db_path: db_path.to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());
        let mut report = TrashAuditReport {
            generated_at: "2026-12-25T00:00:00Z".to_string(),
            immich_url: cfg.immich_url.clone(),
            policy_version: TRASH_AUDIT_POLICY_VERSION,
            summary: TrashAuditSummary::default(),
            entries: vec![
                make_entry("rr-fail", "FAIL.mp4", "VIDEO", TrashAuditVerdict::RestoreRecommended, None),
                make_entry("rr-ext", "EXT.HEIC", "IMAGE", TrashAuditVerdict::RestoreRecommended, Some("nr-comp")),
                make_entry("nr-comp", "EXT.MOV", "VIDEO", TrashAuditVerdict::NeedsReview, None),
            ],
        };
        report.recompute_summary();
        save_report(&cfg.trash_audit_report_path(), &report).unwrap();
        *state.trash_audit_report.write().await = Some(report);

        Mock::given(method("GET"))
            .and(path("/api/assets/rr-fail"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "rr-fail", "isTrashed": true })))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/assets/rr-ext"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "rr-ext",
                "isTrashed": false,
                "livePhotoVideoId": "nr-comp"
            })))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/trash/restore/assets"))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .expect(1)
            .mount(&mock_server)
            .await;

        let restored = run_restore_recommended_trash_with_limit(state.clone(), cfg.clone(), false, None)
            .await
            .unwrap();
        assert_eq!(restored, 0);

        let after = load_report(&cfg.trash_audit_report_path()).unwrap();
        let find = |id: &str| after.entries.iter().find(|e| e.trashed.id == id).unwrap();
        assert_eq!(find("rr-fail").resolution, TrashAuditResolution::Pending);
        assert_eq!(find("rr-ext").resolution, TrashAuditResolution::Restored);
        assert_eq!(find("nr-comp").verdict, TrashAuditVerdict::RestoreRecommended);
        assert_eq!(find("nr-comp").resolution, TrashAuditResolution::Pending);
        assert!(find("nr-comp").reason.contains("라이브포토"));
    }

    // 3. Stale Policy v5 report is NOT reused (triggers rescan via /api/search/metadata)
    {
        let mock_server = MockServer::start().await;
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("stale.db");
        let db = CheckpointDB::connect(db_path.to_str().unwrap()).await.unwrap();
        let cfg = AppConfig {
            db_path: db_path.to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());
        let mut stale = TrashAuditReport {
            generated_at: "2026-12-20T00:00:00Z".to_string(),
            immich_url: cfg.immich_url.clone(),
            policy_version: 5,
            summary: TrashAuditSummary::default(),
            entries: vec![make_entry(
                "rr-stale",
                "STALE.mp4",
                "VIDEO",
                TrashAuditVerdict::RestoreRecommended,
                None,
            )],
        };
        stale.recompute_summary();
        save_report(&cfg.trash_audit_report_path(), &stale).unwrap();
        *state.trash_audit_report.write().await = Some(stale);

        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "withDeleted": true })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [], "nextPage": null }
            })))
            .expect(2)
            .mount(&mock_server)
            .await;

        let restored = run_restore_recommended_trash_with_limit(state.clone(), cfg.clone(), false, None)
            .await
            .unwrap();
        assert_eq!(restored, 0);
        let refreshed = load_report(&cfg.trash_audit_report_path()).unwrap();
        assert_eq!(refreshed.policy_version, TRASH_AUDIT_POLICY_VERSION);
    }

    // 4. execute_single_trash_action(Restore) on a NoMatch Live Photo upgrades its NeedsReview companion
    {
        let mock_server = MockServer::start().await;
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("single_nr_lp.db");
        let db = CheckpointDB::connect(db_path.to_str().unwrap()).await.unwrap();
        let cfg = AppConfig {
            db_path: db_path.to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());
        let mut report = TrashAuditReport {
            generated_at: "2026-12-25T00:00:00Z".to_string(),
            immich_url: cfg.immich_url.clone(),
            policy_version: TRASH_AUDIT_POLICY_VERSION,
            summary: TrashAuditSummary::default(),
            entries: vec![
                make_entry("nm-still", "IMG_5555.HEIC", "IMAGE", TrashAuditVerdict::NoMatch, Some("nr-mov")),
                make_entry("nr-mov", "IMG_5555.MOV", "VIDEO", TrashAuditVerdict::NeedsReview, None),
            ],
        };
        report.recompute_summary();
        *state.trash_audit_report.write().await = Some(report);

        Mock::given(method("POST"))
            .and(path("/api/trash/restore/assets"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "count": 1 })))
            .expect(1)
            .mount(&mock_server)
            .await;

        let res = execute_single_trash_action(&state, "nm-still", TrashSingleAction::Restore)
            .await
            .unwrap();
        assert_eq!(res.resolution, TrashAuditResolution::Restored);

        let updated = state.trash_audit_report.read().await.clone().unwrap();
        let mov = updated.entries.iter().find(|e| e.trashed.id == "nr-mov").unwrap();
        assert_eq!(mov.verdict, TrashAuditVerdict::RestoreRecommended);
        assert_eq!(mov.resolution, TrashAuditResolution::Pending);
        assert!(mov.reason.contains("라이브포토"));
        assert_eq!(updated.summary.needs_review, 0);
        assert_eq!(updated.summary.pending_restore_recommended, 1);
    }
}

#[tokio::test]
async fn test_merge_immich_duplicates_policy_v9_video_live_photo_strict_duration_and_burst_guards() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::duplicate_merge::{
        DuplicateMergeVerdict, DUPLICATE_MERGE_POLICY_VERSION,
    };
    use mybox_immich_sync::pipeline::run_merge_immich_duplicates;
    use std::io::Cursor;
    use wiremock::matchers::{body_json, body_partial_json};

    fn make_scene(w: u32, h: u32) -> Vec<u8> {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = if fy < 0.4 {
                    (40, (110.0 + fy * 140.0) as u8, 220)
                } else if fx < 0.5 {
                    (205, 65, 50)
                } else {
                    (45, 170, 75)
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, ImageFormat::Png).unwrap();
        buf.into_inner()
    }

    let scene_png = make_scene(160, 120);

    // Part A: Core Policy v9 guards + archive visibility + multi-page pagination + 3-video PartialHold
    {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-aac-ok",
                    "assets": [
                        {
                            "id": "aac-orig",
                            "originalFileName": "20180914_213538.mp4",
                            "type": "VIDEO",
                            "duration": "0:03:31.330",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 711000000 }
                        },
                        {
                            "id": "aac-reenc",
                            "originalFileName": "20180914_213538.mp4",
                            "type": "VIDEO",
                            "duration": "0:03:31.394",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 250000000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-lp-protected",
                    "assets": [
                        {
                            "id": "lp-win",
                            "originalFileName": "LP_CLIP.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:03.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 5000000 }
                        },
                        {
                            "id": "lp-lose",
                            "originalFileName": "LP_CLIP.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:03.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 4000000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-partial-lp",
                    "assets": [
                        {
                            "id": "ph-win",
                            "originalFileName": "PH_CLIP.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:15.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 20000000 }
                        },
                        {
                            "id": "ph-lp-lose",
                            "originalFileName": "PH_CLIP.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:15.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 15000000 }
                        },
                        {
                            "id": "ph-dup-lose",
                            "originalFileName": "PH_CLIP.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:15.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-short-rel-dur",
                    "assets": [
                        {
                            "id": "dur-win",
                            "originalFileName": "CLIP_A.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:02.952",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 5000000 }
                        },
                        {
                            "id": "dur-lose",
                            "originalFileName": "CLIP_A.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:02.318",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 4000000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-seq-burst",
                    "assets": [
                        {
                            "id": "seq-win",
                            "originalFileName": "IMG_6101.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:10.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 13000000 }
                        },
                        {
                            "id": "seq-lose",
                            "originalFileName": "IMG_6102.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:10.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1440, "exifImageHeight": 1920, "fileSizeInByte": 11000000 }
                        }
                    ]
                },
                {
                    "duplicateId": "dup-time-delta",
                    "assets": [
                        {
                            "id": "td-win",
                            "originalFileName": "clip_a.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:10.000",
                            "fileCreatedAt": "2025-05-01T10:00:00Z",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 12000000 }
                        },
                        {
                            "id": "td-lose",
                            "originalFileName": "clip_b.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:10.000",
                            "fileCreatedAt": "2025-05-01T10:00:15Z",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                        }
                    ]
                }
            ])))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&mock_server)
            .await;

        // Archive visibility mock mounted first (more specific matcher)
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({
                "isTrashed": false,
                "type": "IMAGE",
                "withStacked": true,
                "visibility": "archive",
                "page": 1
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [
                        {
                            "id": "lp-still-archive",
                            "originalFileName": "IMG_ARCH.HEIC",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "livePhotoVideoId": "ph-lp-lose"
                        }
                    ],
                    "nextPage": null
                }
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        // Timeline page 2 carries the Live Photo reference to `lp-lose`
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({
                "isTrashed": false,
                "type": "IMAGE",
                "withStacked": true,
                "page": 2
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [
                        {
                            "id": "lp-still-timeline",
                            "originalFileName": "IMG_6035.HEIC",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "livePhotoVideoId": "lp-lose"
                        }
                    ],
                    "nextPage": null
                }
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        // Timeline page 1 triggers pagination to page 2
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({
                "isTrashed": false,
                "type": "IMAGE",
                "withStacked": true,
                "page": 1
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [
                        {
                            "id": "regular-img-p1",
                            "originalFileName": "IMG_0001.HEIC",
                            "type": "IMAGE",
                            "isTrashed": false
                        }
                    ],
                    "nextPage": "2"
                }
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        for aid in [
            "aac-orig", "aac-reenc", "lp-win", "lp-lose", "ph-win", "ph-lp-lose", "ph-dup-lose",
            "dur-win", "dur-lose", "seq-win", "seq-lose", "td-win", "td-lose",
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(scene_png.clone(), "image/png"),
                )
                .mount(&mock_server)
                .await;
        }

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["aac-reenc"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .and(body_json(json!({ "ids": ["ph-dup-lose"], "force": false })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&mock_server)
            .await;

        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("dup_v9.db").to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());

        let merged = run_merge_immich_duplicates(state.clone(), cfg, false)
            .await
            .unwrap();
        assert_eq!(merged, 2, "dup-aac-ok and partial dup-partial-lp should merge");

        let rep = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(rep.policy_version, DUPLICATE_MERGE_POLICY_VERSION);
        let find = |id: &str| rep.entries.iter().find(|e| e.duplicate_id == id).unwrap();

        assert_eq!(find("dup-aac-ok").verdict, DuplicateMergeVerdict::ReadyToMerge);
        assert_eq!(find("dup-aac-ok").winner.id, "aac-orig");

        assert_eq!(find("dup-lp-protected").verdict, DuplicateMergeVerdict::HeldBack);
        assert!(find("dup-lp-protected").reason.contains("라이브포토"));

        let partial = find("dup-partial-lp");
        assert_eq!(partial.verdict, DuplicateMergeVerdict::PartialHold);
        let ph_lp = partial.losers.iter().find(|l| l.asset.id == "ph-lp-lose").unwrap();
        assert!(!ph_lp.trashed);
        assert!(ph_lp.reason.contains("라이브포토"));
        let ph_dup = partial.losers.iter().find(|l| l.asset.id == "ph-dup-lose").unwrap();
        assert!(ph_dup.trashed);

        assert_eq!(find("dup-short-rel-dur").verdict, DuplicateMergeVerdict::HeldBack);
        assert!(find("dup-short-rel-dur").reason.contains("재생시간 차이"));

        assert_eq!(find("dup-seq-burst").verdict, DuplicateMergeVerdict::HeldBack);
        assert!(find("dup-seq-burst").reason.contains("연번 파일명"));

        assert_eq!(find("dup-time-delta").verdict, DuplicateMergeVerdict::HeldBack);
        assert!(find("dup-time-delta").reason.contains("동영상 촬영시각 15초 차이"));
    }

    // Part B: Archive-pass HTTP 500 Fail-Closed (after timeline succeeds) skips video thumbnail fetches
    {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-lp-fail-closed",
                    "assets": [
                        {
                            "id": "fc-win",
                            "originalFileName": "CLIP_FC.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:20.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 20000000 }
                        },
                        {
                            "id": "fc-lose",
                            "originalFileName": "CLIP_FC.mp4",
                            "type": "VIDEO",
                            "duration": "0:00:20.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 10000000 }
                        }
                    ]
                }
            ])))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&mock_server)
            .await;

        // Archive pass fails with 500
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_partial_json(json!({ "visibility": "archive" })))
            .respond_with(ResponseTemplate::new(500).set_body_string("archive boom"))
            .expect(1)
            .mount(&mock_server)
            .await;

        // Timeline pass succeeds
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [], "nextPage": null }
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        for aid in ["fc-win", "fc-lose"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&mock_server)
                .await;
        }

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&mock_server)
            .await;

        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("dup_v9_fc.db").to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());

        let merged = run_merge_immich_duplicates(state.clone(), cfg, false)
            .await
            .unwrap();
        assert_eq!(merged, 0, "video auto-merge must fail closed on archive LP lookup error");

        let rep = state.duplicate_merge_report.read().await.clone().unwrap();
        let entry = rep
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-lp-fail-closed")
            .unwrap();
        assert_eq!(entry.verdict, DuplicateMergeVerdict::HeldBack);
        assert!(entry.reason.contains("Fail-Closed"));
        assert!(entry.fingerprint.is_none(), "transient lookup failure must not be fingerprinted");
    }

    // Part C: Image-only + mixed IMAGE-winner/VIDEO-loser run makes ZERO /api/search/metadata calls
    {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-mixed-img-win",
                    "assets": [
                        {
                            "id": "mix-img-win",
                            "originalFileName": "MIX_1.HEIC",
                            "type": "IMAGE",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 4032, "exifImageHeight": 3024, "fileSizeInByte": 3000000 }
                        },
                        {
                            "id": "mix-vid-lose",
                            "originalFileName": "MIX_1.MOV",
                            "type": "VIDEO",
                            "duration": "0:00:05.000",
                            "isTrashed": false,
                            "thumbhash": "th",
                            "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1080, "fileSizeInByte": 1000000 }
                        }
                    ]
                }
            ])))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&mock_server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&mock_server)
            .await;

        for aid in ["mix-img-win", "mix-vid-lose"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", aid)))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(scene_png.clone(), "image/png"),
                )
                .mount(&mock_server)
                .await;
        }

        let tmp = TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("dup_v9_img_only.db").to_str().unwrap().to_string(),
            immich_url: mock_server.uri(),
            immich_api_key: "secret-key".to_string(),
            rate_limit_rps: 200.0,
            max_retries: 0,
            ..AppConfig::default()
        };
        let state = AppState::new(db, cfg.clone());

        let merged = run_merge_immich_duplicates(state, cfg, true)
            .await
            .unwrap();
        assert_eq!(merged, 0);
    }
}

#[tokio::test]
async fn test_audit_immich_trash_policy_v7_video_keyframe_drift_relaxation() {
    use image::{ImageFormat, Rgb, RgbImage};
    use mybox_immich_sync::trash_audit::{
        run_audit_immich_trash_with_limit, TrashAuditVerdict, TRASH_AUDIT_POLICY_VERSION,
    };
    use mybox_immich_sync::visual::{compare_signatures, decode_high_res_image_signature};
    use std::io::Cursor;
    use wiremock::matchers::{body_partial_json, query_param};

    fn make_base_and_drift_frames(w: u32, h: u32) -> (Vec<u8>, Vec<u8>) {
        let mut base = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                let (r, g, b) = (
                    (40.0 + fx * 180.0) as u8,
                    (70.0 + fy * 140.0) as u8,
                    (200.0 - fx * 120.0) as u8,
                );
                base.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        // Simulate 1-2 frame localized motion drift with a small neutral luminance block:
        // drives max_patch_mae > 0.12 while keeping chroma_mae ~ 0, rgb_corr >= 0.95, dHash <= 6.
        let mut drifted = base.clone();
        for y in 8..22 {
            for x in 8..28 {
                drifted.put_pixel(x, y, Rgb([235, 235, 235]));
            }
        }
        let mut b1 = Cursor::new(Vec::new());
        base.write_to(&mut b1, ImageFormat::Png).unwrap();
        let mut b2 = Cursor::new(Vec::new());
        drifted.write_to(&mut b2, ImageFormat::Png).unwrap();
        (b1.into_inner(), b2.into_inner())
    }

    let (base_png, drift_png) = make_base_and_drift_frames(160, 120);
    let sig_base = decode_high_res_image_signature(&base_png).unwrap();
    let sig_drift = decode_high_res_image_signature(&drift_png).unwrap();
    let sim = compare_signatures(&sig_base, &sig_drift);
    assert!(
        sim.max_patch_mae > 0.12,
        "fixture must exceed strict patch threshold to test drift relaxation: max_patch_mae={}",
        sim.max_patch_mae
    );
    assert!(
        sim.dhash_distance <= 6 && sim.rgb_correlation >= 0.95 && sim.chroma_mae <= 0.03 && sim.color_mae <= 0.08,
        "fixture must satisfy global drift thresholds: {:?}",
        sim
    );

    let mock_server = MockServer::start().await;
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("trash_v7_drift.db");

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true, "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "withDeleted": true })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "v-drift-pass",
                        "originalFileName": "IMG_7753.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-pass",
                        "duration": "0:01:35.527",
                        "fileCreatedAt": "2024-06-01T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 59000000 }
                    },
                    {
                        "id": "v-drift-larger",
                        "originalFileName": "IMG_6101.MOV",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-larger",
                        "duration": "0:00:10.842",
                        "fileCreatedAt": "2024-06-02T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 13860000 }
                    },
                    {
                        "id": "v-drift-diff-stem",
                        "originalFileName": "V20220101_073039000_UUID.mp4",
                        "isTrashed": true,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-diff-stem",
                        "duration": "0:00:20.354",
                        "fileCreatedAt": "2024-06-03T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 7460000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "type": "IMAGE" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "type": "VIDEO", "visibility": "archive" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [], "nextPage": null }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_partial_json(json!({ "isTrashed": false, "type": "VIDEO" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [
                    {
                        "id": "v-active-orig",
                        "originalFileName": "IMG_7753.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-pass",
                        "duration": "0:01:35.458",
                        "fileCreatedAt": "2024-06-01T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 212000000 }
                    },
                    {
                        "id": "v-active-small",
                        "originalFileName": "IMG_6101.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-larger",
                        "duration": "0:00:10.913",
                        "fileCreatedAt": "2024-06-02T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 13090000 }
                    },
                    {
                        "id": "v-active-orig2",
                        "originalFileName": "IMG_6072.MOV",
                        "isTrashed": false,
                        "type": "VIDEO",
                        "duplicateId": "dup-drift-diff-stem",
                        "duration": "0:00:20.350",
                        "fileCreatedAt": "2024-06-03T10:00:00Z",
                        "exifInfo": { "exifImageWidth": 1920, "exifImageHeight": 1440, "fileSizeInByte": 25860000 }
                    }
                ],
                "nextPage": null
            }
        })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/search/smart"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    // 1st-pass thumbnails match identically; 2nd-pass previews carry the localized keyframe drift.
    for aid in [
        "v-drift-pass",
        "v-drift-larger",
        "v-drift-diff-stem",
        "v-active-orig",
        "v-active-small",
        "v-active-orig2",
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "thumbnail"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    for aid in ["v-active-orig", "v-active-small", "v-active-orig2"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(base_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }
    for aid in ["v-drift-pass", "v-drift-larger", "v-drift-diff-stem"] {
        Mock::given(method("GET"))
            .and(path(format!("/api/assets/{}/thumbnail", aid)))
            .and(query_param("size", "preview"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(drift_png.clone(), "image/png"))
            .mount(&mock_server)
            .await;
    }

    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .unwrap();
    let cfg = AppConfig {
        db_path: db_path.to_str().unwrap().to_string(),
        immich_url: mock_server.uri(),
        immich_api_key: "test-key".to_string(),
        rate_limit_rps: 200.0,
        max_retries: 0,
        ..AppConfig::default()
    };
    let state = AppState::new(db, cfg.clone());

    let safe_found = run_audit_immich_trash_with_limit(state.clone(), cfg, true, None)
        .await
        .unwrap();
    assert_eq!(safe_found, 1);

    let rep = state.trash_audit_report.read().await.clone().unwrap();
    assert_eq!(rep.policy_version, TRASH_AUDIT_POLICY_VERSION);
    let find = |id: &str| rep.entries.iter().find(|e| e.trashed.id == id).unwrap();

    assert_eq!(find("v-drift-pass").verdict, TrashAuditVerdict::SafeDuplicate);
    assert!(find("v-drift-pass").reason.contains("키프레임 오차 허용 통과"));

    assert_eq!(find("v-drift-larger").verdict, TrashAuditVerdict::NeedsReview);
    assert!(find("v-drift-larger").reason.contains("국소 세부 차이"));

    assert_eq!(find("v-drift-diff-stem").verdict, TrashAuditVerdict::NeedsReview);
    assert!(find("v-drift-diff-stem").reason.contains("국소 세부 차이"));
}
