use mybox_immich_sync::db::{
    CheckpointDB, EventLogInsert, FileUpsert, MAX_PERSISTED_EVENT_LOGS, MAX_PERSISTED_JOB_RUNS,
};
use tempfile::TempDir;

#[tokio::test]
async fn test_sqlite_wal_checkpoint_and_file_lifecycle() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("sync_state.db");
    let db = CheckpointDB::connect(db_path.to_str().unwrap())
        .await
        .expect("should connect and initialize SQLite WAL database");

    // 1. Verify WAL journal mode
    let mode = db.get_journal_mode().await.unwrap();
    assert_eq!(mode.to_lowercase(), "wal");

    // 2. Verify folder checkpoint lifecycle with composite key (source_type, folder_id)
    db.upsert_folder("mybox", "root", "/").await.unwrap();
    db.upsert_folder("gdrive", "root", "/").await.unwrap();
    db.update_folder_cursor("mybox", "root", Some("cursor_page_2"))
        .await
        .unwrap();

    let pending_mybox_folders = db.get_pending_folders("mybox").await.unwrap();
    assert_eq!(pending_mybox_folders.len(), 1);
    assert_eq!(
        pending_mybox_folders[0].last_cursor.as_deref(),
        Some("cursor_page_2")
    );

    db.mark_folder_scanned("mybox", "root").await.unwrap();
    assert!(db.get_pending_folders("mybox").await.unwrap().is_empty());
    // gdrive 'root' folder should still be pending (composite key isolation)
    assert_eq!(db.get_pending_folders("gdrive").await.unwrap().len(), 1);

    // 4. Verify file checkpoint lifecycle: PENDING -> UPLOADED -> DELETED and FAILED -> reset
    let files = vec![
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_photo_1".to_string(),
            name: "trip.jpg".to_string(),
            parent_path: "/2026/Summer".to_string(),
            size: 1024 * 500,
            created_time: "2026-07-01T10:00:00Z".to_string(),
            modified_time: "2026-07-01T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_doc_1".to_string(),
            name: "tax.pdf".to_string(),
            parent_path: "/Docs".to_string(),
            size: 2048,
            created_time: "2026-08-01T10:00:00Z".to_string(),
            modified_time: "2026-08-01T10:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
    ];
    db.upsert_files(&files).await.unwrap();

    let pending_files = db.get_pending_files("mybox", 3, 100).await.unwrap();
    assert_eq!(pending_files.len(), 2);

    // Mark photo uploaded (created in Immich)
    db.mark_file_uploaded(
        "mybox",
        "res_photo_1",
        "abcdef1234567890abcdef1234567890abcdef12",
        "immich_asset_99",
        "created",
    )
    .await
    .unwrap();

    // Re-upserting already UPLOADED file during a re-scan must NOT revert its status to PENDING
    db.upsert_files(&files).await.unwrap();
    let pending_after_rescan = db.get_pending_files("mybox", 3, 100).await.unwrap();
    assert_eq!(pending_after_rescan.len(), 1);
    assert_eq!(pending_after_rescan[0].resource_id, "res_doc_1");

    // Mark doc failed 3 times so it reaches max_retries and transitions to FAILED
    db.mark_file_failed("mybox", "res_doc_1", "WebDAV 503", 3)
        .await
        .unwrap();
    db.mark_file_failed("mybox", "res_doc_1", "WebDAV 503", 3)
        .await
        .unwrap();
    db.mark_file_failed("mybox", "res_doc_1", "WebDAV 503", 3)
        .await
        .unwrap();

    let stats = db.get_stats("mybox").await.unwrap();
    assert_eq!(stats.uploaded_immich_created, 1);
    assert_eq!(stats.failed_files, 1);

    let failures = db.get_recent_failures("mybox", 10).await.unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].resource_id, "res_doc_1");

    // Reset failed files back to PENDING
    let reset_count = db.reset_failed_files("mybox").await.unwrap();
    assert_eq!(reset_count, 1);

    // Upload doc to Nextcloud and then delete photo
    db.mark_file_uploaded(
        "mybox",
        "res_doc_1",
        "1111111111111111111111111111111111111111",
        "/Cloud-Backup/Docs/tax.pdf",
        "created",
    )
    .await
    .unwrap();

    let deletable = db
        .get_uploaded_files_for_delete("mybox", 100)
        .await
        .unwrap();
    assert_eq!(deletable.len(), 2);

    db.mark_file_deleted("mybox", "res_photo_1").await.unwrap();
    let stats_after_del = db.get_stats("mybox").await.unwrap();
    assert_eq!(stats_after_del.deleted_files, 1);
    assert_eq!(stats_after_del.uploaded_nextcloud, 1);
}

#[tokio::test]
async fn test_incremental_scan_modification_and_remote_direct_delete_reconciliation() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    // Cycle 1: Initial scan
    let (is_resuming, _) = db.prepare_scan("mybox").await.unwrap();
    assert!(!is_resuming);
    db.mark_folder_scanned("mybox", "root").await.unwrap();

    let initial_files = vec![
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_unchanged".to_string(),
            name: "keep.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 1000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_modified".to_string(),
            name: "edit.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 2000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_remote_del_uploaded".to_string(),
            name: "backed_up_then_deleted_on_cloud.pdf".to_string(),
            parent_path: "/".to_string(),
            size: 3000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_remote_del_pending".to_string(),
            name: "deleted_before_sync.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 4000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ];
    db.upsert_files(&initial_files).await.unwrap();

    // First 3 files are uploaded to NAS; 4th remains PENDING
    db.mark_file_uploaded("mybox", "f_unchanged", "h1", "id1", "created")
        .await
        .unwrap();
    db.mark_file_uploaded("mybox", "f_modified", "h2", "id2", "created")
        .await
        .unwrap();
    db.mark_file_uploaded("mybox", "f_remote_del_uploaded", "h3", "id3", "created")
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(15)).await;

    // Cycle 2: All folders were SCANNED, so prepare_scan starts a fresh incremental cycle
    let (is_resuming_2, scan_started_at) = db.prepare_scan("mybox").await.unwrap();
    assert!(!is_resuming_2);
    assert_eq!(db.get_pending_folders("mybox").await.unwrap().len(), 1);

    // On remote cloud:
    // - f_unchanged is untouched
    // - f_modified has new size & modified_time
    // - f_remote_del_uploaded & f_remote_del_pending were deleted directly by user on remote cloud
    // - f_new was newly added
    let cycle2_files = vec![
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_unchanged".to_string(),
            name: "keep.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 1000,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_modified".to_string(),
            name: "edit.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 2500,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-02-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "f_new".to_string(),
            name: "brand_new.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 5000,
            created_time: "2026-02-01T00:00:00Z".to_string(),
            modified_time: "2026-02-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ];
    db.upsert_files(&cycle2_files).await.unwrap();
    db.mark_folder_scanned("mybox", "root").await.unwrap();

    let (removed_unbacked, excluded_uploaded) = db
        .reconcile_missing_remote_items("mybox", &scan_started_at)
        .await
        .unwrap();
    assert_eq!(removed_unbacked, 1); // f_remote_del_pending removed
    assert_eq!(excluded_uploaded, 1); // f_remote_del_uploaded marked DELETED (excluded from sync/delete)

    // Only f_modified (2026-01-01) and f_new (2026-02-01) should be in the pending sync queue,
    // ordered oldest created_time first!
    let pending_queue = db.get_pending_files("mybox", 3, 100).await.unwrap();
    let pending_ids: Vec<&str> = pending_queue
        .iter()
        .map(|f| f.resource_id.as_str())
        .collect();
    assert_eq!(pending_ids, vec!["f_modified", "f_new"]);

    // Only f_unchanged should be in the remote-trash delete queue (f_remote_del_uploaded is already deleted remotely)
    let delete_queue = db
        .get_uploaded_files_for_delete("mybox", 100)
        .await
        .unwrap();
    assert_eq!(delete_queue.len(), 1);
    assert_eq!(delete_queue[0].resource_id, "f_unchanged");

    // NAS backup stats for f_remote_del_uploaded are still preserved!
    let stats = db.get_stats("mybox").await.unwrap();
    assert_eq!(stats.uploaded_nextcloud, 1);
}

#[tokio::test]
async fn test_upsert_files_heals_fallback_created_time_and_updates_exported_size() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    // Simulate legacy gdrive row scanned without `fields` (1970 fallback timestamps & size 0)
    db.upsert_files(&[FileUpsert {
        source_type: "gdrive".to_string(),
        resource_id: "gdoc_legacy".to_string(),
        name: "회의록".to_string(),
        parent_path: "/".to_string(),
        size: 0,
        created_time: "1970-01-01T00:00:00Z".to_string(),
        modified_time: "1970-01-01T00:00:00Z".to_string(),
        target_type: "nextcloud".to_string(),
        sha1_hash: None,
    }])
    .await
    .unwrap();

    // Re-scan with proper Google Drive metadata & exported extension
    db.upsert_files(&[FileUpsert {
        source_type: "gdrive".to_string(),
        resource_id: "gdoc_legacy".to_string(),
        name: "회의록.docx".to_string(),
        parent_path: "/".to_string(),
        size: 0,
        created_time: "2025-06-15T09:30:00Z".to_string(),
        modified_time: "2025-06-16T10:00:00Z".to_string(),
        target_type: "nextcloud".to_string(),
        sha1_hash: None,
    }])
    .await
    .unwrap();

    let pending = db.get_pending_files("gdrive", 3, 10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].name, "회의록.docx");
    assert_eq!(pending[0].created_time, "2025-06-15T09:30:00Z");
    assert_eq!(pending[0].modified_time, "2025-06-16T10:00:00Z");

    // Mark uploaded with actual exported byte size -> must persist size for Nextcloud HEAD verification
    db.mark_file_uploaded_with_size(
        "gdrive",
        "gdoc_legacy",
        "abcd",
        "/GoogleDrive/회의록.docx",
        "created",
        Some(12345),
    )
    .await
    .unwrap();

    let deletable = db
        .get_uploaded_files_for_delete("gdrive", 10)
        .await
        .unwrap();
    assert_eq!(deletable.len(), 1);
    assert_eq!(deletable[0].size, 12345);
}

#[tokio::test]
async fn test_rescan_zero_size_uploaded_preserved_and_filtered_pending_and_batch_delete() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    // 1. Insert a Google Doc (size = 0 at scan time) and a photo (size = 500)
    db.upsert_files(&[
        FileUpsert {
            source_type: "gdrive".to_string(),
            resource_id: "gdoc_1".to_string(),
            name: "기획서.docx".to_string(),
            parent_path: "/".to_string(),
            size: 0,
            created_time: "2026-01-01T00:00:00Z".to_string(),
            modified_time: "2026-01-01T00:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "gdrive".to_string(),
            resource_id: "photo_1".to_string(),
            name: "pic.jpg".to_string(),
            parent_path: "/".to_string(),
            size: 500,
            created_time: "2026-01-02T00:00:00Z".to_string(),
            modified_time: "2026-01-02T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ])
    .await
    .unwrap();

    // When enable_nextcloud = false, only immich pending files should be returned
    let immich_only = db
        .get_pending_files_for_config("gdrive", 3, 100, false)
        .await
        .unwrap();
    assert_eq!(immich_only.len(), 1);
    assert_eq!(immich_only[0].resource_id, "photo_1");

    // Mark gdoc_1 uploaded with actual exported size (9876 bytes)
    db.mark_file_uploaded_with_size(
        "gdrive",
        "gdoc_1",
        "sha1_gdoc",
        "/GoogleDrive/기획서.docx",
        "created",
        Some(9876),
    )
    .await
    .unwrap();
    db.mark_file_uploaded("gdrive", "photo_1", "sha1_pic", "imm_1", "created")
        .await
        .unwrap();

    // 2. Re-scan where Google Drive API again reports size = 0 for gdoc_1 with identical timestamps:
    // MUST NOT reset status to PENDING and MUST preserve size = 9876!
    db.upsert_files(&[FileUpsert {
        source_type: "gdrive".to_string(),
        resource_id: "gdoc_1".to_string(),
        name: "기획서.docx".to_string(),
        parent_path: "/".to_string(),
        size: 0,
        created_time: "2026-01-01T00:00:00Z".to_string(),
        modified_time: "2026-01-01T00:00:00Z".to_string(),
        target_type: "nextcloud".to_string(),
        sha1_hash: None,
    }])
    .await
    .unwrap();

    let pending_after = db.get_pending_files("gdrive", 3, 100).await.unwrap();
    assert!(
        pending_after.is_empty(),
        "Uploaded zero-metadata-size file must not reset to PENDING on rescan"
    );

    let deletable = db
        .get_uploaded_files_for_delete("gdrive", 100)
        .await
        .unwrap();
    let gdoc_row = deletable
        .iter()
        .find(|r| r.resource_id == "gdoc_1")
        .unwrap();
    assert_eq!(gdoc_row.size, 9876);

    // 3. Batch mark deleted
    let deleted_cnt = db
        .mark_files_deleted_batch("gdrive", &["gdoc_1".to_string(), "photo_1".to_string()])
        .await
        .unwrap();
    assert_eq!(deleted_cnt, 2);
    assert_eq!(db.get_stats("gdrive").await.unwrap().deleted_files, 2);
}

#[tokio::test]
async fn test_repair_candidates_immich_asset_lookup_and_reclassification() {
    use mybox_immich_sync::router::TargetType;

    let db = CheckpointDB::connect(":memory:").await.unwrap();

    db.upsert_files(&[
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_lp_1".to_string(),
            name: "livephoto.,zip".to_string(),
            parent_path: "/2023/아이폰".to_string(),
            size: 4096,
            created_time: "2023-05-01T10:00:00Z".to_string(),
            modified_time: "2023-05-01T10:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_null_1".to_string(),
            name: "IMG_7777.(null)".to_string(),
            parent_path: "/2023/아이폰".to_string(),
            size: 2048,
            created_time: "2023-05-02T10:00:00Z".to_string(),
            modified_time: "2023-05-02T10:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_normal_zip".to_string(),
            name: "work_backup.zip".to_string(),
            parent_path: "/업무".to_string(),
            size: 8192,
            created_time: "2023-05-03T10:00:00Z".to_string(),
            modified_time: "2023-05-03T10:00:00Z".to_string(),
            target_type: "nextcloud".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_icon_1".to_string(),
            name: "favicon.png".to_string(),
            parent_path: "/웹프로젝트/assets".to_string(),
            size: 512,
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
        "sha_lp",
        "/MyBox/2023/아이폰/livephoto.,zip",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "res_null_1",
        "sha_null",
        "/MyBox/2023/아이폰/IMG_7777.(null)",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "res_normal_zip",
        "sha_zip",
        "/MyBox/업무/work_backup.zip",
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded(
        "mybox",
        "res_icon_1",
        "sha_icon",
        "immich-asset-uuid-icon-1",
        "created",
    )
    .await
    .unwrap();

    // 1. Only livephoto.,zip and IMG_7777.(null) must be returned as Nextcloud repair candidates
    assert_eq!(db.count_nextcloud_repair_candidates().await.unwrap(), 2);
    let candidates = db.get_nextcloud_repair_candidates().await.unwrap();
    assert_eq!(candidates.len(), 2);

    // 2. Reclassify res_lp_1 from Nextcloud to Immich
    db.update_file_reclassified(
        "mybox",
        "res_lp_1",
        "IMG_0001.JPG",
        TargetType::Immich,
        "immich-live-photo-uuid-1",
        "sha_img_0001",
        3500,
        "created",
    )
    .await
    .unwrap();

    assert_eq!(db.count_nextcloud_repair_candidates().await.unwrap(), 1);

    // 3. Lookup Immich asset by remote_target_id or deviceAssetId and reclassify to Nextcloud
    let matched = db
        .find_file_for_immich_asset(
            "immich-asset-uuid-icon-1",
            Some("res_icon_1"),
            "favicon.png",
        )
        .await
        .unwrap()
        .expect("should find icon record in DB");
    assert_eq!(matched.parent_path, "/웹프로젝트/assets");

    db.update_file_reclassified(
        &matched.source_type,
        &matched.resource_id,
        &matched.name,
        TargetType::Nextcloud,
        "/MyBox/웹프로젝트/assets/favicon.png",
        "sha_icon",
        512,
        "created",
    )
    .await
    .unwrap();

    let stats = db.get_stats("mybox").await.unwrap();
    // Immich now has res_lp_1 (1), Nextcloud has res_null_1 + res_normal_zip + res_icon_1 (3)
    assert_eq!(stats.uploaded_immich_created, 1);
    assert_eq!(stats.uploaded_nextcloud, 3);
}

#[tokio::test]
async fn test_rescan_preserves_reclassified_uploaded_records_and_heals_targets_and_sibling_hashes()
{
    use mybox_immich_sync::router::TargetType;

    let db = CheckpointDB::connect(":memory:").await.unwrap();

    let scan_payload = vec![
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_lp_zip".to_string(),
            name: "IMG_1000.livephoto.zip".to_string(),
            parent_path: "/2023".to_string(),
            size: 5000,
            created_time: "2023-05-01T10:00:00Z".to_string(),
            modified_time: "2023-05-01T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_null_doc".to_string(),
            name: "report.(null)".to_string(),
            parent_path: "/Docs".to_string(),
            size: 1200,
            created_time: "2023-05-02T10:00:00Z".to_string(),
            modified_time: "2023-05-02T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_moved_nc".to_string(),
            name: "icon.png".to_string(),
            parent_path: "/Icons".to_string(),
            size: 400,
            created_time: "2023-05-03T10:00:00Z".to_string(),
            modified_time: "2023-05-03T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_corrupted_nc".to_string(),
            name: "legacy.pdf".to_string(),
            parent_path: "/Docs".to_string(),
            size: 900,
            created_time: "2023-05-04T10:00:00Z".to_string(),
            modified_time: "2023-05-04T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "mybox".to_string(),
            resource_id: "res_dup_sibling".to_string(),
            name: "dup_copy.jpg".to_string(),
            parent_path: "/2023".to_string(),
            size: 1500,
            created_time: "2023-05-05T10:00:00Z".to_string(),
            modified_time: "2023-05-05T10:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("loser_sha1_hex".to_string()),
        },
    ];
    db.upsert_files(&scan_payload).await.unwrap();

    db.update_file_reclassified(
        "mybox",
        "res_lp_zip",
        "IMG_1000.JPG",
        TargetType::Immich,
        "asset_lp_1",
        "sha_lp_img",
        3200,
        "created",
    )
    .await
    .unwrap();
    db.mark_file_uploaded("mybox", "res_lp_zip", "sha_lp_img", "asset_lp_1", "created")
        .await
        .unwrap();

    db.mark_file_uploaded(
        "mybox",
        "res_null_doc",
        "sha_pdf",
        "/MyBox/Docs/report.pdf",
        "created",
    )
    .await
    .unwrap();
    db.update_file_reclassified(
        "mybox",
        "res_null_doc",
        "report.pdf",
        TargetType::Nextcloud,
        "/MyBox/Docs/report.pdf",
        "sha_pdf",
        1200,
        "created",
    )
    .await
    .unwrap();

    db.mark_file_uploaded(
        "mybox",
        "res_moved_nc",
        "sha_icon",
        "/MyBox/Icons/icon.png",
        "created",
    )
    .await
    .unwrap();
    db.update_file_reclassified(
        "mybox",
        "res_moved_nc",
        "icon.png",
        TargetType::Nextcloud,
        "/MyBox/Icons/icon.png",
        "sha_icon",
        400,
        "created",
    )
    .await
    .unwrap();

    // Simulate legacy record whose target_type was overwritten to "immich" despite `/...` Nextcloud path
    db.mark_file_uploaded(
        "mybox",
        "res_corrupted_nc",
        "sha_leg",
        "/MyBox/Docs/legacy.pdf",
        "created",
    )
    .await
    .unwrap();
    let healed_nc = db.heal_misclassified_nextcloud_targets().await.unwrap();
    assert_eq!(healed_nc, 1);

    // Sibling duplicate uploaded with placeholder ID sharing loser SHA-1
    db.mark_file_uploaded(
        "mybox",
        "res_dup_sibling",
        "loser_sha1_hex",
        "existing_immich_asset",
        "duplicate",
    )
    .await
    .unwrap();
    let remapped = db
        .remap_merged_immich_assets_with_hashes(
            &["other_asset_id".to_string()],
            &[],
            &["loser_sha1_hex".to_string()],
            "winner_asset_99",
            Some("winner_sha1_hex"),
        )
        .await
        .unwrap();
    assert_eq!(remapped, 1);

    // Re-scan with original source filenames & sizes: MUST NOT revert target_type, name, or size!
    db.upsert_files(&scan_payload).await.unwrap();
    assert!(db
        .get_pending_files("mybox", 3, 100)
        .await
        .unwrap()
        .is_empty());

    let uploaded = db
        .get_uploaded_files_for_delete("mybox", 100)
        .await
        .unwrap();
    let by_id: std::collections::HashMap<_, _> = uploaded
        .into_iter()
        .map(|r| (r.resource_id.clone(), r))
        .collect();

    let lp = by_id.get("res_lp_zip").unwrap();
    assert_eq!(lp.name, "IMG_1000.JPG");
    assert_eq!(lp.target_type, "immich");
    assert_eq!(lp.size, 3200);

    let ndoc = by_id.get("res_null_doc").unwrap();
    assert_eq!(ndoc.name, "report.pdf");
    assert_eq!(ndoc.target_type, "nextcloud");

    let moved = by_id.get("res_moved_nc").unwrap();
    assert_eq!(moved.target_type, "nextcloud");

    let legacy = by_id.get("res_corrupted_nc").unwrap();
    assert_eq!(legacy.target_type, "nextcloud");

    let dup_sib = by_id.get("res_dup_sibling").unwrap();
    assert_eq!(dup_sib.remote_target_id.as_deref(), Some("winner_asset_99"));
    assert_eq!(dup_sib.sha1_hash.as_deref(), Some("winner_sha1_hex"));
}

#[tokio::test]
async fn test_immich_same_parent_name_does_not_mangle_filename_and_reconciled_upsert() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    // Two Takeout Immich photos sharing normalized parent_path "/2023" and name "IMG_0001.JPG"
    // (one from Google Photos, one from Google Drive) must NOT get mangled by Nextcloud collision logic.
    db.upsert_files(&[
        FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/Google 포토/2023/IMG_0001.JPG".to_string(),
            name: "IMG_0001.JPG".to_string(),
            parent_path: "/2023".to_string(),
            size: 1000,
            created_time: "2023-05-01T00:00:00Z".to_string(),
            modified_time: "2023-05-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
        FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/드라이브/2023/IMG_0001.JPG".to_string(),
            name: "IMG_0001.JPG".to_string(),
            parent_path: "/2023".to_string(),
            size: 1200,
            created_time: "2023-05-02T00:00:00Z".to_string(),
            modified_time: "2023-05-02T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: None,
        },
    ])
    .await
    .unwrap();

    let all = db.get_all_files_for_source("takeout").await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|f| f.name == "IMG_0001.JPG"));

    // Mark first DELETED, then upsert_reconciled_file restores it to UPLOADED with verified target_id
    db.mark_file_deleted("takeout", "Takeout/Google 포토/2023/IMG_0001.JPG")
        .await
        .unwrap();
    db.upsert_reconciled_file(
        &FileUpsert {
            source_type: "takeout".to_string(),
            resource_id: "Takeout/Google 포토/2023/IMG_0001.JPG".to_string(),
            name: "IMG_0001.JPG".to_string(),
            parent_path: "/2023".to_string(),
            size: 1000,
            created_time: "2023-05-01T00:00:00Z".to_string(),
            modified_time: "2023-05-01T00:00:00Z".to_string(),
            target_type: "immich".to_string(),
            sha1_hash: Some("sha1_restored".to_string()),
        },
        "sha1_restored",
        "asset-restored-1",
        "created",
        Some(1024),
    )
    .await
    .unwrap();

    let updated = db
        .get_all_files_for_source("takeout")
        .await
        .unwrap()
        .into_iter()
        .find(|f| f.resource_id == "Takeout/Google 포토/2023/IMG_0001.JPG")
        .unwrap();
    assert_eq!(updated.status, "UPLOADED");
    assert_eq!(
        updated.remote_target_id.as_deref(),
        Some("asset-restored-1")
    );
    assert_eq!(updated.sha1_hash.as_deref(), Some("sha1_restored"));
    assert_eq!(updated.size, 1024);
}

#[tokio::test]
async fn test_event_logs_insert_filter_after_id_and_prune() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    let run_1 = db
        .create_job_run("web", "sync", "mybox", false)
        .await
        .unwrap();
    let run_2 = db
        .create_job_run("scheduler", "auto", "gdrive", true)
        .await
        .unwrap();

    let id_1 = db
        .insert_event_log(&EventLogInsert {
            run_id: Some(run_1),
            timestamp: "2026-11-29T00:00:01Z".to_string(),
            source: "mybox".to_string(),
            state: "syncing".to_string(),
            level: "info".to_string(),
            current_file: Some("a.jpg".to_string()),
            message: "info message".to_string(),
        })
        .await
        .unwrap();

    let id_2 = db
        .insert_event_log(&EventLogInsert {
            run_id: Some(run_1),
            timestamp: "2026-11-29T00:00:02Z".to_string(),
            source: "mybox".to_string(),
            state: "syncing".to_string(),
            level: "warn".to_string(),
            current_file: Some("b.jpg".to_string()),
            message: "warn message".to_string(),
        })
        .await
        .unwrap();

    let id_3 = db
        .insert_event_log(&EventLogInsert {
            run_id: Some(run_2),
            timestamp: "2026-11-29T00:00:03Z".to_string(),
            source: "gdrive".to_string(),
            state: "scanning".to_string(),
            level: "error".to_string(),
            current_file: None,
            message: "error message".to_string(),
        })
        .await
        .unwrap();

    let id_4 = db
        .insert_event_log(&EventLogInsert {
            run_id: None,
            timestamp: "2026-11-29T00:00:04Z".to_string(),
            source: "system".to_string(),
            state: "idle".to_string(),
            level: "info".to_string(),
            current_file: None,
            message: "detached info".to_string(),
        })
        .await
        .unwrap();

    assert!(id_1 < id_2 && id_2 < id_3 && id_3 < id_4);

    // Chronological ascending order when after_id is None
    let all_none = db.get_event_logs(None, None, None, 500).await.unwrap();
    let all_explicit = db
        .get_event_logs(Some("all"), None, None, 500)
        .await
        .unwrap();
    assert_eq!(all_none, all_explicit);
    assert_eq!(
        all_none.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_1, id_2, id_3, id_4]
    );

    // Level filtering: "warn" includes warn + error; "error" includes only error; other exact match
    let warn_plus = db
        .get_event_logs(Some("warn"), None, None, 500)
        .await
        .unwrap();
    assert_eq!(
        warn_plus.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_2, id_3]
    );

    let err_only = db
        .get_event_logs(Some("error"), None, None, 500)
        .await
        .unwrap();
    assert_eq!(
        err_only.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_3]
    );

    let info_only = db
        .get_event_logs(Some("info"), None, None, 500)
        .await
        .unwrap();
    assert_eq!(
        info_only.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_1, id_4]
    );

    // run_id filtering
    let run1_logs = db
        .get_event_logs(None, Some(run_1), None, 500)
        .await
        .unwrap();
    assert_eq!(
        run1_logs.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_1, id_2]
    );

    // after_id cursor returns strictly id > after_id in ascending order
    let backfilled = db
        .get_event_logs(None, None, Some(id_2), 500)
        .await
        .unwrap();
    assert_eq!(
        backfilled.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![id_3, id_4]
    );

    // limit = 0 clamps to 1
    let latest_one = db.get_event_logs(None, None, None, 0).await.unwrap();
    assert_eq!(latest_one.len(), 1);
    assert_eq!(latest_one[0].id, id_4);

    // Insert up to id = 2100 so periodic pruning (id % 100 == 0) triggers at id = 2000 and 2100
    for n in (id_4 + 1)..=2100 {
        let inserted_id = db
            .insert_event_log(&EventLogInsert {
                run_id: None,
                timestamp: "2026-11-29T00:01:00Z".to_string(),
                source: "mybox".to_string(),
                state: "syncing".to_string(),
                level: "info".to_string(),
                current_file: None,
                message: format!("bulk log {}", n),
            })
            .await
            .unwrap();
        assert_eq!(inserted_id, n);
    }

    // limit = 999 clamps to 500
    let clamped_500 = db.get_event_logs(None, None, None, 999).await.unwrap();
    assert_eq!(clamped_500.len(), 500);
    assert_eq!(clamped_500.first().unwrap().id, 1601);
    assert_eq!(clamped_500.last().unwrap().id, 2100);

    // Paginate via after_id to verify exact retained count == MAX_PERSISTED_EVENT_LOGS (2000)
    let mut total_retained = Vec::new();
    let mut cursor = Some(0i64);
    loop {
        let batch = db.get_event_logs(None, None, cursor, 500).await.unwrap();
        if batch.is_empty() {
            break;
        }
        cursor = Some(batch.last().unwrap().id);
        total_retained.extend(batch);
    }
    assert_eq!(total_retained.len() as u64, MAX_PERSISTED_EVENT_LOGS);
    assert_eq!(total_retained.first().unwrap().id, 101);
    assert_eq!(total_retained.last().unwrap().id, 2100);

    // Insert 5 more rows (not hitting % 100), then call prune_old_event_logs explicitly
    for n in 2101..=2105 {
        db.insert_event_log(&EventLogInsert {
            run_id: None,
            timestamp: "2026-11-29T00:02:00Z".to_string(),
            source: "mybox".to_string(),
            state: "idle".to_string(),
            level: "info".to_string(),
            current_file: None,
            message: format!("extra {}", n),
        })
        .await
        .unwrap();
    }
    let pruned = db.prune_old_event_logs().await.unwrap();
    assert_eq!(pruned, 5);

    let mut total_after_manual_prune = 0u64;
    let mut cursor = Some(0i64);
    loop {
        let batch = db.get_event_logs(None, None, cursor, 500).await.unwrap();
        if batch.is_empty() {
            break;
        }
        cursor = Some(batch.last().unwrap().id);
        total_after_manual_prune += batch.len() as u64;
    }
    assert_eq!(total_after_manual_prune, MAX_PERSISTED_EVENT_LOGS);
}

#[tokio::test]
async fn test_job_runs_lifecycle_recover_scoped_and_prune() {
    let db = CheckpointDB::connect(":memory:").await.unwrap();

    let web_done = db
        .create_job_run("web", "sync", "mybox", false)
        .await
        .unwrap();
    let web_running = db
        .create_job_run("web", "auto", "gdrive", true)
        .await
        .unwrap();
    let sched_running = db
        .create_job_run("scheduler", "auto", "mybox", false)
        .await
        .unwrap();
    let cli_running = db
        .create_job_run("cli", "scan", "takeout", false)
        .await
        .unwrap();

    db.finish_job_run(web_done, "completed", 42, 1, Some("완료 42건"))
        .await
        .unwrap();

    // Recover only web + scheduler running rows; cli running & web completed must remain untouched
    let recovered = db
        .recover_interrupted_runs(&["web", "scheduler"])
        .await
        .unwrap();
    assert_eq!(recovered, 2);
    assert_eq!(db.recover_interrupted_runs(&[]).await.unwrap(), 0);

    let runs = db.get_recent_job_runs(50).await.unwrap();
    assert_eq!(runs.len(), 4);
    assert_eq!(
        runs.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![cli_running, sched_running, web_running, web_done]
    );

    let by_id: std::collections::HashMap<i64, _> = runs.into_iter().map(|r| (r.id, r)).collect();

    let r_done = &by_id[&web_done];
    assert_eq!(r_done.status, "completed");
    assert!(r_done.finished_at.is_some());
    assert_eq!(r_done.processed_count, 42);
    assert_eq!(r_done.error_count, 1);
    assert_eq!(r_done.summary.as_deref(), Some("완료 42건"));
    assert!(!r_done.dry_run);

    let r_web_int = &by_id[&web_running];
    assert_eq!(r_web_int.status, "interrupted");
    assert!(r_web_int.finished_at.is_some());
    assert_eq!(
        r_web_int.summary.as_deref(),
        Some("프로세스 비정상 종료 또는 재시작으로 중단됨")
    );
    assert!(r_web_int.dry_run);

    let r_sched_int = &by_id[&sched_running];
    assert_eq!(r_sched_int.status, "interrupted");
    assert!(r_sched_int.finished_at.is_some());
    assert_eq!(
        r_sched_int.summary.as_deref(),
        Some("프로세스 비정상 종료 또는 재시작으로 중단됨")
    );

    let r_cli = &by_id[&cli_running];
    assert_eq!(r_cli.status, "running");
    assert!(r_cli.finished_at.is_none());
    assert!(r_cli.summary.is_none());

    // Create additional runs to exceed MAX_PERSISTED_JOB_RUNS (200) -> total 210 runs
    for _ in 5..=210 {
        db.create_job_run("web", "sync", "mybox", false)
            .await
            .unwrap();
    }

    // limit = 500 clamps to MAX_PERSISTED_JOB_RUNS (200)
    let recent = db.get_recent_job_runs(500).await.unwrap();
    assert_eq!(recent.len() as u64, MAX_PERSISTED_JOB_RUNS);
    assert_eq!(recent.first().unwrap().id, 210);
    assert_eq!(recent.last().unwrap().id, 11);

    // limit = 0 clamps to 1
    let one = db.get_recent_job_runs(0).await.unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].id, 210);
}
