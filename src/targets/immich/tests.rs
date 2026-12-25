use super::*;
use base64::Engine as _;
use tempfile::TempDir;

#[test]
fn test_resolve_upload_filename_and_mime_for_null_and_mismatched_ext() {
    let dir = TempDir::new().unwrap();

    let null_file = dir.path().join("IMG_9999.(null)");
    std::fs::write(&null_file, b"\xFF\xD8\xFF\xE0fake_jpeg").unwrap();
    let (name1, mime1) = resolve_upload_filename_and_mime(&null_file, "IMG_9999.(null)");
    assert_eq!(name1, "IMG_9999.jpg");
    assert_eq!(mime1, Some("image/jpeg"));

    let disguised_heic = dir.path().join("IMG_0001.jpg");
    std::fs::write(&disguised_heic, b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00").unwrap();
    let (name2, mime2) = resolve_upload_filename_and_mime(&disguised_heic, "IMG_0001.jpg");
    assert_eq!(name2, "IMG_0001.heic");
    assert_eq!(mime2, Some("image/heic"));
}

#[test]
fn test_immich_album_dto_deserialization() {
    let raw_detail = r#"{
            "id": "album-uuid-1",
            "albumName": "to-nextcloud",
            "assets": [
                {
                    "id": "asset-uuid-100",
                    "deviceAssetId": "mybox_res_55",
                    "originalFileName": "app_icon.png",
                    "fileCreatedAt": "2025-05-01T10:00:00Z",
                    "fileModifiedAt": "2025-05-01T10:00:00Z",
                    "livePhotoVideoId": null
                }
            ]
        }"#;
    let parsed: ImmichAlbumDetailDto = serde_json::from_str(raw_detail).unwrap();
    assert_eq!(parsed.album_name, "to-nextcloud");
    assert_eq!(parsed.assets.len(), 1);
    assert_eq!(parsed.assets[0].id, "asset-uuid-100");
    assert_eq!(
        parsed.assets[0].device_asset_id.as_deref(),
        Some("mybox_res_55")
    );
    assert_eq!(parsed.assets[0].original_file_name, "app_icon.png");
}

#[test]
fn test_evaluate_duplicate_group_prefers_heic_over_bloated_jpg_and_merges_all_metadata() {
    let raw_group = r#"{
            "duplicateId": "dup-heic-vs-jpg",
            "assets": [
                {
                    "id": "asset-icloud-heic",
                    "originalFileName": "IMG_9112.heic",
                    "fileCreatedAt": "2026-07-02T09:00:00.000Z",
                    "fileModifiedAt": "2026-07-02T09:00:00.000Z",
                    "isFavorite": false,
                    "isArchived": false,
                    "isTrashed": false,
                    "exifInfo": {
                        "fileSizeInByte": 1910000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "make": "Apple",
                        "model": "iPhone 14 Pro",
                        "dateTimeOriginal": "2026-07-02T09:00:00.000Z"
                    }
                },
                {
                    "id": "asset-cloud-bloated-jpg",
                    "originalFileName": "IMG_9112+1.jpg",
                    "fileCreatedAt": "2023-10-25T05:12:30.000Z",
                    "fileModifiedAt": "2023-10-25T05:12:30.000Z",
                    "isFavorite": true,
                    "isArchived": true,
                    "isTrashed": false,
                    "livePhotoVideoId": "video-uuid-99",
                    "tags": [{ "id": "tag-1", "name": "일본여행" }],
                    "exifInfo": {
                        "fileSizeInByte": 2850000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:12:30.000Z",
                        "timeZone": "Asia/Tokyo",
                        "latitude": 35.6895,
                        "longitude": 139.6917,
                        "description": "도쿄 가챠샵",
                        "rating": 5
                    }
                }
            ]
        }"#;

    let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_group).unwrap();
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };

    assert_eq!(plan.winner.id, "asset-icloud-heic");
    assert_eq!(plan.loser_ids, vec!["asset-cloud-bloated-jpg".to_string()]);
    assert_eq!(
        plan.metadata_update.date_time_original.as_deref(),
        Some("2023-10-25T05:12:30.000Z")
    );
    assert_eq!(
        plan.metadata_update.time_zone.as_deref(),
        Some("Asia/Tokyo")
    );
    assert_eq!(plan.metadata_update.is_favorite, Some(true));
    // Timeline-first policy: archived loser does NOT hide timeline winner in archive
    assert_eq!(plan.metadata_update.visibility, None);
    assert_eq!(plan.metadata_update.latitude, Some(35.6895));
    assert_eq!(plan.metadata_update.longitude, Some(139.6917));
    assert_eq!(
        plan.metadata_update.description.as_deref(),
        Some("도쿄 가챠샵")
    );
    assert_eq!(plan.metadata_update.rating, Some(5));
    assert_eq!(
        plan.merged_live_photo_video_id.as_deref(),
        Some("video-uuid-99")
    );
    assert_eq!(plan.tag_ids_to_add, vec!["tag-1".to_string()]);
}

#[test]
fn test_evaluate_duplicate_group_merges_any_immich_classified_duplicate_group() {
    let raw_burst = r#"{
            "duplicateId": "dup-any-immich-group",
            "assets": [
                {
                    "id": "asset-1",
                    "originalFileName": "IMG_9112.HEIC",
                    "fileCreatedAt": "2023-10-25T05:12:30.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1900000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:12:30.000Z"
                    }
                },
                {
                    "id": "asset-2",
                    "originalFileName": "20231025_141230_02.HEIC",
                    "fileCreatedAt": "2026-07-02T09:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1920000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2026-07-02T09:00:00.000Z"
                    }
                }
            ]
        }"#;

    let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_burst).unwrap();
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan for Immich-classified duplicate group");
    };
    // Within 5% file size drift (1.90MB vs 1.92MB), canonical iPhone filename (`IMG_9112.HEIC`) wins
    // and already holds the older original timestamp (`2023-10-25T05:12:30.000Z`).
    assert_eq!(plan.winner.id, "asset-1");
    assert_eq!(plan.loser_ids, vec!["asset-2".to_string()]);
    assert_eq!(plan.metadata_update.date_time_original, None);
}

#[test]
fn test_is_iphone_original_filename() {
    assert!(is_iphone_original_filename("IMG_9112.HEIC"));
    assert!(is_iphone_original_filename("img_0480.mov"));
    assert!(is_iphone_original_filename("IMG_0001.JPG"));
    assert!(is_iphone_original_filename("IMG_12345.DNG"));
    assert!(is_iphone_original_filename("2023/10/IMG_0999.png"));
    assert!(is_iphone_original_filename(r"C:\Photos\IMG_9112.HEIC"));

    assert!(!is_iphone_original_filename("IMG_9112+1.HEIC"));
    assert!(!is_iphone_original_filename("IMG_9112 (1).HEIC"));
    assert!(!is_iphone_original_filename("IMG_E9112.HEIC"));
    assert!(!is_iphone_original_filename("IMG_123.HEIC"));
    assert!(!is_iphone_original_filename("IMG_123456.HEIC"));
    assert!(!is_iphone_original_filename("IMG_20231025.JPG"));
    assert!(!is_iphone_original_filename("IMG_0480.null"));
    assert!(!is_iphone_original_filename("IMG_0480.NULL"));
    assert!(!is_iphone_original_filename("사진_1234.heic"));
    assert!(!is_iphone_original_filename("20231025_141230_02.HEIC"));
    assert!(!is_iphone_original_filename(
        "P20200618_235925010_B78EA2DB.heic"
    ));
    assert!(!is_iphone_original_filename("FullSizeRender.jpg"));
    assert!(!is_iphone_original_filename("IMG_9112"));
    assert!(!is_iphone_original_filename("IMG_9112.heic.bak"));
}

#[test]
fn test_evaluate_duplicate_group_prefers_iphone_filename_when_identical_or_near_size() {
    let make_heic = |id: &str, name: &str, size: Option<i64>, thumb: Option<&str>, cam: bool| {
        ImmichDuplicateAssetDto {
            id: id.to_string(),
            original_file_name: name.to_string(),
            thumbhash: thumb.map(str::to_string),
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: Some(4032),
                exif_image_height: Some(3024),
                file_size_in_byte: size,
                make: cam.then(|| "Apple".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }
    };

    // 1. Identical size & quality: iPhone filename wins and absorbs favorite + older timestamp
    let exact_same = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-exact".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "aaa-renamed".to_string(),
                original_file_name: "20231025_141230.HEIC".to_string(),
                is_favorite: true,
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(2_000_000),
                    date_time_original: Some("2023-10-25T05:12:30.000Z".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "zzz-iphone".to_string(),
                original_file_name: "IMG_9112.HEIC".to_string(),
                is_favorite: false,
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(2_000_000),
                    date_time_original: Some("2026-07-02T09:00:00.000Z".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_exact) = evaluate_duplicate_group(&exact_same) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_exact.winner.id, "zzz-iphone");
    assert_eq!(plan_exact.loser_ids, vec!["aaa-renamed".to_string()]);
    assert_eq!(plan_exact.metadata_update.is_favorite, Some(true));
    assert_eq!(
        plan_exact.metadata_update.date_time_original.as_deref(),
        Some("2023-10-25T05:12:30.000Z")
    );

    // 2. Near-equal size (within 5%) with a 3rd bloated JPG in the same group:
    // peer_max_size is scoped to the matching HEIC quality tier, so IMG_9112.HEIC still wins
    let with_bloated_jpg = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-with-jpg".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "bloated-jpg".to_string(),
                original_file_name: "20231025_141230.jpg".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(5_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            make_heic(
                "renamed-heic",
                "IMG_9112+1.HEIC",
                Some(2_000_000),
                None,
                false,
            ),
            make_heic(
                "clean-iphone-heic",
                "IMG_9112.HEIC",
                Some(1_920_000),
                None,
                false,
            ),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_jpg) = evaluate_duplicate_group(&with_bloated_jpg)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_jpg.winner.id, "clean-iphone-heic");

    // 3. Exact 95% threshold boundary: 1_900_000 / 2_000_000 = 95.0% -> iPhone wins;
    //    1_899_999 / 2_000_000 < 95.0% -> full-size renamed copy wins
    let exact_95 = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-95pct".to_string(),
        assets: vec![
            make_heic(
                "renamed-2m",
                "20231025_141230.HEIC",
                Some(2_000_000),
                Some("t1"),
                false,
            ),
            make_heic(
                "iphone-1900k",
                "IMG_9112.HEIC",
                Some(1_900_000),
                Some("t2"),
                false,
            ),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_95) = evaluate_duplicate_group(&exact_95) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_95.winner.id, "iphone-1900k");

    let just_below_95 = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-below-95pct".to_string(),
        assets: vec![
            make_heic(
                "renamed-2m",
                "20231025_141230.HEIC",
                Some(2_000_000),
                Some("t1"),
                false,
            ),
            make_heic(
                "iphone-below",
                "IMG_9112.HEIC",
                Some(1_899_999),
                Some("t2"),
                false,
            ),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_below) = evaluate_duplicate_group(&just_below_95)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_below.winner.id, "renamed-2m");

    // 4. Missing/zero file_size_in_byte:
    //    both missing -> iPhone wins; only iPhone missing vs 2MB renamed -> renamed wins
    let both_missing_size = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-zero-both".to_string(),
        assets: vec![
            make_heic(
                "aaa-renamed",
                "20231025_141230.HEIC",
                None,
                Some("t1"),
                false,
            ),
            make_heic("zzz-iphone", "IMG_9112.HEIC", Some(0), Some("t2"), false),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_zero_both) =
        evaluate_duplicate_group(&both_missing_size)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_zero_both.winner.id, "zzz-iphone");

    let only_iphone_missing_size = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-zero-one".to_string(),
        assets: vec![
            make_heic(
                "renamed-2m",
                "20231025_141230.HEIC",
                Some(2_000_000),
                Some("t1"),
                false,
            ),
            make_heic("iphone-missing", "IMG_9112.HEIC", None, Some("t2"), false),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_zero_one) =
        evaluate_duplicate_group(&only_iphone_missing_size)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_zero_one.winner.id, "renamed-2m");

    // 5. Broken/un-thumbnailed (`thumbhash: None`) iPhone asset must NOT beat a healthy thumbnailed peer
    let broken_thumb_iphone = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-broken-thumb".to_string(),
        assets: vec![
            make_heic(
                "healthy-renamed",
                "20231025_141230.HEIC",
                Some(2_000_000),
                Some("valid"),
                false,
            ),
            make_heic(
                "broken-iphone",
                "IMG_9112.HEIC",
                Some(2_000_000),
                None,
                false,
            ),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_thumb) =
        evaluate_duplicate_group(&broken_thumb_iphone)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_thumb.winner.id, "healthy-renamed");

    // 6. Camera EXIF precedence: iPhone filename without camera EXIF must NOT beat renamed asset with EXIF
    let cam_exif_precedence = ImmichDuplicateGroupDto {
        duplicate_id: "dup-iphone-cam-exif".to_string(),
        assets: vec![
            make_heic(
                "renamed-with-cam",
                "20231025_141230.HEIC",
                Some(2_000_000),
                Some("t1"),
                true,
            ),
            make_heic(
                "iphone-no-cam",
                "IMG_9112.HEIC",
                Some(2_000_000),
                Some("t2"),
                false,
            ),
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_cam) = evaluate_duplicate_group(&cam_exif_precedence)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_cam.winner.id, "renamed-with-cam");
}

#[test]
fn test_evaluate_duplicate_group_protects_against_9h_timezone_shift() {
    let raw_tz = r#"{
            "duplicateId": "dup-tz-shift",
            "assets": [
                {
                    "id": "asset-with-tz",
                    "originalFileName": "IMG_5000.heic",
                    "fileCreatedAt": "2023-10-25T14:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 2000000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "make": "Apple",
                        "model": "iPhone 14",
                        "dateTimeOriginal": "2023-10-25T14:00:00.000Z",
                        "timeZone": "Asia/Seoul"
                    }
                },
                {
                    "id": "asset-utc-broken",
                    "originalFileName": "IMG_5000.jpg",
                    "fileCreatedAt": "2023-10-25T05:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1500000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:00:00.000Z",
                        "timeZone": null
                    }
                }
            ]
        }"#;

    let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_tz).unwrap();
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan.winner.id, "asset-with-tz");
    assert_eq!(plan.metadata_update.date_time_original, None);
}

#[test]
fn test_is_broken_asset_candidate_and_stem_duplicate_matching() {
    let healthy = ImmichDuplicateAssetDto {
        id: "healthy-1".to_string(),
        original_file_name: "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic"
            .to_string(),
        file_created_at: Some("2020-06-18T14:59:25.000Z".to_string()),
        thumbhash: Some("IQgK...".to_string()),
        is_offline: false,
        asset_type: Some("IMAGE".to_string()),
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: Some(4032),
            exif_image_height: Some(3024),
            date_time_original: Some("2020-06-18T14:59:25.000Z".to_string()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(!is_broken_asset_candidate(&healthy));

    let missing_thumbhash = ImmichDuplicateAssetDto {
        id: "broken-1".to_string(),
        thumbhash: None,
        ..healthy.clone()
    };
    assert!(is_broken_asset_candidate(&missing_thumbhash));

    let offline = ImmichDuplicateAssetDto {
        id: "broken-2".to_string(),
        is_offline: true,
        ..healthy.clone()
    };
    assert!(is_broken_asset_candidate(&offline));

    let trashed = ImmichDuplicateAssetDto {
        id: "trashed-1".to_string(),
        is_trashed: true,
        thumbhash: None,
        ..healthy.clone()
    };
    assert!(!is_broken_asset_candidate(&trashed));

    let hidden_vis = ImmichDuplicateAssetDto {
        id: "hidden-1".to_string(),
        visibility: Some("hidden".to_string()),
        thumbhash: None,
        ..healthy.clone()
    };
    assert!(!is_broken_asset_candidate(&hidden_vis));

    let hidden_flag = ImmichDuplicateAssetDto {
        id: "hidden-2".to_string(),
        is_visible: Some(false),
        thumbhash: None,
        ..healthy.clone()
    };
    assert!(!is_broken_asset_candidate(&hidden_flag));

    let healthy_video = ImmichDuplicateAssetDto {
        id: "video-1".to_string(),
        asset_type: Some("VIDEO".to_string()),
        thumbhash: Some("VQ...".to_string()),
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: None,
            exif_image_height: None,
            ..Default::default()
        }),
        ..healthy.clone()
    };
    assert!(!is_broken_asset_candidate(&healthy_video));

    assert_eq!(
        normalize_filename_stem("IMG_9112+1.jpg"),
        "img_9112".to_string()
    );
    assert_eq!(
        normalize_filename_stem("IMG_9112 (2).HEIC"),
        "img_9112".to_string()
    );
    assert_eq!(
        normalize_filename_stem("Notes_180822_050441_069_1(1).jpg"),
        "notes_180822_050441_069_1".to_string()
    );
    assert_eq!(
        normalize_filename_stem("20190131_122747(1).jpg"),
        "20190131_122747".to_string()
    );
    assert_eq!(
        normalize_filename_stem("trip (2024).jpg"),
        "trip (2024)".to_string()
    );
    assert_eq!(
        normalize_filename_stem("20190131_122747(0).jpg"),
        "20190131_122747(0)".to_string()
    );
    assert_eq!(normalize_filename_stem("(1).jpg"), "(1)".to_string());

    let no_exif_dto = ImmichDuplicateAssetDto {
        id: "no-exif-1".to_string(),
        original_file_name: "20190131_122747.jpg".to_string(),
        file_created_at: Some("2019-01-31T12:27:47Z".to_string()),
        file_modified_at: Some("2019-01-31T12:27:47Z".to_string()),
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: Some(3024),
            exif_image_height: Some(4032),
            date_time_original: None,
            ..Default::default()
        }),
        ..healthy.clone()
    };
    assert!(asset_capture_iso(&no_exif_dto).is_some());
    assert_eq!(asset_exif_capture_iso(&no_exif_dto), None);
    assert!(!has_camera_exif(&no_exif_dto));
    assert_eq!(
        normalize_filename_stem("20200618_235925.heic"),
        "20200618_235925".to_string()
    );

    let mut healthy_map: HashMap<String, Vec<HealthyAssetRef>> = HashMap::new();
    healthy_map.insert(
        normalize_filename_stem("IMG_9112.heic"),
        vec![HealthyAssetRef {
            id: "healthy-short".to_string(),
            original_file_name: "IMG_9112.heic".to_string(),
            capture_ts: Some(1_700_000_000),
            media_kind: "IMAGE",
        }],
    );
    healthy_map.insert(
        normalize_filename_stem("IMG_0480.HEIC"),
        vec![HealthyAssetRef {
            id: "healthy-heic-0480".to_string(),
            original_file_name: "IMG_0480.HEIC".to_string(),
            capture_ts: Some(1_700_000_000),
            media_kind: "IMAGE",
        }],
    );
    healthy_map.insert(
        normalize_filename_stem(&healthy.original_file_name),
        vec![HealthyAssetRef {
            id: healthy.id.clone(),
            original_file_name: healthy.original_file_name.clone(),
            capture_ts: asset_capture_epoch_secs(&healthy),
            media_kind: "IMAGE",
        }],
    );

    let broken_mov_0480 = ImmichDuplicateAssetDto {
        id: "broken-mov-0480".to_string(),
        original_file_name: "IMG_0480.MOV".to_string(),
        file_created_at: Some("2023-11-14T22:13:20Z".to_string()),
        asset_type: Some("VIDEO".to_string()),
        thumbhash: None,
        exif_info: None,
        ..Default::default()
    };
    assert!(find_healthy_duplicate(&broken_mov_0480, &healthy_map).is_none());

    healthy_map
        .get_mut(&normalize_filename_stem("IMG_0480.HEIC"))
        .unwrap()
        .push(HealthyAssetRef {
            id: "healthy-mov-0480".to_string(),
            original_file_name: "IMG_0480.MOV".to_string(),
            capture_ts: Some(1_700_000_000),
            media_kind: "VIDEO",
        });
    assert_eq!(
        find_healthy_duplicate(&broken_mov_0480, &healthy_map).map(|h| h.id.as_str()),
        Some("healthy-mov-0480")
    );

    let short_broken_same_day = ImmichDuplicateAssetDto {
        id: "broken-short-1".to_string(),
        original_file_name: "IMG_9112+1.jpg".to_string(),
        file_created_at: Some("2023-11-14T22:20:00Z".to_string()),
        thumbhash: None,
        exif_info: None,
        ..Default::default()
    };
    assert_eq!(
        find_healthy_duplicate(&short_broken_same_day, &healthy_map).map(|h| h.id.as_str()),
        Some("healthy-short")
    );

    let short_broken_different_year = ImmichDuplicateAssetDto {
        id: "broken-short-2".to_string(),
        original_file_name: "IMG_9112.jpg".to_string(),
        file_created_at: Some("2021-01-01T00:00:00Z".to_string()),
        thumbhash: None,
        exif_info: None,
        ..Default::default()
    };
    assert!(find_healthy_duplicate(&short_broken_different_year, &healthy_map).is_none());

    let long_broken_no_ts = ImmichDuplicateAssetDto {
        id: "broken-long-1".to_string(),
        original_file_name: "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6+1.heic"
            .to_string(),
        file_created_at: None,
        thumbhash: None,
        exif_info: None,
        ..Default::default()
    };
    assert_eq!(
        find_healthy_duplicate(&long_broken_no_ts, &healthy_map).map(|h| h.id.as_str()),
        Some("healthy-1")
    );
}

#[test]
fn test_is_restorable_trashed_livephoto_mov() {
    let base = ImmichDuplicateAssetDto {
        id: "mov-1".to_string(),
        original_file_name: "IMG_0480.MOV".to_string(),
        is_trashed: true,
        asset_type: Some("VIDEO".to_string()),
        ..Default::default()
    };
    assert!(is_restorable_trashed_livephoto_mov(&base));

    let lowercase_mov = ImmichDuplicateAssetDto {
        id: "mov-2".to_string(),
        original_file_name: "img_0477.mov".to_string(),
        ..base.clone()
    };
    assert!(is_restorable_trashed_livephoto_mov(&lowercase_mov));

    let active_mov = ImmichDuplicateAssetDto {
        is_trashed: false,
        ..base.clone()
    };
    assert!(!is_restorable_trashed_livephoto_mov(&active_mov));

    let trashed_heic = ImmichDuplicateAssetDto {
        id: "heic-1".to_string(),
        original_file_name: "BROKEN.heic".to_string(),
        asset_type: Some("IMAGE".to_string()),
        ..base.clone()
    };
    assert!(!is_restorable_trashed_livephoto_mov(&trashed_heic));

    let trashed_mp4 = ImmichDuplicateAssetDto {
        id: "mp4-1".to_string(),
        original_file_name: "CLIP_0001.mp4".to_string(),
        ..base.clone()
    };
    assert!(!is_restorable_trashed_livephoto_mov(&trashed_mp4));

    let empty_id = ImmichDuplicateAssetDto {
        id: "   ".to_string(),
        ..base
    };
    assert!(!is_restorable_trashed_livephoto_mov(&empty_id));
}

#[test]
fn test_evaluate_duplicate_group_protects_raw_over_jpg_missing_dims_and_near_res() {
    // Case A: RAW missing EXIF dims vs full-res JPG -> RAW must still win
    let group_missing_dims = ImmichDuplicateGroupDto {
        duplicate_id: "dup-raw-nodims".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "jpg-full".to_string(),
                original_file_name: "IMG_100.jpg".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(3_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "raw-nodims".to_string(),
                original_file_name: "IMG_100.dng".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: None,
                    exif_image_height: None,
                    file_size_in_byte: Some(25_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_a) = evaluate_duplicate_group(&group_missing_dims)
    else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_a.winner.id, "raw-nodims");

    // Case B: RAW 4000x3000 vs JPG 4032x3024 (within 5% pixel diff) -> RAW must win
    let group_near_res = ImmichDuplicateGroupDto {
        duplicate_id: "dup-raw-near".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "jpg-slightly-larger".to_string(),
                original_file_name: "IMG_101.jpg".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(3_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "raw-arw".to_string(),
                original_file_name: "IMG_101.ARW".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4000),
                    exif_image_height: Some(3000),
                    file_size_in_byte: Some(24_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan_b) = evaluate_duplicate_group(&group_near_res) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan_b.winner.id, "raw-arw");
}

#[test]
fn test_evaluate_duplicate_group_excludes_hidden_locked_and_deprioritizes_offline_broken() {
    let group = ImmichDuplicateGroupDto {
        duplicate_id: "dup-health".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "offline-huge".to_string(),
                original_file_name: "IMG_200.dng".to_string(),
                is_offline: true,
                thumbhash: Some("hash".to_string()),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(6000),
                    exif_image_height: Some(4000),
                    file_size_in_byte: Some(40_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "locked-asset".to_string(),
                original_file_name: "IMG_200_locked.heic".to_string(),
                visibility: Some("locked".to_string()),
                thumbhash: Some("hash".to_string()),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "hidden-asset".to_string(),
                original_file_name: "IMG_200_hidden.heic".to_string(),
                visibility: Some("hidden".to_string()),
                thumbhash: Some("hash".to_string()),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "healthy-heic".to_string(),
                original_file_name: "IMG_200.heic".to_string(),
                is_offline: false,
                thumbhash: Some("hash".to_string()),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(2_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };

    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan.winner.id, "healthy-heic");
    assert_eq!(plan.loser_ids, vec!["offline-huge".to_string()]);
}

#[test]
fn test_evaluate_duplicate_group_unlinks_shared_live_photo_video_id() {
    let group = ImmichDuplicateGroupDto {
        duplicate_id: "dup-shared-live".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "win-heic".to_string(),
                original_file_name: "IMG_300.heic".to_string(),
                live_photo_video_id: Some("shared-mov-1".to_string()),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(2_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "lose-jpg".to_string(),
                original_file_name: "IMG_300.jpg".to_string(),
                live_photo_video_id: Some("shared-mov-1".to_string()),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(1_500_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };

    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan.winner.id, "win-heic");
    assert_eq!(plan.merged_live_photo_video_id, None);
    assert_eq!(plan.loser_ids, vec!["lose-jpg".to_string()]);
    assert_eq!(
        plan.loser_ids_to_unlink_live_video,
        vec!["lose-jpg".to_string()],
        "loser sharing the winner's livePhotoVideoId MUST be unlinked before trashing"
    );
}

#[test]
fn test_evaluate_duplicate_group_guards_date_only_filename_and_merges_descriptions_and_gps() {
    let group = ImmichDuplicateGroupDto {
        duplicate_id: "dup-meta-guards".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "win-cam".to_string(),
                original_file_name: "IMG_5500.heic".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(2_000_000),
                    make: Some("Apple".to_string()),
                    model: Some("iPhone 15 Pro".to_string()),
                    date_time_original: Some("2024-08-15T14:00:00+09:00".to_string()),
                    description: Some("원본 메모".to_string()),
                    latitude: Some(f64::NAN),
                    longitude: Some(127.0),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "lose-poster-name".to_string(),
                original_file_name: "20190301_event_poster.jpg".to_string(),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(4032),
                    exif_image_height: Some(3024),
                    file_size_in_byte: Some(1_500_000),
                    description: Some("추가 설명".to_string()),
                    latitude: Some(37.5665),
                    longitude: Some(126.9780),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };

    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan.winner.id, "win-cam");
    assert_eq!(
        plan.metadata_update.date_time_original, None,
        "date-only 8-digit filename token must not override valid camera EXIF"
    );
    assert_eq!(
        plan.metadata_update.description.as_deref(),
        Some("원본 메모\n\n추가 설명")
    );
    assert_eq!(plan.metadata_update.latitude, Some(37.5665));
    assert_eq!(plan.metadata_update.longitude, Some(126.9780));
}

#[test]
fn test_parse_immich_duration_secs() {
    assert_eq!(parse_immich_duration_secs(Some("0:00:00.00000")), None);
    assert_eq!(parse_immich_duration_secs(Some("")), None);
    let d1 = parse_immich_duration_secs(Some("0:01:23.500000")).unwrap();
    assert!((d1 - 83.5).abs() < 1e-6);
    let d2 = parse_immich_duration_secs(Some("02:10.25")).unwrap();
    assert!((d2 - 130.25).abs() < 1e-6);
}

#[test]
fn test_raw_with_null_thumbhash_still_beats_lowres_jpg() {
    let group = ImmichDuplicateGroupDto {
        duplicate_id: "dup-raw-nothumb".to_string(),
        assets: vec![
            ImmichDuplicateAssetDto {
                id: "lowres-jpg".to_string(),
                original_file_name: "IMG_900.jpg".to_string(),
                thumbhash: Some("valid-thumbhash".to_string()),
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(640),
                    exif_image_height: Some(480),
                    file_size_in_byte: Some(120_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ImmichDuplicateAssetDto {
                id: "raw-null-thumb".to_string(),
                original_file_name: "IMG_900.dng".to_string(),
                thumbhash: None,
                exif_info: Some(ImmichExifInfoDto {
                    exif_image_width: Some(6000),
                    exif_image_height: Some(4000),
                    file_size_in_byte: Some(35_000_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    };
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(
        plan.winner.id, "raw-null-thumb",
        "temporary thumbhash: null on healthy RAW must never demote it below a low-res JPG"
    );
}

#[test]
fn test_build_duplicate_merge_plan_with_winner_keeps_winner_locked_on_partial_hold() {
    // Initial group has 3 assets: 12MP held-back video/image, 10MP JPG (winner), 9.8MP HEIC (loser).
    // When dropping the 12MP asset, build_duplicate_merge_plan_with_winner MUST keep the 10MP JPG
    // as winner instead of flipping to 9.8MP HEIC due to effective_max_px change.
    let winner = ImmichDuplicateAssetDto {
        id: "win-10mp-jpg".to_string(),
        original_file_name: "IMG_10.jpg".to_string(),
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: Some(4000),
            exif_image_height: Some(2500), // 10.0MP
            file_size_in_byte: Some(3_000_000),
            ..Default::default()
        }),
        ..Default::default()
    };
    let verified_loser = ImmichDuplicateAssetDto {
        id: "lose-98mp-heic".to_string(),
        original_file_name: "IMG_10.heic".to_string(),
        is_favorite: true,
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: Some(3920),
            exif_image_height: Some(2500), // 9.8MP (98% of 10MP)
            file_size_in_byte: Some(2_000_000),
            ..Default::default()
        }),
        ..Default::default()
    };

    let DuplicateGroupEvaluation::Merge(plan) = build_duplicate_merge_plan_with_winner(
        "dup-partial".to_string(),
        winner,
        vec![verified_loser],
    ) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(plan.winner.id, "win-10mp-jpg");
    assert_eq!(plan.loser_ids, vec!["lose-98mp-heic".to_string()]);
    assert_eq!(plan.metadata_update.is_favorite, Some(true));
}

#[test]
fn test_immich_v3_numeric_duration_and_flexible_stack_deserialization() {
    let raw = r#"[
            {
                "duplicateId": "dup-v3",
                "assets": [
                    {
                        "id": "vid-v3-ms",
                        "originalFileName": "CLIP_V3.mp4",
                        "type": "VIDEO",
                        "duration": 83500,
                        "stack": { "id": "stack-1", "assetCount": "2", "primaryAssetId": "vid-v3-ms" }
                    },
                    {
                        "id": "img-v3-zero",
                        "originalFileName": "IMG_V3.heic",
                        "type": "IMAGE",
                        "duration": 0,
                        "stack": []
                    },
                    {
                        "id": "vid-v2-str",
                        "originalFileName": "CLIP_V2.mp4",
                        "type": "VIDEO",
                        "duration": "0:01:23.500000",
                        "stack": [{ "id": "legacy-primary" }]
                    },
                    {
                        "id": "img-null",
                        "originalFileName": "IMG_NULL.jpg",
                        "type": "IMAGE",
                        "duration": null,
                        "stack": null
                    }
                ]
            }
        ]"#;

    let groups: Vec<ImmichDuplicateGroupDto> = serde_json::from_str(raw).unwrap();
    assert_eq!(groups.len(), 1);
    let assets = &groups[0].assets;
    assert_eq!(assets.len(), 4);

    let d_v3 = parse_immich_duration_secs(assets[0].duration.as_deref()).unwrap();
    assert!((d_v3 - 83.5).abs() < 1e-6);
    assert_eq!(asset_stack_id(&assets[0]), Some("stack-1"));
    assert_eq!(assets[0].stack.as_ref().unwrap().asset_count, 2);

    assert_eq!(
        parse_immich_duration_secs(assets[1].duration.as_deref()),
        None
    );
    assert_eq!(asset_stack_id(&assets[1]), None);

    let d_v2 = parse_immich_duration_secs(assets[2].duration.as_deref()).unwrap();
    assert!((d_v2 - 83.5).abs() < 1e-6);
    assert_eq!(asset_stack_id(&assets[2]), Some("legacy-primary"));

    assert_eq!(
        parse_immich_duration_secs(assets[3].duration.as_deref()),
        None
    );
    assert_eq!(asset_stack_id(&assets[3]), None);

    // Round-trip serialization/deserialization must preserve duration (seconds) and stack
    let roundtrip_json = serde_json::to_string(&groups).unwrap();
    let roundtrip_groups: Vec<ImmichDuplicateGroupDto> =
        serde_json::from_str(&roundtrip_json).unwrap();
    let d_rt =
        parse_immich_duration_secs(roundtrip_groups[0].assets[0].duration.as_deref()).unwrap();
    assert!((d_rt - 83.5).abs() < 1e-6);
    assert_eq!(
        asset_stack_id(&roundtrip_groups[0].assets[0]),
        Some("stack-1")
    );

    // Nullable bools, float/string EXIF fields, null array items, and v3 album detail omitting assets
    let messy_dup = r#"[
            {
                "duplicateId": "dup-messy",
                "assets": [
                    null,
                    {
                        "id": "asset-messy",
                        "originalFileName": "MESSY.jpg",
                        "isFavorite": null,
                        "isArchived": null,
                        "isTrashed": null,
                        "isOffline": null,
                        "tags": [null, { "id": "t1", "name": "ok" }],
                        "exifInfo": {
                            "fileSizeInByte": "3145728",
                            "exifImageWidth": 4032.0,
                            "exifImageHeight": "3024",
                            "rating": 5.0,
                            "latitude": "37.5665",
                            "longitude": 126.978,
                            "make": 1234
                        }
                    }
                ]
            }
        ]"#;
    let messy_groups: Vec<ImmichDuplicateGroupDto> = serde_json::from_str(messy_dup).unwrap();
    assert_eq!(messy_groups[0].assets.len(), 1);
    let a = &messy_groups[0].assets[0];
    assert!(!a.is_favorite && !a.is_archived && !a.is_trashed && !a.is_offline);
    assert_eq!(a.tags.len(), 1);
    let exif = a.exif_info.as_ref().unwrap();
    assert_eq!(exif.file_size_in_byte, Some(3_145_728));
    assert_eq!(exif.exif_image_width, Some(4032));
    assert_eq!(exif.exif_image_height, Some(3024));
    assert_eq!(exif.rating, Some(5));
    assert!((exif.latitude.unwrap() - 37.5665).abs() < 1e-6);
    assert_eq!(exif.make.as_deref(), Some("1234"));

    let v3_album_json = r#"{ "id": "alb-1", "albumName": "Trip", "assetCount": "12" }"#;
    let v3_album: ImmichAlbumDetailDto = serde_json::from_str(v3_album_json).unwrap();
    assert_eq!(v3_album.asset_count, 12);
    assert!(v3_album.assets.is_empty());
}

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
    assert_eq!(
        resolve_absorbed_iphone_filename(&w_iphone, &[l_other]),
        None
    );

    // 4. Non-extension dot token (.2) must NOT produce IMG_0208.2
    let w_dot = make_asset("w4", "P20190422_foo_v1.2", None);
    let l_ok = make_asset("l4", "IMG_0208.jpg", None);
    assert_eq!(
        resolve_absorbed_iphone_filename(&w_dot, &[l_ok.clone()]),
        None
    );

    // 5. Path extension mismatch rejects suspicious filename extension
    let w_mismatch = make_asset("w5", "P20190422_foo.v1", Some("/upload/library/w5.PNG"));
    assert_eq!(resolve_absorbed_iphone_filename(&w_mismatch, &[l_ok]), None);

    // 6. Stem-only legacy API response (no dot on Winner or Loser)
    let w_stem = make_asset(
        "w6",
        "P20251222_155528312_UUID",
        Some("/upload/library/w6.JPG"),
    );
    let l_stem = make_asset("l6", "img_3434", Some("/upload/library/l6.JPG"));
    assert_eq!(
        resolve_absorbed_iphone_filename(&w_stem, &[l_stem]).as_deref(),
        Some("IMG_3434")
    );

    // 7. No canonical iPhone loser -> None
    let l_suffixed = make_asset("l7", "IMG_3434+1.JPG", None);
    assert_eq!(
        resolve_absorbed_iphone_filename(&w_jpg, &[l_suffixed]),
        None
    );

    // 8. Partial-hold integration: build_duplicate_merge_plan_with_winner only absorbs verified losers
    let DuplicateGroupEvaluation::Merge(plan) = build_duplicate_merge_plan_with_winner(
        "dup-absorb".to_string(),
        w_png,
        vec![make_asset("l8", "IMG_0208.jpeg", None)],
    ) else {
        panic!("Expected Merge plan");
    };
    assert_eq!(
        plan.merged_original_file_name.as_deref(),
        Some("IMG_0208.PNG")
    );
}

#[tokio::test]
async fn test_fetch_single_active_asset_sample_parses_checksum_and_handles_empty_or_error() {
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    let target = ImmichTarget::new(
        server.uri(),
        "test-api-key".to_string(),
        RateLimiter::new(200.0, 0),
    );

    let b64_sha1 = base64::engine::general_purpose::STANDARD.encode([0xabu8; 20]);
    let expected_hex = "ab".repeat(20);

    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(header("x-api-key", "test-api-key"))
        .and(body_json(json!({
            "page": 1,
            "size": 1,
            "withArchived": true
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [{
                    "id": "asset-uuid-1",
                    "originalFileName": "IMG_0001.HEIC",
                    "checksum": b64_sha1
                }]
            }
        })))
        .mount(&server)
        .await;

    let sample = target.fetch_single_active_asset_sample().await.unwrap();
    assert_eq!(
        sample,
        Some(("asset-uuid-1".to_string(), Some(expected_hex)))
    );

    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": { "items": [] }
        })))
        .mount(&server)
        .await;

    let empty = target.fetch_single_active_asset_sample().await.unwrap();
    assert_eq!(empty, None);

    server.reset().await;
    // Fallback test: 400 on `withArchived` retries cleanly without `withArchived`
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_json(json!({
            "page": 1,
            "size": 1,
            "withArchived": true
        })))
        .respond_with(
            ResponseTemplate::new(400).set_body_string("property withArchived should not exist"),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .and(body_json(json!({
            "page": 1,
            "size": 1
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets": {
                "items": [{
                    "id": "asset-uuid-fallback",
                    "originalFileName": "IMG_0002.HEIC"
                }]
            }
        })))
        .mount(&server)
        .await;

    let fallback = target.fetch_single_active_asset_sample().await.unwrap();
    assert_eq!(fallback, Some(("asset-uuid-fallback".to_string(), None)));

    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(500).set_body_string("db error"))
        .mount(&server)
        .await;

    assert!(target.fetch_single_active_asset_sample().await.is_err());
}

#[tokio::test]
async fn test_create_stack_preserves_primary_order_and_deduplicates() {
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/stacks"))
        .and(header("x-api-key", "test-key"))
        .and(body_json(json!({
            "assetIds": ["winner-1", "burst-2", "burst-3"]
        })))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "id": "stack-uuid-99",
            "primaryAssetId": "winner-1",
            "assets": []
        })))
        .mount(&server)
        .await;

    let target = ImmichTarget::new(
        server.uri(),
        "test-key".to_string(),
        RateLimiter::new(50.0, 1),
    );
    let input = vec![
        " winner-1 ".to_string(),
        "burst-2".to_string(),
        "winner-1".to_string(),
        "   ".to_string(),
        "burst-3".to_string(),
        "burst-2".to_string(),
    ];
    let created = target.create_stack(&input).await.unwrap();
    assert_eq!(created.id, "stack-uuid-99");
    assert_eq!(created.primary_asset_id.as_deref(), Some("winner-1"));
}

#[tokio::test]
async fn test_create_stack_rejects_fewer_than_two_assets() {
    let target = ImmichTarget::new(
        "http://127.0.0.1:9999".to_string(),
        "test-key".to_string(),
        RateLimiter::new(50.0, 0),
    );
    let err_empty = target.create_stack(&[]).await.unwrap_err();
    assert!(err_empty.to_string().contains("최소 2개 이상"));

    let err_dup = target
        .create_stack(&["same-id".to_string(), " same-id ".to_string()])
        .await
        .unwrap_err();
    assert!(err_dup.to_string().contains("최소 2개 이상"));
}

#[test]
fn test_evaluate_duplicate_group_video_aac_padding_prefers_higher_bitrate_original_over_compressed_copy(
) {
    let make_video = |id: &str, name: &str, dur: &str, size: i64| ImmichDuplicateAssetDto {
        id: id.to_string(),
        original_file_name: name.to_string(),
        asset_type: Some("VIDEO".to_string()),
        duration: Some(dur.to_string()),
        thumbhash: Some("thumb".to_string()),
        exif_info: Some(ImmichExifInfoDto {
            exif_image_width: Some(1920),
            exif_image_height: Some(1080),
            file_size_in_byte: Some(size),
            ..Default::default()
        }),
        ..Default::default()
    };

    // 1. Long video: +0.064s AAC padding on 250MB re-encode must NOT beat 711MB original
    let g1 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-aac-long".to_string(),
        assets: vec![
            make_video("compressed", "20180914_213538.mp4", "0:03:31.394", 250_000_000),
            make_video("original", "20180914_213538.mp4", "0:03:31.330", 711_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p1) = evaluate_duplicate_group(&g1) else {
        panic!("expected merge plan");
    };
    assert_eq!(p1.winner.id, "original");

    // 2. Short video: +0.071s AAC padding on 0.9MB re-encode must NOT beat 1.96MB original
    let g2 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-aac-short".to_string(),
        assets: vec![
            make_video("compressed", "20180610_224948.mp4", "0:00:01.207", 900_000),
            make_video("original", "20180610_224948.mp4", "0:00:01.136", 1_960_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p2) = evaluate_duplicate_group(&g2) else {
        panic!("expected merge plan");
    };
    assert_eq!(p2.winner.id, "original");

    // 3. Genuinely longer video (60s vs 30s) still wins even with smaller file size
    let g3 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-longer".to_string(),
        assets: vec![
            make_video("short", "VID_1.mp4", "0:00:30.000", 50_000_000),
            make_video("full", "VID_1.mp4", "0:01:00.000", 30_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p3) = evaluate_duplicate_group(&g3) else {
        panic!("expected merge plan");
    };
    assert_eq!(p3.winner.id, "full");

    // 4. Short clip truncation (2.0s vs 1.1s -> gap 0.9s > 0.25s and > 5%) -> 2.0s still wins
    let g4 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-short-trunc".to_string(),
        assets: vec![
            make_video("truncated", "VID_2.mp4", "0:00:01.100", 3_000_000),
            make_video("full", "VID_2.mp4", "0:00:02.000", 2_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p4) = evaluate_duplicate_group(&g4) else {
        panic!("expected merge plan");
    };
    assert_eq!(p4.winner.id, "full");

    // 5. 0.25s < gap <= 0.5s within 5% relative (30.35s vs 30.0s -> 1.15% <= 5%) -> larger original wins
    let g5 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-rel-within".to_string(),
        assets: vec![
            make_video("compressed", "VID_3.mp4", "0:00:30.350", 20_000_000),
            make_video("original", "VID_3.mp4", "0:00:30.000", 50_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p5) = evaluate_duplicate_group(&g5) else {
        panic!("expected merge plan");
    };
    assert_eq!(p5.winner.id, "original");

    // 6. 0.25s < gap <= 0.5s exceeding 5% relative (3.35s vs 3.0s -> 10.4% > 5%) -> longer clip wins
    let g6 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-rel-exceed".to_string(),
        assets: vec![
            make_video("full", "VID_4.mp4", "0:00:03.350", 2_000_000),
            make_video("shorter", "VID_4.mp4", "0:00:03.000", 5_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p6) = evaluate_duplicate_group(&g6) else {
        panic!("expected merge plan");
    };
    assert_eq!(p6.winner.id, "full");

    // 7. Missing duration (None, 50MB) vs present duration (20s, 10MB) -> present duration wins
    let mut no_dur = make_video("missing-dur", "VID_5.mp4", "0:00:00.000", 50_000_000);
    no_dur.duration = None;
    let g7 = ImmichDuplicateGroupDto {
        duplicate_id: "vid-missing-dur".to_string(),
        assets: vec![
            no_dur,
            make_video("has-dur", "VID_5.mp4", "0:00:20.000", 10_000_000),
        ],
    };
    let DuplicateGroupEvaluation::Merge(p7) = evaluate_duplicate_group(&g7) else {
        panic!("expected merge plan");
    };
    assert_eq!(p7.winner.id, "has-dur");
}
