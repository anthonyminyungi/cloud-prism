use super::build_source_provider;
use crate::config::AppConfig;
use crate::limiter::RateLimiter;
use crate::router::{
    extract_timestamp_from_filename, inspect_file_path, pick_older_timestamp,
    replace_or_append_extension, DetectedFileKind, SourceType, SyncResultKind, TargetRouter,
    TargetType,
};
use crate::sources::try_extract_livephoto_zip;
use crate::state::{AppState, JobState};
use crate::targets::immich::ImmichTarget;
use crate::targets::nextcloud::NextcloudTarget;
use crate::targets::{TargetProvider, UploadContext};
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub async fn run_repair_nextcloud_anomalies(
    state: Arc<AppState>,
    config: AppConfig,
) -> Result<u64> {
    run_repair_nextcloud_anomalies_with_limit(state, config, None).await
}

pub async fn run_repair_nextcloud_anomalies_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    limit: Option<u64>,
) -> Result<u64> {
    let mut candidates = state.db.get_nextcloud_repair_candidates().await?;
    if let Some(n) = limit.filter(|&n| n > 0) {
        candidates.truncate(n as usize);
    }
    if candidates.is_empty() {
        state
            .finish_job(
                "repair",
                "[사후 보정] Nextcloud 내 복구 대상(livephoto.zip / (null)) 항목이 없습니다.",
            )
            .await;
        return Ok(0);
    }

    state
        .begin_phase("repair", JobState::Syncing, candidates.len() as u64)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[사후 보정] Nextcloud 내 livephoto.zip 및 (null) 파일 {}건 복구 및 재분류를 시작합니다.",
                candidates.len()
            ),
        )
        .await;

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = ImmichTarget::new(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        target_limiter.clone(),
    );
    let nextcloud_target = NextcloudTarget::new(
        config.nextcloud_url.clone(),
        config.nextcloud_user.clone(),
        config.nextcloud_app_password.clone(),
        config.nextcloud_base_dir.clone(),
        target_limiter,
    );
    let fallback_dir = config.disk_fallback_tmp_dir();
    let mut repaired_count = 0u64;

    for file in candidates {
        if state.is_stopping() {
            break;
        }
        let source_type: SourceType = file.source_type.parse().unwrap_or(SourceType::Mybox);
        let size_hint = (file.size > 0).then_some(file.size as u64);
        let chosen_tmp = crate::sources::resolve_temp_dir(
            Path::new(&config.tmp_dir),
            Some(&fallback_dir),
            size_hint,
        );

        let old_remote_path = file.remote_target_id.clone().unwrap_or_else(|| {
            format!(
                "{}/{}/{}/{}",
                config.nextcloud_base_dir.trim_end_matches('/'),
                source_type.nextcloud_folder_name(),
                file.parent_path.trim_matches('/'),
                file.name
            )
        });

        let downloaded = match nextcloud_target
            .download_file_to_temp(&old_remote_path, &file.name, &chosen_tmp)
            .await
        {
            Ok(d) => d,
            Err(_nc_err) => {
                let source_limiter = RateLimiter::new(config.rate_limit_rps, config.max_retries);
                let source_provider = build_source_provider(&config, source_type, source_limiter);
                match source_provider
                    .download_to_temp(&file.resource_id, &file.name, &chosen_tmp)
                    .await
                {
                    Ok(d) => d,
                    Err(err) => {
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(file.name.clone()),
                                format!("[사후 보정] 원본 다운로드 실패 ({}): {}", file.name, err),
                            )
                            .await;
                        continue;
                    }
                }
            }
        };

        let is_livephoto_zip = TargetRouter::is_livephoto_archive_name(&file.name);
        let is_null_ext = TargetRouter::has_null_extension(&file.name);
        let inspected = if is_null_ext {
            inspect_file_path(downloaded.temp_guard.path())
                .ok()
                .flatten()
        } else {
            None
        };

        if is_livephoto_zip || matches!(inspected, Some(DetectedFileKind::ZipArchive)) {
            let zip_path_owned = downloaded.temp_guard.path().to_path_buf();
            let zip_name_owned = file.name.clone();
            let extract_tmp = chosen_tmp.clone();
            let extracted_opt = tokio::task::spawn_blocking(move || {
                try_extract_livephoto_zip(&zip_path_owned, &zip_name_owned, &extract_tmp)
            })
            .await
            .ok()
            .and_then(|r| r.ok())
            .flatten();

            if let Some(extracted) = extracted_opt {
                let base_created = pick_older_timestamp(
                    &file.created_time,
                    extracted.timestamp_override.as_deref(),
                );
                let img_ts = extract_timestamp_from_filename(&extracted.image_filename);
                let created_at = pick_older_timestamp(&base_created, img_ts.as_deref());

                match immich_target
                    .upload_live_photo(
                        &extracted,
                        &file.resource_id,
                        &created_at,
                        &file.modified_time,
                    )
                    .await
                {
                    Ok(outcome) => {
                        let verified = !outcome.remote_target_id.is_empty();
                        if verified {
                            let _ = nextcloud_target.delete_file(&old_remote_path).await;
                        }
                        let vid_label = extracted
                            .video_filename
                            .as_deref()
                            .unwrap_or("livephoto.mov");
                        state
                            .db
                            .update_file_reclassified(
                                &file.source_type,
                                &file.resource_id,
                                &extracted.image_filename,
                                TargetType::Immich,
                                &outcome.remote_target_id,
                                &extracted.image_sha1,
                                extracted.image_size as i64,
                                outcome.sync_result.as_str(),
                            )
                            .await?;
                        repaired_count += 1;
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        let date_label = created_at.get(..10).unwrap_or(&created_at);
                        let immich_link = format!(
                            "{}/photos/{}",
                            config.immich_url.trim_end_matches('/'),
                            outcome.remote_target_id
                        );
                        state
                            .emit_progress_throttled(
                                "repair",
                                JobState::Syncing,
                                Some(extracted.image_filename.clone()),
                                || {
                                    format!(
                                        "[사후 보정] 라이브포토 복구 완료 [{} / 촬영일: {} / 확인: {}]: {} → {} + {}",
                                        outcome.sync_result.as_str(),
                                        date_label,
                                        immich_link,
                                        file.name,
                                        extracted.image_filename,
                                        vid_label
                                    )
                                },
                            )
                            .await;
                        continue;
                    }
                    Err(err) => {
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(file.name.clone()),
                                format!(
                                    "[사후 보정] 라이브포토 업로드 실패 ({}): {}",
                                    file.name, err
                                ),
                            )
                            .await;
                        continue;
                    }
                }
            }
        }

        if is_null_ext {
            match inspected {
                Some(DetectedFileKind::Media { ext, .. }) => {
                    let restored_name = replace_or_append_extension(&file.name, ext);
                    let fn_ts = extract_timestamp_from_filename(&restored_name);
                    let created_at = pick_older_timestamp(&file.created_time, fn_ts.as_deref());
                    match immich_target
                        .upload(UploadContext {
                            source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &created_at,
                            modified_at: &file.modified_time,
                        })
                        .await
                    {
                        Ok(outcome) => {
                            if !outcome.remote_target_id.is_empty() {
                                let _ = nextcloud_target.delete_file(&old_remote_path).await;
                            }
                            state
                                .db
                                .update_file_reclassified(
                                    &file.source_type,
                                    &file.resource_id,
                                    &restored_name,
                                    TargetType::Immich,
                                    &outcome.remote_target_id,
                                    &downloaded.sha1_hash,
                                    downloaded.size as i64,
                                    outcome.sync_result.as_str(),
                                )
                                .await?;
                            repaired_count += 1;
                            state.processed_files.fetch_add(1, Ordering::SeqCst);
                            let date_label = created_at.get(..10).unwrap_or(&created_at);
                            let immich_link = format!(
                                "{}/photos/{}",
                                config.immich_url.trim_end_matches('/'),
                                outcome.remote_target_id
                            );
                            let status_note = if outcome.sync_result == SyncResultKind::Duplicate {
                                "DUPLICATE(동일 해시 사진 이미 존재)"
                            } else {
                                "CREATED(신규 업로드)"
                            };
                            state
                                .emit_progress_throttled(
                                    "repair",
                                    JobState::Syncing,
                                    Some(restored_name.clone()),
                                    || {
                                        format!(
                                            "[사후 보정] (null) 미디어 복구 완료 [{} / 촬영일: {} / 확인: {}]: {} → {}",
                                            status_note,
                                            date_label,
                                            immich_link,
                                            file.name,
                                            restored_name
                                        )
                                    },
                                )
                                .await;
                        }
                        Err(err) => {
                            state
                                .emit_error(
                                    "repair",
                                    JobState::Syncing,
                                    Some(file.name.clone()),
                                    format!(
                                        "[사후 보정] 미디어 업로드 실패 ({}): {}",
                                        file.name, err
                                    ),
                                )
                                .await;
                        }
                    }
                }
                Some(DetectedFileKind::Document { ext, .. }) => {
                    let restored_name = replace_or_append_extension(&file.name, ext);
                    match nextcloud_target
                        .upload(UploadContext {
                            source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &file.created_time,
                            modified_at: &file.modified_time,
                        })
                        .await
                    {
                        Ok(outcome) => {
                            if outcome.remote_target_id != old_remote_path {
                                let _ = nextcloud_target.delete_file(&old_remote_path).await;
                            }
                            state
                                .db
                                .update_file_reclassified(
                                    &file.source_type,
                                    &file.resource_id,
                                    &restored_name,
                                    TargetType::Nextcloud,
                                    &outcome.remote_target_id,
                                    &downloaded.sha1_hash,
                                    downloaded.size as i64,
                                    outcome.sync_result.as_str(),
                                )
                                .await?;
                            repaired_count += 1;
                            state.processed_files.fetch_add(1, Ordering::SeqCst);
                            state
                                .emit_progress_throttled(
                                    "repair",
                                    JobState::Syncing,
                                    Some(restored_name.clone()),
                                    || {
                                        format!(
                                            "[사후 보정] (null) 문서 확장자 복원 완료 (Nextcloud): {} → {}",
                                            file.name, restored_name
                                        )
                                    },
                                )
                                .await;
                        }
                        Err(err) => {
                            state
                                .emit_error(
                                    "repair",
                                    JobState::Syncing,
                                    Some(file.name.clone()),
                                    format!(
                                        "[사후 보정] 문서 재업로드 실패 ({}): {}",
                                        file.name, err
                                    ),
                                )
                                .await;
                        }
                    }
                }
                Some(DetectedFileKind::ZipArchive) => {
                    let restored_name = replace_or_append_extension(&file.name, "zip");
                    match nextcloud_target
                        .upload(UploadContext {
                            source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &file.created_time,
                            modified_at: &file.modified_time,
                        })
                        .await
                    {
                        Ok(outcome) => {
                            if outcome.remote_target_id != old_remote_path {
                                let _ = nextcloud_target.delete_file(&old_remote_path).await;
                            }
                            state
                                .db
                                .update_file_reclassified(
                                    &file.source_type,
                                    &file.resource_id,
                                    &restored_name,
                                    TargetType::Nextcloud,
                                    &outcome.remote_target_id,
                                    &downloaded.sha1_hash,
                                    downloaded.size as i64,
                                    outcome.sync_result.as_str(),
                                )
                                .await?;
                            repaired_count += 1;
                            state.processed_files.fetch_add(1, Ordering::SeqCst);
                            state
                                .emit_progress_throttled(
                                    "repair",
                                    JobState::Syncing,
                                    Some(restored_name.clone()),
                                    || {
                                        format!(
                                            "[사후 보정] (null) 압축파일 확장자 복원 완료 (Nextcloud): {} → {}",
                                            file.name, restored_name
                                        )
                                    },
                                )
                                .await;
                        }
                        Err(err) => {
                            state
                                .emit_error(
                                    "repair",
                                    JobState::Syncing,
                                    Some(file.name.clone()),
                                    format!(
                                        "[사후 보정] 압축파일 재업로드 실패 ({}): {}",
                                        file.name, err
                                    ),
                                )
                                .await;
                        }
                    }
                }
                None => {
                    state
                        .emit_warn(
                            "repair",
                            JobState::Syncing,
                            Some(file.name.clone()),
                            format!(
                                "[사후 보정] Magic Bytes 미식별 — Nextcloud에 원본 유지: {}",
                                file.name
                            ),
                        )
                        .await;
                }
            }
        }
    }

    state
        .finish_job(
            "repair",
            format!(
                "[사후 보정] Nextcloud 내 livephoto.zip 및 (null) 복구 완료 ({}건 처리됨)",
                repaired_count
            ),
        )
        .await;
    Ok(repaired_count)
}

fn is_valid_immich_asset_id(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed == "existing_immich_asset" || trimmed == "immich_uploaded_id" {
        return None;
    }
    Some(trimmed.to_string())
}

pub async fn run_stage_gdrive_to_immich_album(
    state: Arc<AppState>,
    config: AppConfig,
    album_name: &str,
) -> Result<u64> {
    run_stage_gdrive_to_immich_album_with_limit(state, config, album_name, None).await
}

pub async fn run_stage_gdrive_to_immich_album_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    album_name: &str,
    limit: Option<u64>,
) -> Result<u64> {
    if config.immich_url.trim().is_empty() || config.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
        ));
    }

    let mut candidates = state.db.get_gdrive_immich_staging_candidates().await?;
    if let Some(n) = limit.filter(|&n| n > 0) {
        candidates.truncate(n as usize);
    }
    if candidates.is_empty() {
        state
            .finish_job(
                "repair",
                "[Google Drive 앨범 수집] DB에서 Google Drive 출신으로 식별된 Immich 항목이 0건입니다.",
            )
            .await;
        return Ok(0);
    }

    state
        .begin_phase("repair", JobState::Syncing, candidates.len() as u64)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[Google Drive 앨범 수집] Google Drive 출신 Immich 항목 {}건을 '{}' 앨범으로 모으는 중...",
                candidates.len(),
                album_name
            ),
        )
        .await;

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = Arc::new(ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter,
    ));

    let album_id = immich_target.ensure_album_by_name(album_name).await?;

    // Resolve placeholder/missing remote_target_id via bulk hash check when sha1_hash is available
    let mut unresolved_hashes: Vec<(String, String)> = Vec::new();
    for file in &candidates {
        if is_valid_immich_asset_id(file.remote_target_id.as_deref()).is_none() {
            if let Some(ref sha1) = file.sha1_hash {
                if !sha1.trim().is_empty() {
                    unresolved_hashes.push((file.resource_id.clone(), sha1.trim().to_string()));
                }
            }
        }
    }

    let mut resolved_by_resource: HashMap<String, String> = HashMap::new();
    for chunk in unresolved_hashes.chunks(500) {
        if state.is_stopping() {
            break;
        }
        match immich_target.check_bulk_hashes(chunk).await {
            Ok(map) => {
                for (res_id, opt_asset_id) in map {
                    if let Some(valid_id) = is_valid_immich_asset_id(opt_asset_id.as_deref()) {
                        resolved_by_resource.insert(res_id, valid_id);
                    }
                }
            }
            Err(err) => {
                state
                    .emit_error(
                        "repair",
                        JobState::Syncing,
                        None,
                        format!(
                            "[Google Drive 앨범 수집] Immich 해시 일괄 조회 실패: {}",
                            err
                        ),
                    )
                    .await;
            }
        }
    }

    if !resolved_by_resource.is_empty() {
        let healed_triples: Vec<(String, String, String)> = candidates
            .iter()
            .filter_map(|file| {
                resolved_by_resource.get(&file.resource_id).map(|asset_id| {
                    (
                        file.source_type.clone(),
                        file.resource_id.clone(),
                        asset_id.clone(),
                    )
                })
            })
            .collect();
        let _ = state
            .db
            .heal_immich_remote_target_ids(&healed_triples)
            .await;
    }

    let mut unique_asset_ids: Vec<String> = Vec::new();
    let mut seen_asset_ids = std::collections::HashSet::new();
    let mut staged_records = 0u64;

    for file in &candidates {
        if state.is_stopping() {
            break;
        }
        let resolved_id = is_valid_immich_asset_id(file.remote_target_id.as_deref())
            .or_else(|| resolved_by_resource.get(&file.resource_id).cloned());

        match resolved_id {
            Some(asset_id) => {
                staged_records += 1;
                if seen_asset_ids.insert(asset_id.clone()) {
                    unique_asset_ids.push(asset_id);
                }
            }
            None => {
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(file.name.clone()),
                        format!(
                            "[Google Drive 앨범 수집] Immich 자산 ID를 확인할 수 없어 건너뜀: {}/{}",
                            file.parent_path.trim_end_matches('/'),
                            file.name
                        ),
                    )
                    .await;
            }
        }
        state.processed_files.fetch_add(1, Ordering::SeqCst);
    }

    for chunk in unique_asset_ids.chunks(500) {
        if state.is_stopping() {
            break;
        }
        immich_target.add_assets_to_album(&album_id, chunk).await?;
    }

    let album_url = format!(
        "{}/albums/{}",
        config.immich_url.trim_end_matches('/'),
        album_id
    );
    state
        .finish_job(
            "repair",
            format!(
                "[Google Drive 앨범 수집] '{}' 앨범에 Google Drive 출신 항목 {}건(고유 자산 {}개) 담기 완료 — 앨범에서 남길 사진을 뺀 뒤 2단계 이동을 실행하세요 (확인: {})",
                album_name,
                staged_records,
                unique_asset_ids.len(),
                album_url
            ),
        )
        .await;

    Ok(staged_records)
}

pub async fn run_move_immich_album_to_nextcloud(
    state: Arc<AppState>,
    config: AppConfig,
    album_name: &str,
) -> Result<u64> {
    run_move_immich_album_to_nextcloud_with_limit(state, config, album_name, None).await
}

pub async fn run_move_immich_album_to_nextcloud_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    album_name: &str,
    limit: Option<u64>,
) -> Result<u64> {
    if !config.enable_nextcloud {
        return Err(anyhow!(
            "Nextcloud 연동이 활성화되어 있지 않습니다. 설정에서 Nextcloud를 먼저 활성화해 주세요."
        ));
    }

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = ImmichTarget::new(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        target_limiter.clone(),
    );
    let nextcloud_target = NextcloudTarget::new(
        config.nextcloud_url.clone(),
        config.nextcloud_user.clone(),
        config.nextcloud_app_password.clone(),
        config.nextcloud_base_dir.clone(),
        target_limiter,
    );

    let Some((album_id, mut assets)) = immich_target.get_album_assets_by_name(album_name).await?
    else {
        state
            .finish_job(
                "repair",
                format!(
                    "[앨범 핀포인트 이동] Immich에 '{}' 앨범이 존재하지 않습니다.",
                    album_name
                ),
            )
            .await;
        return Ok(0);
    };
    if let Some(n) = limit.filter(|&n| n > 0) {
        assets.truncate(n as usize);
    }
    if assets.is_empty() {
        state
            .finish_job(
                "repair",
                format!(
                    "[앨범 핀포인트 이동] Immich '{}' 앨범(ID: {})에 조회된 사진이 0건입니다. (앨범에 사진이 있다면 Immich API 키에 asset.read / album.read 권한이 있는지 확인해 주세요)",
                    album_name, album_id
                ),
            )
            .await;
        return Ok(0);
    }

    state
        .begin_phase("repair", JobState::Syncing, assets.len() as u64)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[앨범 핀포인트 이동] Immich '{}' 앨범 내 {}건 항목을 Nextcloud 원래 폴더로 이관합니다.",
                album_name,
                assets.len()
            ),
        )
        .await;

    let fallback_dir = config.disk_fallback_tmp_dir();
    let mut moved_count = 0u64;

    for asset in assets {
        if state.is_stopping() {
            break;
        }

        let db_record = state
            .db
            .find_file_for_immich_asset(
                &asset.id,
                asset.device_asset_id.as_deref(),
                &asset.original_file_name,
            )
            .await?;

        let (source_type, resource_id, parent_path, filename, created_at, modified_at) =
            if let Some(ref rec) = db_record {
                (
                    rec.source_type.parse().unwrap_or(SourceType::Mybox),
                    rec.resource_id.clone(),
                    rec.parent_path.clone(),
                    rec.name.clone(),
                    rec.created_time.clone(),
                    rec.modified_time.clone(),
                )
            } else {
                let fallback_name = if asset.original_file_name.trim().is_empty() {
                    format!("{}.bin", asset.id)
                } else {
                    asset.original_file_name.clone()
                };
                let now = chrono::Utc::now().to_rfc3339();
                (
                    SourceType::Mybox,
                    asset
                        .device_asset_id
                        .clone()
                        .unwrap_or_else(|| asset.id.clone()),
                    "/Immich_Moved".to_string(),
                    fallback_name,
                    now.clone(),
                    now,
                )
            };

        let chosen_tmp =
            crate::sources::resolve_temp_dir(Path::new(&config.tmp_dir), Some(&fallback_dir), None);

        let downloaded = match immich_target
            .download_asset_to_temp(&asset.id, &filename, &chosen_tmp)
            .await
        {
            Ok(d) => d,
            Err(err) => {
                state
                    .emit_error(
                        "repair",
                        JobState::Syncing,
                        Some(filename.clone()),
                        format!(
                            "[앨범 핀포인트 이동] Immich 원본 다운로드 실패 ({}): {}",
                            filename, err
                        ),
                    )
                    .await;
                continue;
            }
        };

        let outcome = match nextcloud_target
            .upload(UploadContext {
                source_type,
                file_path: downloaded.temp_guard.path(),
                resource_id: &resource_id,
                filename: &filename,
                parent_path: &parent_path,
                sha1_hash: &downloaded.sha1_hash,
                created_at: &created_at,
                modified_at: &modified_at,
            })
            .await
        {
            Ok(o) => o,
            Err(err) => {
                state
                    .emit_error(
                        "repair",
                        JobState::Syncing,
                        Some(filename.clone()),
                        format!(
                            "[앨범 핀포인트 이동] Nextcloud 업로드 실패 ({}): {}",
                            filename, err
                        ),
                    )
                    .await;
                continue;
            }
        };

        let verified = nextcloud_target
            .check_file_exists(&outcome.remote_target_id, downloaded.size as i64)
            .await
            .unwrap_or(false);
        if !verified {
            state
                .emit_warn(
                    "repair",
                    JobState::Syncing,
                    Some(filename.clone()),
                    format!(
                        "[앨범 핀포인트 이동] Nextcloud 존재 검증 실패로 Immich 삭제 보류: {}",
                        filename
                    ),
                )
                .await;
            continue;
        }

        let mut ids_to_delete = vec![asset.id.clone()];
        if let Some(ref vid) = asset.live_photo_video_id {
            if !vid.trim().is_empty() {
                ids_to_delete.push(vid.clone());
            }
        }
        if let Err(err) = immich_target.delete_assets(&ids_to_delete).await {
            state
                .emit_error(
                    "repair",
                    JobState::Syncing,
                    Some(filename.clone()),
                    format!(
                        "[앨범 핀포인트 이동] Nextcloud 업로드 완료했으나 Immich 자산 삭제 실패 ({}): {}",
                        filename, err
                    ),
                )
                .await;
        }

        if let Some(rec) = db_record {
            state
                .db
                .update_file_reclassified(
                    &rec.source_type,
                    &rec.resource_id,
                    &filename,
                    TargetType::Nextcloud,
                    &outcome.remote_target_id,
                    &downloaded.sha1_hash,
                    downloaded.size as i64,
                    outcome.sync_result.as_str(),
                )
                .await?;
        }
        state
            .db
            .reclassify_sibling_immich_records(
                &asset.id,
                &downloaded.sha1_hash,
                TargetType::Nextcloud,
                &outcome.remote_target_id,
            )
            .await?;

        moved_count += 1;
        state.processed_files.fetch_add(1, Ordering::SeqCst);
        state
            .emit_progress_throttled("repair", JobState::Syncing, Some(filename.clone()), || {
                format!(
                    "[앨범 핀포인트 이동] Immich → Nextcloud 이관 완료: {}/{}",
                    parent_path.trim_end_matches('/'),
                    filename
                )
            })
            .await;
    }

    state
        .finish_job(
            "repair",
            format!(
                "[앨범 핀포인트 이동] Immich '{}' 앨범 → Nextcloud 이관 완료 ({}건 처리됨)",
                album_name, moved_count
            ),
        )
        .await;
    Ok(moved_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::CheckpointDB;

    #[tokio::test]
    async fn test_move_immich_album_requires_enabled_nextcloud() {
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            enable_nextcloud: false,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let res = run_move_immich_album_to_nextcloud(state, cfg, "to-nextcloud").await;
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Nextcloud 연동이 활성화되어 있지 않습니다"));
    }

    #[tokio::test]
    async fn test_repair_nextcloud_anomalies_noop_when_empty() {
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig::default();
        let state = AppState::new(db, cfg.clone());

        let count = run_repair_nextcloud_anomalies(state, cfg).await.unwrap();
        assert_eq!(count, 0);
    }
}
