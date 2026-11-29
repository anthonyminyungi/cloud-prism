use crate::config::AppConfig;
use crate::db::{FileRecord, FileUpsert};
use crate::limiter::RateLimiter;
use crate::router::{
    extract_timestamp_from_filename, inspect_file_path, pick_older_timestamp,
    replace_or_append_extension, DetectedFileKind, SourceType, SyncResultKind, TargetRouter,
    TargetType,
};
use crate::sources::takeout::{
    compute_zip_signatures, is_takeout_photos_trash_or_failed, is_takeout_photos_year_folder,
    is_takeout_system_entry, list_zip_paths_in_dir, normalize_takeout_parent_path,
    zip_datetime_to_rfc3339, GoogleTakeoutProvider, ZipSignatureDto,
};
use crate::sources::{
    join_remote_path, resolve_temp_dir, sanitize_filename, try_extract_livephoto_zip,
    SourceProvider,
};
use crate::state::{AppState, JobState, LogLevel};
use crate::targets::immich::{is_valid_immich_asset_id_candidate, ImmichTarget};
use crate::targets::nextcloud::NextcloudTarget;
use crate::targets::{TargetProvider, UploadContext, VerifyStatus};
use anyhow::{anyhow, Result};
use chrono::Utc;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use zip::ZipArchive;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TakeoutReconcileVerdict {
    MissingImmich,
    MissingNextcloud,
    InImmichTrash,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TakeoutReconcileResolution {
    Pending,
    Uploaded,
    Restored,
    Failed,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TakeoutReconcileSummary {
    pub total_scanned: u64,
    pub unique_media: u64,
    pub deduped_album_copies: u64,
    pub skipped_trash_folder: u64,
    pub already_in_immich: u64,
    pub covered_by_merged_winner: u64,
    pub already_in_nextcloud: u64,
    pub in_immich_trash: u64,
    pub missing_immich: u64,
    pub missing_nextcloud: u64,
    pub uploaded_immich: u64,
    pub uploaded_nextcloud: u64,
    pub restored_from_trash: u64,
    pub failed: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TakeoutReconcileEntry {
    pub resource_id: String,
    pub zip_name: String,
    pub name: String,
    pub parent_path: String,
    pub size: i64,
    pub created_time: String,
    pub modified_time: String,
    pub sha1_hash: String,
    pub target_type: String,
    pub verdict: TakeoutReconcileVerdict,
    pub resolution: TakeoutReconcileResolution,
    pub immich_asset_id: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TakeoutReconcileReport {
    pub generated_at: String,
    pub immich_url: String,
    #[serde(default)]
    pub is_complete: bool,
    #[serde(default)]
    pub enable_nextcloud: bool,
    #[serde(default)]
    pub ignore_merged_winners: bool,
    pub zip_signatures: Vec<ZipSignatureDto>,
    pub summary: TakeoutReconcileSummary,
    pub entries: Vec<TakeoutReconcileEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TakeoutTrashRestoreResult {
    pub asset_id: String,
    pub restored_entries: u64,
    pub summary: TakeoutReconcileSummary,
}

pub fn load_takeout_reconcile_report(path: &Path) -> Option<TakeoutReconcileReport> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn save_takeout_reconcile_report(path: &Path, report: &TakeoutReconcileReport) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp_path = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(report)?;
    std::fs::write(&tmp_path, bytes)?;
    if let Err(err) = std::fs::rename(&tmp_path, path) {
        if path.exists() {
            let _ = std::fs::remove_file(path);
            std::fs::rename(&tmp_path, path)?;
        } else {
            return Err(err.into());
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ScannedEntry {
    resource_id: String,
    zip_name: String,
    name: String,
    parent_path: String,
    size: i64,
    created_time: String,
    modified_time: String,
    sha1_hash: String,
    target_type: TargetType,
    has_sidecar: bool,
    is_year_folder: bool,
}

#[derive(Debug, Clone)]
struct MediaGroup {
    canonical: ScannedEntry,
    all_resource_ids: Vec<String>,
}

fn candidate_priority_rank(e: &ScannedEntry) -> (u8, u8, u8) {
    (
        u8::from(e.is_year_folder),
        u8::from(e.has_sidecar),
        u8::from(!crate::sources::takeout::is_takeout_gdrive_entry(
            &e.resource_id,
        )),
    )
}

fn expected_nextcloud_path(base_dir: &str, parent_path: &str, filename: &str) -> String {
    let normalized_base = join_remote_path("/", base_dir);
    let mut combined = join_remote_path(
        &normalized_base,
        SourceType::Takeout.nextcloud_folder_name(),
    );
    for seg in parent_path.split('/').filter(|s| !s.is_empty()) {
        let safe_seg = sanitize_filename(seg.trim());
        if !safe_seg.is_empty() {
            combined = join_remote_path(&combined, &safe_seg);
        }
    }
    let safe_name = sanitize_filename(filename.trim());
    let safe_name = if safe_name.is_empty() {
        "unnamed_file".to_string()
    } else {
        safe_name
    };
    join_remote_path(&combined, &safe_name)
}

pub async fn run_takeout_reconcile(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
) -> Result<u64> {
    run_takeout_reconcile_with_options(state, config, dry_run, None, false).await
}

pub async fn run_takeout_reconcile_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    run_takeout_reconcile_with_options(state, config, dry_run, limit, false).await
}

pub async fn run_takeout_reconcile_with_options(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
    ignore_merged_winners: bool,
) -> Result<u64> {
    if config.immich_url.trim().is_empty() || config.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되어 있지 않습니다."
        ));
    }

    let takeout_dir = PathBuf::from(&config.takeout_dir);
    let zip_paths = list_zip_paths_in_dir(&takeout_dir)?;
    if zip_paths.is_empty() {
        return Err(anyhow!(
            "Takeout 폴더({})에 .zip 아카이브가 없습니다.",
            config.takeout_dir
        ));
    }

    let current_sigs = compute_zip_signatures(&takeout_dir)?;
    let mode_tag = match (dry_run, ignore_merged_winners) {
        (true, true) => "Takeout 순수 실물 대조 Dry-Run",
        (false, true) => "Takeout 순수 실물 누락 보충",
        (true, false) => "Takeout 누락 점검 Dry-Run",
        (false, false) => "Takeout 누락 안전 보충",
    };

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter.clone(),
    );
    let nextcloud_target = NextcloudTarget::new(
        config.nextcloud_url.clone(),
        config.nextcloud_user.clone(),
        config.nextcloud_app_password.clone(),
        config.nextcloud_base_dir.clone(),
        target_limiter,
    );

    // Step 2 fast-path: if a saved complete Dry-Run report matches current ZIP signatures, target config,
    // and strictness mode, reuse its pending/failed missing entries without re-hashing 250GB of ZIPs!
    let normalized_immich_url = config.immich_url.trim_end_matches('/');
    let cached_report = if !dry_run && limit.is_none() {
        let guard = state.takeout_reconcile_report.read().await;
        guard
            .as_ref()
            .filter(|rep| {
                rep.is_complete
                    && rep.zip_signatures == current_sigs
                    && rep.immich_url == normalized_immich_url
                    && rep.enable_nextcloud == config.enable_nextcloud
                    && rep.ignore_merged_winners == ignore_merged_winners
            })
            .cloned()
    } else {
        None
    };

    let mut report = if let Some(rep) = cached_report {
        let pending_count = rep
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e.resolution,
                    TakeoutReconcileResolution::Pending | TakeoutReconcileResolution::Failed
                ) && matches!(
                    e.verdict,
                    TakeoutReconcileVerdict::MissingImmich
                        | TakeoutReconcileVerdict::MissingNextcloud
                )
            })
            .count() as u64;
        state
            .begin_phase("takeout", JobState::Syncing, pending_count)
            .await;
        state
            .emit_event(
                "takeout",
                JobState::Syncing,
                None,
                format!(
                    "[{}] 저장된 점검 리포트 재사용 — 대용량 ZIP 재해싱 없이 누락 {}건만 보충 업로드를 시작합니다.",
                    mode_tag, pending_count
                ),
            )
            .await;
        rep
    } else {
        scan_takeout_for_reconcile(
            &state,
            &config,
            &immich_target,
            &nextcloud_target,
            &takeout_dir,
            &zip_paths,
            current_sigs,
            mode_tag,
            limit,
            ignore_merged_winners,
        )
        .await?
    };

    if dry_run || state.is_stopping() {
        persist_report(&state, &config, &report).await;
        let s = &report.summary;
        let status_label = if state.is_stopping() {
            "안전 일시정지"
        } else {
            "완료"
        };
        state
            .finish_job(
                "takeout",
                format!(
                    "[{}] {} — 전체 {}건 (고유 미디어 {}, 앨범복사 통합 {}, 휴지통폴더 제외 {}) | 활성존재 {}, 중복승자생존 {}, Nextcloud존재 {}, Immich휴지통 주의 {}, 누락 Immich {}, 누락 Nextcloud {}",
                    mode_tag,
                    status_label,
                    s.total_scanned,
                    s.unique_media,
                    s.deduped_album_copies,
                    s.skipped_trash_folder,
                    s.already_in_immich,
                    s.covered_by_merged_winner,
                    s.already_in_nextcloud,
                    s.in_immich_trash,
                    s.missing_immich,
                    s.missing_nextcloud
                ),
            )
            .await;
        return Ok(s.missing_immich + s.missing_nextcloud);
    }

    // Upload pass: extract & upload pending (and previously failed) MissingImmich / MissingNextcloud entries
    let pending_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            matches!(
                e.resolution,
                TakeoutReconcileResolution::Pending | TakeoutReconcileResolution::Failed
            ) && matches!(
                e.verdict,
                TakeoutReconcileVerdict::MissingImmich
                    | TakeoutReconcileVerdict::MissingNextcloud
            )
        })
        .map(|(i, _)| i)
        .collect();

    if pending_indices.is_empty() {
        persist_report(&state, &config, &report).await;
        state
            .finish_job(
                "takeout",
                format!(
                    "[{}] 보충 업로드할 누락 파일이 없습니다 (Immich 휴지통 주의: {}건).",
                    mode_tag, report.summary.in_immich_trash
                ),
            )
            .await;
        return Ok(0);
    }

    state
        .begin_phase("takeout", JobState::Syncing, pending_indices.len() as u64)
        .await;
    state
        .emit_event(
            "takeout",
            JobState::Syncing,
            None,
            format!(
                "[{}] 진짜 누락 파일 {}건 보충 업로드를 시작합니다.",
                mode_tag,
                pending_indices.len()
            ),
        )
        .await;

    let provider = GoogleTakeoutProvider::new(&config.takeout_dir);
    let fallback_dir = config.disk_fallback_tmp_dir();
    let mut uploaded_total = 0u64;

    for idx in pending_indices {
        if state.is_stopping() {
            break;
        }
        let entry = report.entries[idx].clone();
        let size_hint = (entry.size > 0).then_some(entry.size as u64);
        let chosen_tmp = resolve_temp_dir(Path::new(&config.tmp_dir), Some(&fallback_dir), size_hint);

        let upload_res = upload_single_missing_entry(
            &provider,
            &immich_target,
            &nextcloud_target,
            &config,
            &entry,
            &chosen_tmp,
            &fallback_dir,
        )
        .await;

        match upload_res {
            Ok((final_name, final_target, final_sha1, final_size, outcome)) => {
                let upsert = FileUpsert {
                    source_type: SourceType::Takeout.as_str().to_string(),
                    resource_id: entry.resource_id.clone(),
                    name: final_name.clone(),
                    parent_path: entry.parent_path.clone(),
                    size: final_size,
                    created_time: entry.created_time.clone(),
                    modified_time: entry.modified_time.clone(),
                    target_type: final_target.as_str().to_string(),
                    sha1_hash: Some(final_sha1.clone()),
                };
                let _ = state
                    .db
                    .upsert_reconciled_file(
                        &upsert,
                        &final_sha1,
                        &outcome.remote_target_id,
                        outcome.sync_result.as_str(),
                        Some(final_size),
                    )
                    .await;

                let prev_resolution = report.entries[idx].resolution;
                let prev_verdict = report.entries[idx].verdict;
                report.entries[idx].resolution = TakeoutReconcileResolution::Uploaded;
                if prev_resolution == TakeoutReconcileResolution::Failed {
                    report.summary.failed = report.summary.failed.saturating_sub(1);
                }
                match prev_verdict {
                    TakeoutReconcileVerdict::MissingImmich => {
                        report.summary.missing_immich =
                            report.summary.missing_immich.saturating_sub(1);
                    }
                    TakeoutReconcileVerdict::MissingNextcloud => {
                        report.summary.missing_nextcloud =
                            report.summary.missing_nextcloud.saturating_sub(1);
                    }
                    _ => {}
                }
                if final_target == TargetType::Immich {
                    report.entries[idx].immich_asset_id = Some(outcome.remote_target_id.clone());
                    report.summary.uploaded_immich += 1;
                } else {
                    report.summary.uploaded_nextcloud += 1;
                }
                report.entries[idx].reason = format!(
                    "보충 업로드 완료 ({} / {})",
                    final_target.as_str(),
                    outcome.sync_result.as_str()
                );
                uploaded_total += 1;
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                state
                    .emit_progress_throttled(
                        "takeout",
                        JobState::Syncing,
                        Some(final_name.clone()),
                        || {
                            format!(
                                "[{}] 보충 완료 [{} / {}]: {}",
                                mode_tag,
                                final_target.as_str(),
                                outcome.sync_result.as_str(),
                                final_name
                            )
                        },
                    )
                    .await;
            }
            Err(err) => {
                let err_msg = err.to_string();
                let prev_resolution = report.entries[idx].resolution;
                report.entries[idx].resolution = TakeoutReconcileResolution::Failed;
                report.entries[idx].reason = format!("보충 업로드 실패: {}", err_msg);
                if prev_resolution != TakeoutReconcileResolution::Failed {
                    report.summary.failed += 1;
                }
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                state
                    .emit_error(
                        "takeout",
                        JobState::Syncing,
                        Some(entry.name.clone()),
                        format!("[{}] 보충 업로드 실패 ({}): {}", mode_tag, entry.name, err_msg),
                    )
                    .await;
            }
        }
    }

    persist_report(&state, &config, &report).await;
    let status_label = if state.is_stopping() {
        "안전 일시정지"
    } else {
        "완료"
    };
    state
        .finish_job(
            "takeout",
            format!(
                "[{}] {} — Immich 보충 {}건, Nextcloud 보충 {}건, 실패 {}건 (Immich 휴지통 주의 {}건 · 로컬 ZIP 보존됨)",
                mode_tag,
                status_label,
                report.summary.uploaded_immich,
                report.summary.uploaded_nextcloud,
                report.summary.failed,
                report.summary.in_immich_trash
            ),
        )
        .await;

    Ok(uploaded_total)
}

#[allow(clippy::too_many_arguments)]
async fn scan_takeout_for_reconcile(
    state: &Arc<AppState>,
    config: &AppConfig,
    immich_target: &ImmichTarget,
    nextcloud_target: &NextcloudTarget,
    takeout_dir: &Path,
    zip_paths: &[PathBuf],
    zip_signatures: Vec<ZipSignatureDto>,
    mode_tag: &str,
    limit: Option<u64>,
    ignore_merged_winners: bool,
) -> Result<TakeoutReconcileReport> {
    let provider = GoogleTakeoutProvider::new(takeout_dir);
    let archive_index = tokio::task::spawn_blocking(move || provider.get_or_build_index())
        .await
        .map_err(|e| anyhow!("Takeout 인덱스 구축 스레드 오류: {}", e))??;

    let estimated_total = match limit {
        Some(l) => (archive_index.entry_to_zip.len() as u64).min(l),
        None => archive_index.entry_to_zip.len() as u64,
    };
    state
        .begin_phase("takeout", JobState::Scanning, estimated_total)
        .await;
    state
        .emit_event(
            "takeout",
            JobState::Scanning,
            None,
            format!(
                "[{}] ZIP {}개 순차 스트리밍 스캔 및 타겟 대조를 시작합니다 (예상 {}건)...",
                mode_tag,
                zip_paths.len(),
                estimated_total
            ),
        )
        .await;

    let db_rows = state
        .db
        .get_all_files_for_source(SourceType::Takeout.as_str())
        .await?;
    let db_by_resource: HashMap<String, FileRecord> = db_rows
        .into_iter()
        .map(|r| (r.resource_id.clone(), r))
        .collect();
    let db_nextcloud_ids: Arc<HashSet<String>> = Arc::new(
        db_by_resource
            .iter()
            .filter(|(_, r)| r.target_type == TargetType::Nextcloud.as_str())
            .map(|(k, _)| k.clone())
            .collect(),
    );

    let mut summary = TakeoutReconcileSummary::default();
    let mut media_groups: HashMap<String, MediaGroup> = HashMap::new();
    let mut media_order: Vec<String> = Vec::new();
    let mut nc_candidates: Vec<ScannedEntry> = Vec::new();
    let mut seen_entries: HashSet<String> = HashSet::new();

    for zip_path in zip_paths {
        if state.is_stopping() {
            break;
        }
        if let Some(lim) = limit {
            if summary.total_scanned >= lim {
                break;
            }
        }

        let zip_path_owned = zip_path.clone();
        let zip_name = zip_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("takeout.zip")
            .to_string();
        let idx_ref = Arc::clone(&archive_index);
        let enable_nextcloud = config.enable_nextcloud;
        let state_for_blocking = Arc::clone(state);
        let db_nc_ref = Arc::clone(&db_nextcloud_ids);
        let remaining_limit = limit.map(|l| l.saturating_sub(summary.total_scanned));
        let mut local_seen = std::mem::take(&mut seen_entries);

        let (batch_entries, batch_skipped_trash, returned_seen) =
            tokio::task::spawn_blocking(
                move || -> Result<(Vec<ScannedEntry>, u64, HashSet<String>)> {
                    let file = File::open(&zip_path_owned)?;
                    let mut archive = ZipArchive::new(file)?;
                    let mut out = Vec::new();
                    let mut skipped_trash = 0u64;
                    let mut buf = [0u8; 64 * 1024];

                    for i in 0..archive.len() {
                        if state_for_blocking.is_stopping() {
                            break;
                        }
                        if let Some(rem) = remaining_limit {
                            if out.len() as u64 >= rem {
                                break;
                            }
                        }

                        let (entry_name, filename, parent_path, ts) = {
                            let Ok(zf) = archive.by_index_raw(i) else {
                                continue;
                            };
                            if zf.is_dir() {
                                continue;
                            }
                            let entry_name = zf.name().to_string();
                            let path_obj = Path::new(&entry_name);
                            let filename = path_obj
                                .file_name()
                                .and_then(|n| n.to_str())
                                .unwrap_or(&entry_name)
                                .to_string();
                            if is_takeout_photos_trash_or_failed(&entry_name) {
                                skipped_trash += 1;
                                continue;
                            }
                            if is_takeout_system_entry(&entry_name, &filename) {
                                continue;
                            }
                            if !local_seen.insert(entry_name.clone()) {
                                continue;
                            }
                            let parent = path_obj
                                .parent()
                                .and_then(|p| p.to_str())
                                .map(normalize_takeout_parent_path)
                                .unwrap_or_else(|| "/".to_string());
                            let ts = zip_datetime_to_rfc3339(zf.last_modified());
                            (entry_name, filename, parent, ts)
                        };

                        let target_type = if db_nc_ref.contains(&entry_name) {
                            if enable_nextcloud {
                                TargetType::Nextcloud
                            } else {
                                continue;
                            }
                        } else {
                            match TargetRouter::classify(&filename, enable_nextcloud) {
                                Some(tt) => tt,
                                None => continue,
                            }
                        };

                        let (sha1_hash, final_size) = {
                            let mut zf = archive.by_index(i)?;
                            let mut hasher = Sha1::new();
                            let mut total = 0i64;
                            loop {
                                let n = zf.read(&mut buf)?;
                                if n == 0 {
                                    break;
                                }
                                hasher.update(&buf[..n]);
                                total += n as i64;
                            }
                            (hex::encode(hasher.finalize()), total)
                        };

                        let has_sidecar = target_type == TargetType::Immich
                            && GoogleTakeoutProvider::has_sidecar_for_entry(&idx_ref, &entry_name);
                        let is_year_folder = is_takeout_photos_year_folder(&entry_name);

                        out.push(ScannedEntry {
                            resource_id: entry_name,
                            zip_name: zip_name.clone(),
                            name: filename,
                            parent_path,
                            size: final_size,
                            created_time: ts.clone(),
                            modified_time: ts,
                            sha1_hash,
                            target_type,
                            has_sidecar,
                            is_year_folder,
                        });
                        state_for_blocking
                            .processed_files
                            .fetch_add(1, Ordering::SeqCst);
                    }

                    Ok((out, skipped_trash, local_seen))
                },
            )
            .await
            .map_err(|e| anyhow!("Takeout 스트리밍 해시 스레드 오류: {}", e))??;

        seen_entries = returned_seen;
        summary.skipped_trash_folder += batch_skipped_trash;

        for entry in batch_entries {
            summary.total_scanned += 1;
            match entry.target_type {
                TargetType::Immich => {
                    let key = entry.sha1_hash.clone();
                    match media_groups.get_mut(&key) {
                        Some(group) => {
                            summary.deduped_album_copies += 1;
                            group.all_resource_ids.push(entry.resource_id.clone());
                            if candidate_priority_rank(&entry)
                                > candidate_priority_rank(&group.canonical)
                            {
                                group.canonical = entry;
                            }
                        }
                        None => {
                            media_order.push(key.clone());
                            let res_id = entry.resource_id.clone();
                            media_groups.insert(
                                key,
                                MediaGroup {
                                    canonical: entry,
                                    all_resource_ids: vec![res_id],
                                },
                            );
                        }
                    }
                }
                TargetType::Nextcloud => {
                    nc_candidates.push(entry);
                }
            }
        }

        let current_zip_label = zip_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("takeout.zip")
            .to_string();
        state
            .emit_event(
                "takeout",
                JobState::Scanning,
                Some(current_zip_label.clone()),
                format!(
                    "[{}] ZIP 해시 스캔 완료: {} (누적 스캔 {}건, 고유 미디어 {}건)",
                    mode_tag,
                    current_zip_label,
                    summary.total_scanned,
                    media_order.len()
                ),
            )
            .await;
    }

    summary.unique_media = media_order.len() as u64;
    let mut entries: Vec<TakeoutReconcileEntry> = Vec::new();

    // 1. Check Nextcloud candidates
    if !nc_candidates.is_empty() && config.enable_nextcloud && !state.is_stopping() {
        let nc_records: Vec<FileRecord> = nc_candidates
            .iter()
            .map(|c| {
                let remote_path = db_by_resource
                    .get(&c.resource_id)
                    .and_then(|r| r.remote_target_id.clone())
                    .filter(|p| p.starts_with('/'))
                    .unwrap_or_else(|| {
                        expected_nextcloud_path(&config.nextcloud_base_dir, &c.parent_path, &c.name)
                    });
                FileRecord {
                    source_type: SourceType::Takeout.as_str().to_string(),
                    resource_id: c.resource_id.clone(),
                    name: c.name.clone(),
                    parent_path: c.parent_path.clone(),
                    size: c.size,
                    created_time: c.created_time.clone(),
                    modified_time: c.modified_time.clone(),
                    target_type: TargetType::Nextcloud.as_str().to_string(),
                    sha1_hash: (!c.sha1_hash.is_empty()).then_some(c.sha1_hash.clone()),
                    remote_target_id: Some(remote_path),
                    sync_result: None,
                    status: "UPLOADED".to_string(),
                    retry_count: 0,
                    error_msg: None,
                    updated_at: String::new(),
                }
            })
            .collect();

        let nc_map = nextcloud_target.inspect_exists_batch(&nc_records).await;
        for c in nc_candidates {
            match nc_map.get(&c.resource_id) {
                Some(VerifyStatus::Present { .. }) => {
                    summary.already_in_nextcloud += 1;
                }
                Some(VerifyStatus::TargetError(err)) => {
                    summary.failed += 1;
                    entries.push(TakeoutReconcileEntry {
                        resource_id: c.resource_id,
                        zip_name: c.zip_name,
                        name: c.name,
                        parent_path: c.parent_path,
                        size: c.size,
                        created_time: c.created_time,
                        modified_time: c.modified_time,
                        sha1_hash: c.sha1_hash,
                        target_type: TargetType::Nextcloud.as_str().to_string(),
                        verdict: TakeoutReconcileVerdict::Failed,
                        resolution: TakeoutReconcileResolution::Failed,
                        immich_asset_id: None,
                        reason: format!("Nextcloud 조회 오류: {}", err),
                    });
                }
                other => {
                    summary.missing_nextcloud += 1;
                    let reason = match other {
                        Some(VerifyStatus::SizeMismatch { expected, actual }) => format!(
                            "Nextcloud 대상 경로의 파일 크기가 다름 ({}B ≠ {}B) — 보충 업로드 대상",
                            expected, actual
                        ),
                        Some(VerifyStatus::ChecksumMismatch { expected, actual }) => {
                            let exp_short: String = expected.chars().take(8).collect();
                            let act_short: String = actual.chars().take(8).collect();
                            format!(
                                "Nextcloud 대상 경로의 파일 SHA-1 해시가 다름 ({} ≠ {}) — 보충 업로드 대상",
                                exp_short, act_short
                            )
                        }
                        _ => "Nextcloud 대상 경로에 파일이 존재하지 않음".to_string(),
                    };
                    entries.push(TakeoutReconcileEntry {
                        resource_id: c.resource_id,
                        zip_name: c.zip_name,
                        name: c.name,
                        parent_path: c.parent_path,
                        size: c.size,
                        created_time: c.created_time,
                        modified_time: c.modified_time,
                        sha1_hash: c.sha1_hash,
                        target_type: TargetType::Nextcloud.as_str().to_string(),
                        verdict: TakeoutReconcileVerdict::MissingNextcloud,
                        resolution: TakeoutReconcileResolution::Pending,
                        immich_asset_id: None,
                        reason,
                    });
                }
            }
        }
    }

    // 2. Check Immich media via trashed index + 500-item bulk-upload-check + DB merged winner survival
    if !media_order.is_empty() && !state.is_stopping() {
        let trashed_index = immich_target.fetch_trashed_asset_index().await?;
        let check_pairs: Vec<(String, String)> = media_order
            .iter()
            .filter_map(|sha1| {
                let g = media_groups.get(sha1)?;
                Some((g.canonical.resource_id.clone(), sha1.clone()))
            })
            .collect();

        let mut bulk_results: HashMap<String, Option<String>> =
            HashMap::with_capacity(check_pairs.len());
        for chunk in check_pairs.chunks(500) {
            if state.is_stopping() {
                break;
            }
            let chunk_res = immich_target.check_bulk_hashes(chunk).await?;
            bulk_results.extend(chunk_res);
        }

        // Only classify when bulk hash checks ran to completion; otherwise unchecked entries
        // would falsely appear missing.
        if !state.is_stopping() {
            // Collect DB winner asset IDs ONLY for items where original SHA-1 is NOT in Immich (`accept`)
            let mut accepted_groups: Vec<(MediaGroup, Vec<String>)> = Vec::new();
            let mut unique_winner_ids: Vec<String> = Vec::new();
            let mut seen_winner_ids: HashSet<String> = HashSet::new();
            let mut heals: Vec<(String, String, Option<String>, Option<String>)> = Vec::new();

            for sha1 in &media_order {
                let Some(group) = media_groups.remove(sha1) else {
                    continue;
                };
                let res_id = &group.canonical.resource_id;
                match bulk_results.get(res_id).and_then(|o| o.as_ref()) {
                    Some(asset_id) => {
                        let is_trashed = trashed_index.ids.contains(asset_id)
                            || trashed_index.by_sha1.contains_key(sha1);
                        if is_trashed {
                            summary.in_immich_trash += 1;
                            let resolved_trash_id =
                                is_valid_immich_asset_id_candidate(Some(asset_id))
                                    .map(str::to_string)
                                    .or_else(|| {
                                        trashed_index.by_sha1.get(sha1).map(|dto| dto.id.clone())
                                    });
                            entries.push(TakeoutReconcileEntry {
                                resource_id: group.canonical.resource_id,
                                zip_name: group.canonical.zip_name,
                                name: group.canonical.name,
                                parent_path: group.canonical.parent_path,
                                size: group.canonical.size,
                                created_time: group.canonical.created_time,
                                modified_time: group.canonical.modified_time,
                                sha1_hash: group.canonical.sha1_hash,
                                target_type: TargetType::Immich.as_str().to_string(),
                                verdict: TakeoutReconcileVerdict::InImmichTrash,
                                resolution: TakeoutReconcileResolution::Pending,
                                immich_asset_id: resolved_trash_id,
                                reason:
                                    "동일 해시 원본이 Immich 휴지통에만 보관 중입니다 (자동 복원 안 함)"
                                        .to_string(),
                            });
                        } else {
                            summary.already_in_immich += 1;
                            if let Some(valid_id) =
                                is_valid_immich_asset_id_candidate(Some(asset_id))
                            {
                                for rid in &group.all_resource_ids {
                                    if let Some(db_rec) = db_by_resource.get(rid) {
                                        if db_rec.remote_target_id.as_deref() != Some(valid_id)
                                            || db_rec.sha1_hash.as_deref() != Some(sha1.as_str())
                                        {
                                            heals.push((
                                                SourceType::Takeout.as_str().to_string(),
                                                rid.clone(),
                                                Some(valid_id.to_string()),
                                                Some(sha1.clone()),
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                    None => {
                        // Not in Immich by SHA-1; in strict exact-match mode (`ignore_merged_winners`),
                        // never trust prior DB winner remappings so every byte-exact missing photo is recovered.
                        let mut candidate_winner_ids = Vec::new();
                        if !ignore_merged_winners {
                            for rid in &group.all_resource_ids {
                                if let Some(wid) = db_by_resource.get(rid).and_then(|r| {
                                    is_valid_immich_asset_id_candidate(
                                        r.remote_target_id.as_deref(),
                                    )
                                }) {
                                    let wid_str = wid.to_string();
                                    if !candidate_winner_ids.contains(&wid_str) {
                                        candidate_winner_ids.push(wid_str.clone());
                                    }
                                    if seen_winner_ids.insert(wid_str.clone()) {
                                        unique_winner_ids.push(wid_str);
                                    }
                                }
                            }
                        }
                        accepted_groups.push((group, candidate_winner_ids));
                    }
                }
            }

            if !heals.is_empty() {
                let _ = state.db.heal_immich_hashes_and_targets(&heals).await;
            }

            let winner_statuses: HashMap<String, VerifyStatus> = stream::iter(unique_winner_ids)
                .map(|wid| async move {
                    let st = immich_target.inspect_asset_status(&wid).await;
                    (wid, st)
                })
                .buffer_unordered(8)
                .collect()
                .await;

            for (group, candidate_winner_ids) in accepted_groups {
                if !candidate_winner_ids.is_empty() {
                    if candidate_winner_ids
                        .iter()
                        .any(|wid| matches!(winner_statuses.get(wid), Some(VerifyStatus::Present { .. })))
                    {
                        summary.covered_by_merged_winner += 1;
                        continue;
                    }
                    if let Some(trashed_wid) = candidate_winner_ids.iter().find(|wid| {
                        matches!(winner_statuses.get(*wid), Some(VerifyStatus::TrashedOnTarget))
                    }) {
                        summary.in_immich_trash += 1;
                        entries.push(TakeoutReconcileEntry {
                            resource_id: group.canonical.resource_id,
                            zip_name: group.canonical.zip_name,
                            name: group.canonical.name,
                            parent_path: group.canonical.parent_path,
                            size: group.canonical.size,
                            created_time: group.canonical.created_time,
                            modified_time: group.canonical.modified_time,
                            sha1_hash: group.canonical.sha1_hash,
                            target_type: TargetType::Immich.as_str().to_string(),
                            verdict: TakeoutReconcileVerdict::InImmichTrash,
                            resolution: TakeoutReconcileResolution::Pending,
                            immich_asset_id: Some(trashed_wid.clone()),
                            reason:
                                "이전 매핑(중복 승자) 자산이 Immich 휴지통에 보관 중입니다 (자동 복원 안 함)"
                                    .to_string(),
                        });
                        continue;
                    }
                    if let Some((err_wid, err_msg)) =
                        candidate_winner_ids.iter().find_map(|wid| match winner_statuses.get(wid) {
                            Some(VerifyStatus::TargetError(err)) => {
                                Some((wid.as_str(), err.as_str()))
                            }
                            None => Some((wid.as_str(), "상태 조회 응답 없음")),
                            _ => None,
                        })
                    {
                        summary.failed += 1;
                        entries.push(TakeoutReconcileEntry {
                            resource_id: group.canonical.resource_id,
                            zip_name: group.canonical.zip_name,
                            name: group.canonical.name,
                            parent_path: group.canonical.parent_path,
                            size: group.canonical.size,
                            created_time: group.canonical.created_time,
                            modified_time: group.canonical.modified_time,
                            sha1_hash: group.canonical.sha1_hash,
                            target_type: TargetType::Immich.as_str().to_string(),
                            verdict: TakeoutReconcileVerdict::Failed,
                            resolution: TakeoutReconcileResolution::Failed,
                            immich_asset_id: Some(err_wid.to_string()),
                            reason: format!(
                                "이전 매핑(중복 승자) 자산 상태 조회 실패 (안전상 재업로드 제외): {}",
                                err_msg
                            ),
                        });
                        continue;
                    }
                }

                summary.missing_immich += 1;
                let reason = if ignore_merged_winners {
                    "Immich 활성 사진첩에 동일 SHA-1 실물 원본 미존재 (이전 중복 승자 매핑 무시) — 보충 업로드 대상"
                        .to_string()
                } else if !candidate_winner_ids.is_empty() {
                    "Immich 활성 사진첩에 원본 및 이전 병합 승자 모두 미존재 — 보충 업로드 대상"
                        .to_string()
                } else {
                    "Immich 활성 사진첩 및 휴지통에 미존재 — 보충 업로드 대상".to_string()
                };
                entries.push(TakeoutReconcileEntry {
                    resource_id: group.canonical.resource_id,
                    zip_name: group.canonical.zip_name,
                    name: group.canonical.name,
                    parent_path: group.canonical.parent_path,
                    size: group.canonical.size,
                    created_time: group.canonical.created_time,
                    modified_time: group.canonical.modified_time,
                    sha1_hash: group.canonical.sha1_hash,
                    target_type: TargetType::Immich.as_str().to_string(),
                    verdict: TakeoutReconcileVerdict::MissingImmich,
                    resolution: TakeoutReconcileResolution::Pending,
                    immich_asset_id: None,
                    reason,
                });
            }
        }
    }

    Ok(TakeoutReconcileReport {
        generated_at: Utc::now().to_rfc3339(),
        immich_url: config.immich_url.trim_end_matches('/').to_string(),
        is_complete: limit.is_none() && !state.is_stopping(),
        enable_nextcloud: config.enable_nextcloud,
        ignore_merged_winners,
        zip_signatures,
        summary,
        entries,
    })
}

#[allow(clippy::too_many_arguments)]
async fn upload_single_missing_entry(
    provider: &GoogleTakeoutProvider,
    immich_target: &ImmichTarget,
    nextcloud_target: &NextcloudTarget,
    config: &AppConfig,
    entry: &TakeoutReconcileEntry,
    chosen_tmp: &Path,
    fallback_dir: &Path,
) -> Result<(String, TargetType, String, i64, crate::targets::UploadOutcome)> {
    let downloaded = match provider
        .download_to_temp(&entry.resource_id, &entry.name, chosen_tmp)
        .await
    {
        Ok(d) => d,
        Err(_) if chosen_tmp != fallback_dir => {
            provider
                .download_to_temp(&entry.resource_id, &entry.name, fallback_dir)
                .await?
        }
        Err(e) => return Err(e),
    };

    let base_created = downloaded
        .created_time_override
        .as_deref()
        .unwrap_or(&entry.created_time);
    let filename_ts = extract_timestamp_from_filename(&entry.name);
    let resolved_created = pick_older_timestamp(base_created, filename_ts.as_deref());
    let modified_at = downloaded
        .modified_time_override
        .as_deref()
        .unwrap_or(&entry.modified_time);

    let target_type: TargetType = entry.target_type.parse()?;

    if target_type == TargetType::Nextcloud {
        if !config.enable_nextcloud {
            return Err(anyhow!("Nextcloud 연동이 비활성화되어 있습니다."));
        }
        let outcome = nextcloud_target
            .upload(UploadContext {
                source_type: SourceType::Takeout,
                file_path: downloaded.temp_guard.path(),
                resource_id: &entry.resource_id,
                filename: &entry.name,
                parent_path: &entry.parent_path,
                sha1_hash: &downloaded.sha1_hash,
                created_at: &resolved_created,
                modified_at,
            })
            .await?;
        return Ok((
            entry.name.clone(),
            TargetType::Nextcloud,
            downloaded.sha1_hash,
            downloaded.size as i64,
            outcome,
        ));
    }

    let is_livephoto_zip = TargetRouter::is_livephoto_archive_name(&entry.name);
    let is_null_ext = TargetRouter::has_null_extension(&entry.name);
    let inspected = inspect_file_path(downloaded.temp_guard.path())
        .ok()
        .flatten();

    if is_livephoto_zip || matches!(inspected, Some(DetectedFileKind::ZipArchive)) {
        let zip_path_owned = downloaded.temp_guard.path().to_path_buf();
        let zip_name_owned = entry.name.clone();
        let extract_tmp = chosen_tmp.to_path_buf();
        let extracted_opt = tokio::task::spawn_blocking(move || {
            try_extract_livephoto_zip(&zip_path_owned, &zip_name_owned, &extract_tmp)
        })
        .await
        .ok()
        .and_then(|r| r.ok())
        .flatten();

        if let Some(extracted) = extracted_opt {
            let created_with_zip = pick_older_timestamp(
                &resolved_created,
                extracted.timestamp_override.as_deref(),
            );
            let img_ts = extract_timestamp_from_filename(&extracted.image_filename);
            let final_created = pick_older_timestamp(&created_with_zip, img_ts.as_deref());
            let outcome = immich_target
                .upload_live_photo(&extracted, &entry.resource_id, &final_created, modified_at)
                .await?;
            if outcome.sync_result == SyncResultKind::Created {
                if let Some(ref meta) = downloaded.sidecar_metadata {
                    let _ = immich_target
                        .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                        .await;
                }
            }
            return Ok((
                extracted.image_filename,
                TargetType::Immich,
                extracted.image_sha1,
                extracted.image_size as i64,
                outcome,
            ));
        } else if is_livephoto_zip {
            if !config.enable_nextcloud {
                return Err(anyhow!(
                    "라이브포토 아카이브 내 유효한 사진+영상 쌍이 없으며 Nextcloud가 비활성화 상태입니다: {}",
                    entry.name
                ));
            }
            let outcome = nextcloud_target
                .upload(UploadContext {
                    source_type: SourceType::Takeout,
                    file_path: downloaded.temp_guard.path(),
                    resource_id: &entry.resource_id,
                    filename: &entry.name,
                    parent_path: &entry.parent_path,
                    sha1_hash: &downloaded.sha1_hash,
                    created_at: &resolved_created,
                    modified_at,
                })
                .await?;
            return Ok((
                entry.name.clone(),
                TargetType::Nextcloud,
                downloaded.sha1_hash,
                downloaded.size as i64,
                outcome,
            ));
        } else if !is_null_ext {
            return Err(anyhow!(
                "미디어 확장자({}) 파일이 ZIP 아카이브(PK)로 위장되어 있으나 유효한 사진이 없어 Immich 업로드를 중단합니다.",
                entry.name
            ));
        }
    }

    if is_null_ext {
        match inspected {
            Some(DetectedFileKind::Media { ext, .. }) => {
                let restored_name = replace_or_append_extension(&entry.name, ext);
                let outcome = immich_target
                    .upload(UploadContext {
                        source_type: SourceType::Takeout,
                        file_path: downloaded.temp_guard.path(),
                        resource_id: &entry.resource_id,
                        filename: &restored_name,
                        parent_path: &entry.parent_path,
                        sha1_hash: &downloaded.sha1_hash,
                        created_at: &resolved_created,
                        modified_at,
                    })
                    .await?;
                if outcome.sync_result == SyncResultKind::Created {
                    if let Some(ref meta) = downloaded.sidecar_metadata {
                        let _ = immich_target
                            .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                            .await;
                    }
                }
                return Ok((
                    restored_name,
                    TargetType::Immich,
                    downloaded.sha1_hash,
                    downloaded.size as i64,
                    outcome,
                ));
            }
            Some(DetectedFileKind::Document { ext, .. }) => {
                if !config.enable_nextcloud {
                    return Err(anyhow!(
                        "(null) 확장자 문서 파일이지만 Nextcloud가 비활성화되어 있습니다: {}",
                        entry.name
                    ));
                }
                let restored_name = replace_or_append_extension(&entry.name, ext);
                let outcome = nextcloud_target
                    .upload(UploadContext {
                        source_type: SourceType::Takeout,
                        file_path: downloaded.temp_guard.path(),
                        resource_id: &entry.resource_id,
                        filename: &restored_name,
                        parent_path: &entry.parent_path,
                        sha1_hash: &downloaded.sha1_hash,
                        created_at: &resolved_created,
                        modified_at,
                    })
                    .await?;
                return Ok((
                    restored_name,
                    TargetType::Nextcloud,
                    downloaded.sha1_hash,
                    downloaded.size as i64,
                    outcome,
                ));
            }
            Some(DetectedFileKind::ZipArchive) => {
                if !config.enable_nextcloud {
                    return Err(anyhow!(
                        "(null) 확장자 ZIP 파일이지만 Nextcloud가 비활성화되어 있습니다: {}",
                        entry.name
                    ));
                }
                let restored_name = replace_or_append_extension(&entry.name, "zip");
                let outcome = nextcloud_target
                    .upload(UploadContext {
                        source_type: SourceType::Takeout,
                        file_path: downloaded.temp_guard.path(),
                        resource_id: &entry.resource_id,
                        filename: &restored_name,
                        parent_path: &entry.parent_path,
                        sha1_hash: &downloaded.sha1_hash,
                        created_at: &resolved_created,
                        modified_at,
                    })
                    .await?;
                return Ok((
                    restored_name,
                    TargetType::Nextcloud,
                    downloaded.sha1_hash,
                    downloaded.size as i64,
                    outcome,
                ));
            }
            None => {}
        }
    }

    let upload_name = entry.name.clone();

    let outcome = immich_target
        .upload(UploadContext {
            source_type: SourceType::Takeout,
            file_path: downloaded.temp_guard.path(),
            resource_id: &entry.resource_id,
            filename: &upload_name,
            parent_path: &entry.parent_path,
            sha1_hash: &downloaded.sha1_hash,
            created_at: &resolved_created,
            modified_at,
        })
        .await?;

    if outcome.sync_result == SyncResultKind::Created {
        if let Some(ref meta) = downloaded.sidecar_metadata {
            let _ = immich_target
                .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                .await;
        }
    }

    Ok((
        upload_name,
        TargetType::Immich,
        downloaded.sha1_hash,
        downloaded.size as i64,
        outcome,
    ))
}

async fn persist_report(
    state: &Arc<AppState>,
    config: &AppConfig,
    report: &TakeoutReconcileReport,
) {
    *state.takeout_reconcile_report.write().await = Some(report.clone());
    let path = config.takeout_reconcile_report_path();
    let cloned = report.clone();
    let _ = tokio::task::spawn_blocking(move || save_takeout_reconcile_report(&path, &cloned))
        .await;
}

pub async fn execute_single_takeout_trash_restore(
    state: &Arc<AppState>,
    asset_id: &str,
) -> Result<TakeoutTrashRestoreResult> {
    let cfg = state.effective_config().await;
    if cfg.immich_url.trim().is_empty() || cfg.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되어 있지 않습니다."
        ));
    }

    let limiter = RateLimiter::new((cfg.rate_limit_rps * 10.0).max(50.0), cfg.max_retries);
    let immich_target = ImmichTarget::new_with_client(
        cfg.immich_url.clone(),
        cfg.immich_api_key.clone(),
        state.http_client.clone(),
        limiter,
    );

    immich_target
        .restore_trashed_assets(&[asset_id.to_string()])
        .await?;

    let mut restored_entries = 0u64;
    let (summary, report_to_save) = {
        let mut guard = state.takeout_reconcile_report.write().await;
        if let Some(rep) = guard.as_mut() {
            for entry in &mut rep.entries {
                if entry.verdict == TakeoutReconcileVerdict::InImmichTrash
                    && entry.resolution == TakeoutReconcileResolution::Pending
                    && entry.immich_asset_id.as_deref() == Some(asset_id)
                {
                    entry.resolution = TakeoutReconcileResolution::Restored;
                    entry.reason = "사용자 요청으로 Immich 휴지통에서 사진첩으로 복원됨".to_string();
                    restored_entries += 1;
                    rep.summary.restored_from_trash += 1;
                    rep.summary.in_immich_trash = rep.summary.in_immich_trash.saturating_sub(1);
                }
            }
            (rep.summary.clone(), Some(rep.clone()))
        } else {
            (TakeoutReconcileSummary::default(), None)
        }
    };
    if let Some(rep) = report_to_save {
        let path = cfg.takeout_reconcile_report_path();
        let _ = tokio::task::spawn_blocking(move || save_takeout_reconcile_report(&path, &rep))
            .await;
    }

    let current_state = *state.job_state.read().await;
    state
        .emit_detached_log(
            LogLevel::Info,
            "takeout",
            current_state,
            None,
            format!(
                "[Takeout 누락 점검] 사용자 요청으로 Immich 휴지통 자산 복원 완료: {}",
                asset_id
            ),
        )
        .await;

    Ok(TakeoutTrashRestoreResult {
        asset_id: asset_id.to_string(),
        restored_entries,
        summary,
    })
}
