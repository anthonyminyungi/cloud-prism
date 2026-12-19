mod duplicate_merge;
mod repair_immich;
mod repair_nextcloud;

pub use duplicate_merge::*;
pub use repair_immich::*;
pub use repair_nextcloud::*;

use crate::config::AppConfig;
use crate::db::{FileRecord, FileUpsert, SyncStats};
use crate::limiter::RateLimiter;
use crate::router::{
    extract_timestamp_from_filename, inspect_file_path, pick_older_timestamp,
    replace_or_append_extension, DetectedFileKind, SourceType, SyncResultKind, TargetRouter,
    TargetType,
};
use crate::sources::gdrive::GoogleDriveProvider;
use crate::sources::mybox::MyboxProvider;
use crate::sources::takeout::{list_takeout_archives, GoogleTakeoutProvider};
use crate::sources::{try_extract_livephoto_zip, SourceProvider};
use crate::state::{AppState, JobState};
use crate::targets::immich::ImmichTarget;
use crate::targets::nextcloud::NextcloudTarget;
use crate::targets::{TargetProvider, UploadContext, UploadOutcome, VerifyStatus};
use anyhow::{anyhow, Result};
use futures::stream::{self, StreamExt};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const SYNC_BATCH_SIZE: i64 = 100;
const DELETE_BATCH_LIMIT: i64 = 10_000;

pub fn build_source_provider(
    config: &AppConfig,
    source_type: SourceType,
    limiter: RateLimiter,
) -> Arc<dyn SourceProvider> {
    match source_type {
        SourceType::Mybox => Arc::new(MyboxProvider::new(
            config.mybox_api_base.clone(),
            config.mybox_pat.clone(),
            limiter,
        )),
        SourceType::Gdrive => Arc::new(GoogleDriveProvider::new(
            config.gdrive_api_base.clone(),
            config.gdrive_access_token.clone(),
            limiter,
        )),
        SourceType::Takeout => Arc::new(GoogleTakeoutProvider::new(&config.takeout_dir)),
    }
}

pub fn build_target_providers(
    config: &AppConfig,
    limiter: RateLimiter,
) -> HashMap<TargetType, Arc<dyn TargetProvider>> {
    let mut targets: HashMap<TargetType, Arc<dyn TargetProvider>> = HashMap::new();
    targets.insert(
        TargetType::Immich,
        Arc::new(ImmichTarget::new(
            config.immich_url.clone(),
            config.immich_api_key.clone(),
            limiter.clone(),
        )),
    );
    targets.insert(
        TargetType::Nextcloud,
        Arc::new(NextcloudTarget::new(
            config.nextcloud_url.clone(),
            config.nextcloud_user.clone(),
            config.nextcloud_app_password.clone(),
            config.nextcloud_base_dir.clone(),
            limiter,
        )),
    );
    targets
}

pub struct SyncPipeline {
    state: Arc<AppState>,
    config: AppConfig,
    source_type: SourceType,
    source: Arc<dyn SourceProvider>,
    targets: HashMap<TargetType, Arc<dyn TargetProvider>>,
    immich_target: Arc<ImmichTarget>,
    nextcloud_target: Arc<NextcloudTarget>,
    limit_files: Option<u64>,
}

impl SyncPipeline {
    pub fn from_config(state: Arc<AppState>, config: AppConfig, source_name: &str) -> Result<Self> {
        let source_type: SourceType = source_name.parse()?;
        let source_limiter = RateLimiter::new(config.rate_limit_rps, config.max_retries);
        let target_limiter =
            RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
        let source = build_source_provider(&config, source_type, source_limiter);
        let immich_target = Arc::new(ImmichTarget::new(
            config.immich_url.clone(),
            config.immich_api_key.clone(),
            target_limiter.clone(),
        ));
        let nextcloud_target = Arc::new(NextcloudTarget::new(
            config.nextcloud_url.clone(),
            config.nextcloud_user.clone(),
            config.nextcloud_app_password.clone(),
            config.nextcloud_base_dir.clone(),
            target_limiter,
        ));
        let mut targets: HashMap<TargetType, Arc<dyn TargetProvider>> = HashMap::new();
        targets.insert(TargetType::Immich, immich_target.clone());
        targets.insert(TargetType::Nextcloud, nextcloud_target.clone());

        Ok(Self {
            state,
            config,
            source_type,
            source,
            targets,
            immich_target,
            nextcloud_target,
            limit_files: None,
        })
    }

    pub fn with_limit(mut self, limit: Option<u64>) -> Self {
        self.limit_files = limit.filter(|&n| n > 0);
        self
    }

    fn is_limit_reached(&self) -> bool {
        if let Some(limit) = self.limit_files {
            self.state.processed_files.load(Ordering::SeqCst) >= limit
        } else {
            false
        }
    }

    fn source_key(&self) -> &'static str {
        self.source_type.as_str()
    }

    pub async fn run_auto(&self) -> Result<SyncStats> {
        let src = self.source_key();
        self.run_scan().await?;
        if self.state.is_stopping() {
            let stats = self.state.db.get_stats(src).await?;
            self.state
                .finish_job(src, "스캔 단계에서 안전 일시정지되었습니다.")
                .await;
            return Ok(stats);
        }
        self.run_sync().await
    }

    pub async fn run_scan(&self) -> Result<SyncStats> {
        let src = self.source_key();
        self.state.begin_phase(src, JobState::Scanning, 0).await;
        let (is_resuming, scan_started_at) = self.state.db.prepare_scan(src).await?;

        self.state
            .emit_event(
                src,
                JobState::Scanning,
                None,
                if is_resuming {
                    format!(
                        "[{}] 이전 중단 지점부터 원격 폴더 스캔을 이어받습니다.",
                        src
                    )
                } else {
                    format!("[{}] 원격 폴더 트리 및 증분 변경분 스캔을 시작합니다.", src)
                },
            )
            .await;

        while !self.state.is_stopping() && !self.is_limit_reached() {
            let pending_folders = self.state.db.get_pending_folders(src).await?;
            if pending_folders.is_empty() {
                break;
            }

            for folder in pending_folders {
                if self.state.is_stopping() || self.is_limit_reached() {
                    break;
                }
                self.scan_single_folder(&folder.folder_id, &folder.path, folder.last_cursor)
                    .await?;
            }
        }

        if !is_resuming && !self.state.is_stopping() && self.limit_files.is_none() {
            let (removed_unbacked, excluded_uploaded) = self
                .state
                .db
                .reconcile_missing_remote_items(src, &scan_started_at)
                .await?;
            if removed_unbacked > 0 || excluded_uploaded > 0 {
                self.state
                    .emit_event(
                        src,
                        JobState::Scanning,
                        None,
                        format!(
                            "[{}] 원격에서 직접 삭제된 파일 정리 완료 (NAS 백업 보존 / 동기화 큐 제외: 미백업 {}건, 백업완료 {}건)",
                            src, removed_unbacked, excluded_uploaded
                        ),
                    )
                    .await;
            }
        }

        let stats = self.state.db.get_stats(src).await?;
        self.state
            .finish_job(
                src,
                format!(
                    "[{}] 스캔 완료 (대기 파일: {}건, 스캔된 폴더: {}개)",
                    src, stats.pending_files, stats.scanned_folders
                ),
            )
            .await;
        Ok(stats)
    }

    async fn scan_single_folder(
        &self,
        folder_id: &str,
        folder_path: &str,
        mut cursor: Option<String>,
    ) -> Result<()> {
        let src = self.source_key();

        while !self.state.is_stopping() && !self.is_limit_reached() {
            let page = self
                .source
                .list_page(folder_id, folder_path, cursor.as_deref())
                .await?;

            for sub in &page.folders {
                self.state
                    .db
                    .upsert_folder(src, &sub.folder_id, &sub.path)
                    .await?;
            }

            let mut upserts: Vec<FileUpsert> = page
                .files
                .into_iter()
                .filter_map(|rf| {
                    let target_type =
                        TargetRouter::classify(&rf.name, self.config.enable_nextcloud)?;
                    Some(FileUpsert {
                        source_type: src.to_string(),
                        resource_id: rf.resource_id,
                        name: rf.name,
                        parent_path: rf.parent_path,
                        size: rf.size,
                        created_time: rf.created_time,
                        modified_time: rf.modified_time,
                        target_type: target_type.as_str().to_string(),
                        sha1_hash: rf.sha1_hash,
                    })
                })
                .collect();

            let mut truncated_by_limit = false;
            if let Some(limit) = self.limit_files {
                let current = self.state.processed_files.load(Ordering::SeqCst);
                let remaining = limit.saturating_sub(current) as usize;
                if upserts.len() > remaining {
                    upserts.truncate(remaining);
                    truncated_by_limit = true;
                }
            }

            if !upserts.is_empty() {
                let added = self.state.db.upsert_files(&upserts).await?;
                self.state
                    .processed_files
                    .fetch_add(added as u64, Ordering::SeqCst);
                self.state
                    .emit_progress_throttled(
                        src,
                        JobState::Scanning,
                        Some(folder_path.to_string()),
                        || {
                            format!(
                                "폴더 스캔 중: {} (발견된 파일 {}건 체크포인트 등록)",
                                folder_path, added
                            )
                        },
                    )
                    .await;
            }

            if truncated_by_limit || self.is_limit_reached() {
                break;
            }

            if let Some(next_c) = page.next_cursor {
                self.state
                    .db
                    .update_folder_cursor(src, folder_id, Some(&next_c))
                    .await?;
                cursor = Some(next_c);
            } else {
                self.state.db.mark_folder_scanned(src, folder_id).await?;
                break;
            }
        }

        Ok(())
    }

    pub async fn run_sync(&self) -> Result<SyncStats> {
        let src = self.source_key();
        let initial_stats = self.state.db.get_stats(src).await?;
        let planned_total = match self.limit_files {
            Some(limit) => (initial_stats.pending_files as u64).min(limit),
            None => initial_stats.pending_files as u64,
        };
        self.state
            .begin_phase(src, JobState::Syncing, planned_total)
            .await;
        self.state
            .emit_event(
                src,
                JobState::Syncing,
                None,
                format!(
                    "[{}] 동기화 시작 (대상 항목: {}건 / 전체 대기: {}건, 워커 수: {})",
                    src, planned_total, initial_stats.pending_files, self.config.concurrency
                ),
            )
            .await;

        let max_retries = self.config.max_retries as i64;
        let concurrency = self.config.concurrency.max(1);

        while !self.state.is_stopping() && !self.is_limit_reached() {
            let batch_size = match self.limit_files {
                Some(limit) => {
                    let done = self.state.processed_files.load(Ordering::SeqCst);
                    let rem = limit.saturating_sub(done);
                    if rem == 0 {
                        break;
                    }
                    rem.min(SYNC_BATCH_SIZE as u64) as i64
                }
                None => SYNC_BATCH_SIZE,
            };

            let batch = self
                .state
                .db
                .get_pending_files_for_config(
                    src,
                    max_retries,
                    batch_size,
                    self.config.enable_nextcloud,
                )
                .await?;
            if batch.is_empty() {
                break;
            }

            stream::iter(batch)
                .for_each_concurrent(concurrency, |file| async move {
                    if !self.state.is_stopping() && !self.is_limit_reached() {
                        self.sync_single_file(file).await;
                    }
                })
                .await;
        }

        if self.source_type == SourceType::Takeout {
            self.cleanup_takeout_archives_after_sync().await?;
        }

        let stats = self.state.db.get_stats(src).await?;
        self.state
            .finish_job(
                src,
                format!(
                    "[{}] 동기화 완료 (Immich 신규: {}, 중복 스킵: {}, Nextcloud: {}, 실패: {})",
                    src,
                    stats.uploaded_immich_created,
                    stats.uploaded_immich_duplicate,
                    stats.uploaded_nextcloud,
                    stats.failed_files
                ),
            )
            .await;
        Ok(stats)
    }

    async fn inspect_uploaded_batch(
        &self,
        files: &[FileRecord],
        phase_state: JobState,
    ) -> HashMap<String, VerifyStatus> {
        let src = self.source_key();
        let mut by_target: HashMap<TargetType, Vec<FileRecord>> = HashMap::new();
        let mut results = HashMap::with_capacity(files.len());
        let mut record_lookup: HashMap<&str, &FileRecord> = HashMap::with_capacity(files.len());

        for f in files {
            record_lookup.insert(f.resource_id.as_str(), f);
            match f.target_type.parse::<TargetType>() {
                Ok(t) => by_target.entry(t).or_default().push(f.clone()),
                Err(_) => {
                    results.insert(
                        f.resource_id.clone(),
                        VerifyStatus::TargetError(format!(
                            "알 수 없는 타겟 타입: {}",
                            f.target_type
                        )),
                    );
                }
            }
        }

        for (target_type, group) in by_target {
            if self.state.is_stopping() {
                break;
            }
            self.state
                .emit_event(
                    src,
                    phase_state,
                    None,
                    format!(
                        "[{}] 타겟 재검증 진행 중 ({}: {}건)...",
                        src,
                        target_type,
                        group.len()
                    ),
                )
                .await;

            match self.targets.get(&target_type) {
                Some(target) => {
                    let map = target.inspect_exists_batch(&group).await;
                    results.extend(map);
                }
                None => {
                    for f in group {
                        results.insert(
                            f.resource_id,
                            VerifyStatus::TargetError(format!(
                                "등록되지 않은 타겟 플러그인: {}",
                                target_type
                            )),
                        );
                    }
                }
            }
        }

        let mut heals: Vec<(String, String, Option<String>, Option<String>)> = Vec::new();
        for (res_id, status) in &results {
            if let VerifyStatus::Present {
                healed_target_id,
                healed_sha1,
            } = status
            {
                if healed_target_id.is_some() || healed_sha1.is_some() {
                    if let Some(rec) = record_lookup.get(res_id.as_str()) {
                        heals.push((
                            rec.source_type.clone(),
                            rec.resource_id.clone(),
                            healed_target_id.clone(),
                            healed_sha1.clone(),
                        ));
                    }
                }
            }
        }
        if !heals.is_empty() {
            let _ = self.state.db.heal_immich_hashes_and_targets(&heals).await;
        }

        results
    }

    async fn cleanup_takeout_archives_after_sync(&self) -> Result<()> {
        let src = self.source_key();
        let archives = list_takeout_archives(&self.config.takeout_dir);
        if archives.is_empty() || self.state.is_stopping() {
            return Ok(());
        }

        if !self.config.takeout_auto_delete_zips {
            self.state
                .emit_warn(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] Takeout 로컬 ZIP 자동 삭제 옵션이 꺼져 있어 로컬 ZIP {}개를 보존합니다.",
                        src,
                        archives.len()
                    ),
                )
                .await;
            return Ok(());
        }

        if let Some(limit) = self.limit_files {
            self.state
                .emit_warn(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 테스트 건수 제한({}건) 실행이므로 로컬 ZIP 아카이브 자동 삭제를 건너뜁니다.",
                        src, limit
                    ),
                )
                .await;
            return Ok(());
        }

        if !self.config.enable_nextcloud {
            let takeout_provider = GoogleTakeoutProvider::new(&self.config.takeout_dir);
            let skipped_docs = takeout_provider
                .count_unclassified_files(false)
                .unwrap_or(0);
            if skipped_docs > 0 {
                self.state
                    .emit_warn(
                        src,
                        JobState::Syncing,
                        None,
                        format!(
                            "[{}] ZIP 내에 Nextcloud 미사용으로 건너뛴 일반 문서 파일 {}건이 포함되어 있어 로컬 ZIP 아카이브를 보존합니다.",
                            src, skipped_docs
                        ),
                    )
                    .await;
                return Ok(());
            }
        }

        let stats = self.state.db.get_stats(src).await?;
        if stats.scanned_folders == 0 || stats.pending_folders > 0 {
            self.state
                .emit_warn(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 전체 ZIP 스캔이 완료되지 않아 로컬 ZIP 아카이브를 보존합니다.",
                        src
                    ),
                )
                .await;
            return Ok(());
        }

        if stats.total_files == 0 || stats.pending_files > 0 || stats.failed_files > 0 {
            self.state
                .emit_warn(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 미완료 항목(전체 {}, 대기 {}, 실패 {})이 있어 로컬 ZIP 아카이브를 보존합니다.",
                        src, stats.total_files, stats.pending_files, stats.failed_files
                    ),
                )
                .await;
            return Ok(());
        }

        let fetch_limit = stats.total_files.max(DELETE_BATCH_LIMIT);
        let uploaded = self
            .state
            .db
            .get_uploaded_files_for_delete(src, fetch_limit)
            .await?;

        if uploaded.is_empty() {
            self.state
                .emit_warn(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 검증 가능한 신규 백업(UPLOADED) 항목이 0건이어서 로컬 ZIP 아카이브를 보존합니다. 재처리 확인은 [누락 점검]을 사용해 주세요.",
                        src
                    ),
                )
                .await;
            return Ok(());
        }

        self.state
            .emit_event(
                src,
                JobState::Syncing,
                None,
                format!(
                    "[{}] 로컬 ZIP 자동 정리 전 타겟 존재 재검증 중 ({}건)...",
                    src,
                    uploaded.len()
                ),
            )
            .await;

        let verified_map = self
            .inspect_uploaded_batch(&uploaded, JobState::Syncing)
            .await;
        for file in &uploaded {
            if self.state.is_stopping() {
                return Ok(());
            }
            let st = verified_map.get(&file.resource_id);
            if !matches!(st, Some(VerifyStatus::Present { .. })) {
                let reason = match st {
                    Some(VerifyStatus::TrashedOnTarget) => "타겟 휴지통에 보관 중".to_string(),
                    Some(VerifyStatus::MissingOnTarget) | None => "타겟 미존재".to_string(),
                    Some(VerifyStatus::SizeMismatch { expected, actual }) => {
                        format!("크기 불일치 ({} != {})", expected, actual)
                    }
                    Some(VerifyStatus::ChecksumMismatch { expected, actual }) => {
                        let exp_short: String = expected.chars().take(8).collect();
                        let act_short: String = actual.chars().take(8).collect();
                        format!("해시 불일치 ({} != {})", exp_short, act_short)
                    }
                    Some(VerifyStatus::TargetError(err)) => format!("통신 오류: {}", err),
                    Some(VerifyStatus::Present { .. }) => unreachable!(),
                };
                self.state
                    .emit_warn(
                        src,
                        JobState::Syncing,
                        Some(file.name.clone()),
                        format!(
                            "[{}] 타겟 재검증 실패({}) 항목이 있어 로컬 ZIP 삭제를 중단합니다: {} ({})",
                            src, reason, file.name, file.target_type
                        ),
                    )
                    .await;
                return Ok(());
            }
        }

        let deleted_ids: Vec<String> = uploaded.iter().map(|f| f.resource_id.clone()).collect();
        self.state
            .db
            .mark_files_deleted_batch(src, &deleted_ids)
            .await?;

        let dir_path = Path::new(&self.config.takeout_dir);
        let mut removed_count = 0usize;
        let mut freed_bytes = 0u64;
        for arch in &archives {
            let zip_path = dir_path.join(&arch.name);
            match tokio::fs::remove_file(&zip_path).await {
                Ok(()) => {
                    removed_count += 1;
                    freed_bytes += arch.size_bytes;
                }
                Err(err) => {
                    self.state
                        .emit_warn(
                            src,
                            JobState::Syncing,
                            Some(arch.name.clone()),
                            format!("[{}] 로컬 ZIP 삭제 실패 ({}): {}", src, arch.name, err),
                        )
                        .await;
                }
            }
        }

        if removed_count > 0 {
            let remaining = list_takeout_archives(&self.config.takeout_dir);
            if remaining.is_empty() {
                self.state
                    .record_connection_result(
                        "takeout",
                        false,
                        format!(
                            "동기화 및 검증 완료 후 ZIP {}개 자동 삭제됨 (새 ZIP 업로드 대기)",
                            removed_count
                        ),
                    )
                    .await;
            }
            self.state
                .emit_event(
                    src,
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 타겟 재검증 통과 — 로컬 Takeout ZIP {}개 자동 삭제 완료 ({} bytes 회수)",
                        src, removed_count, freed_bytes
                    ),
                )
                .await;
        }

        Ok(())
    }

    async fn sync_single_file(&self, file: FileRecord) {
        let src = self.source_key();
        let max_retries = self.config.max_retries as i64;

        self.state
            .emit_progress_throttled(src, JobState::Syncing, Some(file.name.clone()), || {
                format!(
                    "처리 중: {}/{}",
                    file.parent_path.trim_end_matches('/'),
                    file.name
                )
            })
            .await;

        match self.transfer_file(&file).await {
            Ok((sha1, actual_size, outcome, reclassified)) => {
                let result_str = outcome.sync_result.as_str();
                let _ = self
                    .state
                    .db
                    .mark_file_uploaded_with_size(
                        src,
                        &file.resource_id,
                        &sha1,
                        &outcome.remote_target_id,
                        result_str,
                        actual_size,
                    )
                    .await;
                let (final_name, final_target) = if let Some((new_name, new_target)) = reclassified
                {
                    let _ = self
                        .state
                        .db
                        .update_file_reclassified(
                            src,
                            &file.resource_id,
                            &new_name,
                            new_target,
                            &outcome.remote_target_id,
                            &sha1,
                            actual_size.unwrap_or(file.size),
                            result_str,
                        )
                        .await;
                    (new_name, new_target.as_str().to_string())
                } else {
                    (file.name.clone(), file.target_type.clone())
                };
                self.state.processed_files.fetch_add(1, Ordering::SeqCst);
                self.state
                    .emit_progress_throttled(
                        src,
                        JobState::Syncing,
                        Some(final_name.clone()),
                        || {
                            format!(
                                "이주 완료 [{} / {}]: {}",
                                final_target, result_str, final_name
                            )
                        },
                    )
                    .await;
            }
            Err(err) => {
                let err_str = err.to_string();
                let _ = self
                    .state
                    .db
                    .mark_file_failed(src, &file.resource_id, &err_str, max_retries)
                    .await;
                self.state
                    .emit_error(
                        src,
                        JobState::Syncing,
                        Some(file.name.clone()),
                        format!("오류 발생 ({}): {}", file.name, err_str),
                    )
                    .await;
            }
        }
    }

    async fn transfer_file(
        &self,
        file: &FileRecord,
    ) -> Result<(
        String,
        Option<i64>,
        UploadOutcome,
        Option<(String, TargetType)>,
    )> {
        let target_type: TargetType = file.target_type.parse()?;
        let target = self
            .targets
            .get(&target_type)
            .ok_or_else(|| anyhow!("등록되지 않은 타겟 플러그인: {}", target_type))?;

        let is_livephoto_zip = TargetRouter::is_livephoto_archive_name(&file.name);
        let is_null_ext = TargetRouter::has_null_extension(&file.name);

        // Zero-download fast path if source metadata already includes a SHA-1 checksum
        if !is_livephoto_zip && !is_null_ext {
            if let Some(ref existing_sha1) = file.sha1_hash {
                if let Ok(Some(existing_asset_id)) = target
                    .precheck_duplicate(&file.resource_id, existing_sha1)
                    .await
                {
                    return Ok((
                        existing_sha1.clone(),
                        None,
                        UploadOutcome {
                            remote_target_id: existing_asset_id,
                            sync_result: SyncResultKind::Duplicate,
                        },
                        None,
                    ));
                }
            }
        }

        let fallback_dir = self.config.disk_fallback_tmp_dir();
        let size_hint = if file.size > 0 {
            Some(file.size as u64)
        } else {
            None
        };
        let chosen_tmp = crate::sources::resolve_temp_dir(
            Path::new(&self.config.tmp_dir),
            Some(&fallback_dir),
            size_hint,
        );
        let downloaded = match self
            .source
            .download_to_temp(&file.resource_id, &file.name, &chosen_tmp)
            .await
        {
            Ok(d) => d,
            Err(_first_err) if chosen_tmp != fallback_dir => {
                self.source
                    .download_to_temp(&file.resource_id, &file.name, &fallback_dir)
                    .await?
            }
            Err(err) => return Err(err),
        };

        let base_created = downloaded
            .created_time_override
            .as_deref()
            .unwrap_or(&file.created_time);
        let filename_ts = extract_timestamp_from_filename(&file.name);
        let resolved_created = pick_older_timestamp(base_created, filename_ts.as_deref());
        let modified_at = downloaded
            .modified_time_override
            .as_deref()
            .unwrap_or(&file.modified_time);

        let inspected = if is_null_ext || target_type == TargetType::Immich {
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
                let created_with_zip = pick_older_timestamp(
                    &resolved_created,
                    extracted.timestamp_override.as_deref(),
                );
                let img_ts = extract_timestamp_from_filename(&extracted.image_filename);
                let final_created = pick_older_timestamp(&created_with_zip, img_ts.as_deref());

                let outcome = self
                    .immich_target
                    .upload_live_photo(&extracted, &file.resource_id, &final_created, modified_at)
                    .await?;
                if outcome.sync_result == SyncResultKind::Created {
                    if let Some(ref meta) = downloaded.sidecar_metadata {
                        let _ = self
                            .immich_target
                            .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                            .await;
                    }
                }

                let db_size = if !is_livephoto_zip
                    && !is_null_ext
                    && file.size > 0
                    && extracted.image_filename == file.name
                {
                    file.size
                } else {
                    extracted.image_size as i64
                };

                return Ok((
                    extracted.image_sha1,
                    Some(db_size),
                    outcome,
                    Some((extracted.image_filename, TargetType::Immich)),
                ));
            } else if is_livephoto_zip {
                // Not a valid Live Photo pair inside the archive; fall back to Nextcloud if enabled
                if !self.config.enable_nextcloud {
                    return Err(anyhow!(
                        "라이브포토 아카이브 내 유효한 사진+영상 쌍이 없으며 Nextcloud가 비활성화 상태입니다: {}",
                        file.name
                    ));
                }
                let outcome = self
                    .nextcloud_target
                    .upload(UploadContext {
                        source_type: self.source_type,
                        file_path: downloaded.temp_guard.path(),
                        resource_id: &file.resource_id,
                        filename: &file.name,
                        parent_path: &file.parent_path,
                        sha1_hash: &downloaded.sha1_hash,
                        created_at: &resolved_created,
                        modified_at,
                    })
                    .await?;
                return Ok((
                    downloaded.sha1_hash.clone(),
                    Some(downloaded.size as i64),
                    outcome,
                    Some((file.name.clone(), TargetType::Nextcloud)),
                ));
            } else if !is_null_ext && target_type == TargetType::Immich {
                return Err(anyhow!(
                    "미디어 확장자({}) 파일이 ZIP 아카이브(PK)로 위장되어 있으나 유효한 사진이 없어 Immich 업로드를 중단합니다.",
                    file.name
                ));
            }
        }

        if is_null_ext {
            match inspected {
                Some(DetectedFileKind::Media { ext, .. }) => {
                    let restored_name = replace_or_append_extension(&file.name, ext);
                    let outcome = self
                        .immich_target
                        .upload(UploadContext {
                            source_type: self.source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &resolved_created,
                            modified_at,
                        })
                        .await?;
                    if outcome.sync_result == SyncResultKind::Created {
                        if let Some(ref meta) = downloaded.sidecar_metadata {
                            let _ = self
                                .immich_target
                                .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                                .await;
                        }
                    }
                    return Ok((
                        downloaded.sha1_hash.clone(),
                        Some(downloaded.size as i64),
                        outcome,
                        Some((restored_name, TargetType::Immich)),
                    ));
                }
                Some(DetectedFileKind::Document { ext, .. }) => {
                    let restored_name = replace_or_append_extension(&file.name, ext);
                    let outcome = self
                        .nextcloud_target
                        .upload(UploadContext {
                            source_type: self.source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &resolved_created,
                            modified_at,
                        })
                        .await?;
                    return Ok((
                        downloaded.sha1_hash.clone(),
                        Some(downloaded.size as i64),
                        outcome,
                        Some((restored_name, TargetType::Nextcloud)),
                    ));
                }
                Some(DetectedFileKind::ZipArchive) => {
                    let restored_name = replace_or_append_extension(&file.name, "zip");
                    let outcome = self
                        .nextcloud_target
                        .upload(UploadContext {
                            source_type: self.source_type,
                            file_path: downloaded.temp_guard.path(),
                            resource_id: &file.resource_id,
                            filename: &restored_name,
                            parent_path: &file.parent_path,
                            sha1_hash: &downloaded.sha1_hash,
                            created_at: &resolved_created,
                            modified_at,
                        })
                        .await?;
                    return Ok((
                        downloaded.sha1_hash.clone(),
                        Some(downloaded.size as i64),
                        outcome,
                        Some((restored_name, TargetType::Nextcloud)),
                    ));
                }
                None => {}
            }
        }

        let outcome = target
            .upload(UploadContext {
                source_type: self.source_type,
                file_path: downloaded.temp_guard.path(),
                resource_id: &file.resource_id,
                filename: &file.name,
                parent_path: &file.parent_path,
                sha1_hash: &downloaded.sha1_hash,
                created_at: &resolved_created,
                modified_at,
            })
            .await?;

        if target_type == TargetType::Immich && outcome.sync_result == SyncResultKind::Created {
            if let Some(ref meta) = downloaded.sidecar_metadata {
                let _ = self
                    .immich_target
                    .apply_sidecar_metadata_if_missing(&outcome.remote_target_id, meta)
                    .await;
            }
        }

        Ok((
            downloaded.sha1_hash.clone(),
            Some(downloaded.size as i64),
            outcome,
            None,
        ))
    }

    pub async fn run_delete(&self, dry_run: bool) -> Result<SyncStats> {
        self.run_delete_with_options(dry_run, false).await
    }

    pub async fn run_delete_with_options(
        &self,
        dry_run: bool,
        include_target_deleted: bool,
    ) -> Result<SyncStats> {
        let src = self.source_key();
        let _ = self.state.db.heal_misclassified_nextcloud_targets().await;
        let initial_stats = self.state.db.get_stats(src).await?;
        let fetch_limit = initial_stats.total_files.max(DELETE_BATCH_LIMIT);
        let uploaded = self
            .state
            .db
            .get_uploaded_files_for_delete(src, fetch_limit)
            .await?;
        self.state
            .begin_phase(src, JobState::Deleting, uploaded.len() as u64)
            .await;

        let mode_suffix = if include_target_deleted {
            " · 타겟 선삭제 포함"
        } else {
            ""
        };
        self.state
            .emit_event(
                src,
                JobState::Deleting,
                None,
                if dry_run {
                    format!(
                        "[{}] 원격 삭제 시뮬레이션(Dry-Run) 시작 (대상: {}건{})",
                        src,
                        uploaded.len(),
                        mode_suffix
                    )
                } else {
                    format!(
                        "[{}] 재검증 후 원격 휴지통 삭제 시작 (대상: {}건{})",
                        src,
                        uploaded.len(),
                        mode_suffix
                    )
                },
            )
            .await;

        if uploaded.is_empty() {
            let stats = self.state.db.get_stats(src).await?;
            self.state
                .finish_job(
                    src,
                    format!("[{}] 정리 대상(UPLOADED) 파일이 없습니다.", src),
                )
                .await;
            return Ok(stats);
        }

        let total_checked = uploaded.len();
        let verified_map = self
            .inspect_uploaded_batch(&uploaded, JobState::Deleting)
            .await;

        if self.state.is_stopping() {
            let stats = self.state.db.get_stats(src).await?;
            self.state
                .finish_job(
                    src,
                    format!("[{}] 삭제 작업이 안전 일시정지되었습니다.", src),
                )
                .await;
            return Ok(stats);
        }

        // Per-target safety circuit breaker when `include_target_deleted` is enabled
        let mut tripped_targets: HashSet<TargetType> = HashSet::new();
        if include_target_deleted {
            let mut per_target: HashMap<TargetType, (usize, usize, usize)> = HashMap::new();
            for file in &uploaded {
                let Ok(tt) = file.target_type.parse::<TargetType>() else {
                    continue;
                };
                let entry = per_target.entry(tt).or_insert((0, 0, 0));
                entry.0 += 1;
                match verified_map.get(&file.resource_id) {
                    Some(VerifyStatus::Present { .. } | VerifyStatus::TrashedOnTarget) => {
                        entry.1 += 1;
                    }
                    Some(VerifyStatus::MissingOnTarget) => {
                        entry.2 += 1;
                    }
                    _ => {}
                }
            }
            for (tt, (target_total, alive_count, missing_count)) in per_target {
                if missing_count > 0 && alive_count == 0 && target_total >= 5 {
                    tripped_targets.insert(tt);
                    self.state
                        .emit_warn(
                            src,
                            JobState::Deleting,
                            None,
                            format!(
                                "[안전 차단] {} 검증 대상 {}건 중 타겟에 존재하는 파일이 0건입니다. 스토리지 마운트 해제 또는 빈 서버 연결 사고 방지를 위해 선삭제 항목 자동 정리를 보류합니다.",
                                tt, target_total
                            ),
                        )
                        .await;
                }
            }
        }

        let mut eligible: Vec<FileRecord> = Vec::with_capacity(uploaded.len());
        let mut cnt_present = 0usize;
        let mut cnt_trashed = 0usize;
        let mut cnt_included_missing = 0usize;
        let mut cnt_held_missing = 0usize;
        let mut cnt_held_mismatch = 0usize;
        let mut cnt_held_error = 0usize;
        let mut held_sample_logs = 0u32;
        const MAX_HELD_SAMPLE_LOGS: u32 = 20;

        for file in uploaded {
            let status = verified_map
                .get(&file.resource_id)
                .cloned()
                .unwrap_or_else(|| VerifyStatus::TargetError("검증 결과 누락".to_string()));

            match status {
                VerifyStatus::Present { .. } => {
                    cnt_present += 1;
                    eligible.push(file);
                }
                VerifyStatus::TrashedOnTarget => {
                    cnt_trashed += 1;
                    eligible.push(file);
                }
                VerifyStatus::MissingOnTarget => {
                    let tripped = file
                        .target_type
                        .parse::<TargetType>()
                        .map(|tt| tripped_targets.contains(&tt))
                        .unwrap_or(false);
                    if include_target_deleted && !tripped {
                        cnt_included_missing += 1;
                        eligible.push(file);
                    } else {
                        cnt_held_missing += 1;
                        if held_sample_logs < MAX_HELD_SAMPLE_LOGS {
                            held_sample_logs += 1;
                            self.state
                                .emit_warn(
                                    src,
                                    JobState::Deleting,
                                    Some(file.name.clone()),
                                    format!(
                                        "⚠️ 삭제 보류 (타겟 미존재): {} ({})",
                                        file.name, file.target_type
                                    ),
                                )
                                .await;
                        }
                    }
                }
                VerifyStatus::SizeMismatch { expected, actual } => {
                    cnt_held_mismatch += 1;
                    if held_sample_logs < MAX_HELD_SAMPLE_LOGS {
                        held_sample_logs += 1;
                        self.state
                            .emit_warn(
                                src,
                                JobState::Deleting,
                                Some(file.name.clone()),
                                format!(
                                    "⚠️ 삭제 보류 (크기 불일치 {} != {}): {} ({})",
                                    expected, actual, file.name, file.target_type
                                ),
                            )
                            .await;
                    }
                }
                VerifyStatus::ChecksumMismatch { expected, actual } => {
                    cnt_held_mismatch += 1;
                    if held_sample_logs < MAX_HELD_SAMPLE_LOGS {
                        held_sample_logs += 1;
                        let exp_short: String = expected.chars().take(8).collect();
                        let act_short: String = actual.chars().take(8).collect();
                        self.state
                            .emit_warn(
                                src,
                                JobState::Deleting,
                                Some(file.name.clone()),
                                format!(
                                    "⚠️ 삭제 보류 (해시 불일치 {} != {}): {} ({})",
                                    exp_short, act_short, file.name, file.target_type
                                ),
                            )
                            .await;
                    }
                }
                VerifyStatus::TargetError(err) => {
                    cnt_held_error += 1;
                    if held_sample_logs < MAX_HELD_SAMPLE_LOGS {
                        held_sample_logs += 1;
                        self.state
                            .emit_warn(
                                src,
                                JobState::Deleting,
                                Some(file.name.clone()),
                                format!(
                                    "⚠️ 삭제 보류 (타겟 통신 오류: {}): {} ({})",
                                    err, file.name, file.target_type
                                ),
                            )
                            .await;
                    }
                }
            }
        }

        let held_total = cnt_held_missing + cnt_held_mismatch + cnt_held_error;
        let eligible_total = eligible.len();

        if dry_run {
            self.state
                .processed_files
                .store(total_checked as u64, Ordering::SeqCst);
            let stats = self.state.db.get_stats(src).await?;
            self.state
                .finish_job(
                    src,
                    format!(
                        "[{}] 삭제 Dry-Run 완료 — 정리 가능 {}건 (타겟 보관 {}, 타겟 휴지통 {}, 타겟 선삭제 포함 {}) · 보류 {}건 (타겟 미존재 {}, 크기 불일치 {}, 통신 오류 {})",
                        src,
                        eligible_total,
                        cnt_present,
                        cnt_trashed,
                        cnt_included_missing,
                        held_total,
                        cnt_held_missing,
                        cnt_held_mismatch,
                        cnt_held_error
                    ),
                )
                .await;
            return Ok(stats);
        }

        if held_total > 0 {
            self.state
                .processed_files
                .fetch_add(held_total as u64, Ordering::SeqCst);
        }

        let concurrency = self.config.concurrency.max(1);
        let mut deleted_total = 0u64;
        let mut delete_failed_total = 0u64;
        let mut fail_logs = 0u32;

        for chunk in eligible.chunks(100) {
            if self.state.is_stopping() {
                break;
            }
            let chunk_vec: Vec<FileRecord> = chunk.to_vec();
            let outcomes: Vec<Option<(FileRecord, Result<()>)>> = stream::iter(chunk_vec)
                .map(|file| async move {
                    if self.state.is_stopping() {
                        return None;
                    }
                    let res = self.source.delete_resource(&file.resource_id).await;
                    Some((file, res))
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;

            let mut deleted_ids: Vec<String> = Vec::new();
            let mut last_deleted_name: Option<String> = None;

            for item in outcomes.into_iter().flatten() {
                let (file, res) = item;
                self.state.processed_files.fetch_add(1, Ordering::SeqCst);
                match res {
                    Ok(()) => {
                        deleted_total += 1;
                        last_deleted_name = Some(file.name);
                        deleted_ids.push(file.resource_id);
                    }
                    Err(err) => {
                        delete_failed_total += 1;
                        if fail_logs < 30 {
                            fail_logs += 1;
                            self.state
                                .emit_error(
                                    src,
                                    JobState::Deleting,
                                    Some(file.name.clone()),
                                    format!("원격 삭제 실패 ({}): {}", file.name, err),
                                )
                                .await;
                        }
                    }
                }
            }

            if !deleted_ids.is_empty() {
                self.state
                    .db
                    .mark_files_deleted_batch(src, &deleted_ids)
                    .await?;
                self.state
                    .emit_progress_throttled(src, JobState::Deleting, last_deleted_name, || {
                        format!(
                            "[{}] 원격 휴지통 이동 진행 중... ({}건 완료 / 대상 {}건)",
                            src, deleted_total, eligible_total
                        )
                    })
                    .await;
            }
        }

        let stats = self.state.db.get_stats(src).await?;
        self.state
            .finish_job(
                src,
                format!(
                    "[{}] 원격 휴지통 이동 완료 — 이번 실행 {}건 삭제 (실패 {}건, 보류 {}건 / 누적 삭제: {}건)",
                    src, deleted_total, delete_failed_total, held_total, stats.deleted_files
                ),
            )
            .await;
        Ok(stats)
    }
}

pub fn spawn_auto_sync_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let interval_mins = state.effective_config().await.sync_interval_minutes;
            if interval_mins == 0 {
                state.scheduler_notify.notified().await;
                continue;
            }

            tokio::select! {
                _ = state.scheduler_notify.notified() => {
                    continue;
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(interval_mins * 60)) => {}
            }

            let current_cfg = state.effective_config().await;
            if current_cfg.sync_interval_minutes == 0 || !current_cfg.summary().immich_configured {
                continue;
            }
            let readiness = state.readiness_summary().await;
            let sources: Vec<String> = if !readiness.verified_sources.is_empty() {
                readiness.verified_sources
            } else {
                current_cfg
                    .configured_sources()
                    .into_iter()
                    .map(|s| s.as_str().to_string())
                    .collect()
            }
            .into_iter()
            .filter(|s| s != SourceType::Takeout.as_str())
            .collect();
            if sources.is_empty() {
                continue;
            }

            for src_key in &sources {
                let src_key = src_key.as_str();
                {
                    let mut js = state.job_state.write().await;
                    if *js != JobState::Idle || state.trash_action_active.load(Ordering::SeqCst) {
                        break;
                    }
                    *js = JobState::Scanning;
                }

                let run_guard = state
                    .start_job_run("scheduler", "auto", src_key, false)
                    .await;

                state
                    .emit_event(
                        src_key,
                        JobState::Scanning,
                        None,
                        format!(
                            "[자동 스케줄러] {}분 주기 증분 스캔 & 동기화를 시작합니다. (원격 삭제 제외)",
                            current_cfg.sync_interval_minutes
                        ),
                    )
                    .await;

                match SyncPipeline::from_config(state.clone(), current_cfg.clone(), src_key) {
                    Ok(pipeline) => match pipeline.run_auto().await {
                        Ok(_) => {
                            run_guard.finish(true, None, None).await;
                        }
                        Err(err) => {
                            let msg = format!("[자동 스케줄러] 작업 중 오류 발생: {}", err);
                            state.finish_job_error(src_key, msg.clone()).await;
                            run_guard.finish(false, None, Some(msg)).await;
                        }
                    },
                    Err(err) => {
                        let msg = format!("[자동 스케줄러] 초기화 실패: {}", err);
                        state.finish_job_error(src_key, msg.clone()).await;
                        run_guard.finish(false, None, Some(msg)).await;
                    }
                }

                if state.is_stopping() {
                    state.stop_flag.store(false, Ordering::SeqCst);
                    break;
                }
            }
        }
    });
}
