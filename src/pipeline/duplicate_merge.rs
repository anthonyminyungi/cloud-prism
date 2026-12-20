use crate::config::AppConfig;
use crate::duplicate_merge::{
    load_duplicate_merge_report, save_duplicate_merge_report, stack_verified_duplicate_group,
    DuplicateMergeAssetSummary, DuplicateMergeGroupEntry, DuplicateMergeLoserEntry,
    DuplicateMergeReport, DuplicateMergeResolution, DuplicateMergeSummary, DuplicateMergeVerdict,
    DUPLICATE_MERGE_POLICY_VERSION,
};
use crate::immich_db::{ImmichDbClient, ImmichDbRenameError, ImmichFilenameUpdater};
use crate::limiter::RateLimiter;
use crate::state::{AppState, JobState};
use crate::targets::immich::{
    asset_capture_iso, asset_exif_capture_iso, asset_stack_id,
    build_duplicate_merge_plan_with_winner, decode_immich_checksum_to_hex,
    evaluate_duplicate_group, has_camera_exif, normalized_asset_media_kind,
    parse_immich_duration_secs, DuplicateGroupEvaluation, DuplicateMergePlan,
    ImmichDuplicateAssetDto, ImmichDuplicateGroupDto, ImmichTarget, IMMICH_SYNC_DEVICE_ID,
};
use crate::visual::{
    decode_high_res_image_signature, decode_image_signature,
    detect_burst_metadata_mismatch_with_exif, evaluate_stack_sequence_candidate,
    find_longest_stackable_subrun, is_same_unique_asset_stem_pair,
    verify_ultra_strict_burst_override, verify_visual_duplicate_pair_with_same_stem,
    verify_visual_duplicate_video_pair, BurstFrameInput, HighResPreviewOutcome, ImageSignature,
    StackCandidateKind, VisualSimilarity,
};
use anyhow::{anyhow, Result};
use futures::stream::{self, StreamExt};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const DUP_MERGE_VERIFY_CHUNK_SIZE: usize = 8;
const DUP_MERGE_VERIFY_CONCURRENCY: usize = 4;
const DUP_MERGE_HIRES_RETRY_DELAY_MS: u64 = 500;

/// Per-asset 2nd-pass high-res (`size=preview`) signature, fetched once per chunk and shared by
/// every pair that needs it (a winner is no longer re-downloaded for each of its losers).
enum HiresSig {
    Ready(ImageSignature),
    Unavailable,
    Error(String),
}

/// Fetches and decodes one asset's high-res preview, retrying once on transient
/// server/network/decode errors. HTTP 404/400/422 (`Ok(None)`) is a genuine unavailability.
async fn fetch_hires_signature(immich_target: &ImmichTarget, asset_id: &str) -> HiresSig {
    let mut last = HiresSig::Error(String::new());
    for attempt in 0..2 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(
                DUP_MERGE_HIRES_RETRY_DELAY_MS,
            ))
            .await;
        }
        last = match immich_target.fetch_preview_bytes(asset_id).await {
            Ok(None) => return HiresSig::Unavailable,
            Ok(Some((bytes, _))) => {
                match tokio::task::spawn_blocking(move || decode_high_res_image_signature(&bytes))
                    .await
                {
                    Ok(Some(sig)) => return HiresSig::Ready(sig),
                    _ => HiresSig::Error(
                        "고해상도 프리뷰 이미지 디코딩 실패(Fail-Closed)".to_string(),
                    ),
                }
            }
            Err(err) => HiresSig::Error(format!("고해상도 프리뷰 조회 오류(Fail-Closed): {}", err)),
        };
    }
    last
}

/// Resolves the 2nd-pass outcome for a pair from chunk signatures that are already high-res, or
/// from the per-chunk high-res cache. A missing cache entry fails closed as a transient error.
fn resolve_hires_outcome(
    winner_id: &str,
    loser_id: &str,
    same_unique_stem: bool,
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_cache: &HashMap<String, HiresSig>,
) -> HighResPreviewOutcome {
    fn lookup<'a>(
        id: &str,
        chunk_sigs: &'a HashMap<String, (Option<ImageSignature>, bool, bool)>,
        hires_cache: &'a HashMap<String, HiresSig>,
    ) -> std::result::Result<&'a ImageSignature, HighResPreviewOutcome> {
        if let Some((Some(sig), true, _)) = chunk_sigs.get(id) {
            return Ok(sig);
        }
        match hires_cache.get(id) {
            Some(HiresSig::Ready(sig)) => Ok(sig),
            Some(HiresSig::Unavailable) => Err(HighResPreviewOutcome::PreviewUnavailable),
            Some(HiresSig::Error(msg)) => Err(HighResPreviewOutcome::TransientError(msg.clone())),
            None => Err(HighResPreviewOutcome::TransientError(
                "고해상도 프리뷰 미조회(Fail-Closed)".to_string(),
            )),
        }
    }
    let hi_w = match lookup(winner_id, chunk_sigs, hires_cache) {
        Ok(sig) => sig,
        Err(outcome) => return outcome,
    };
    let hi_l = match lookup(loser_id, chunk_sigs, hires_cache) {
        Ok(sig) => sig,
        Err(outcome) => return outcome,
    };
    match verify_visual_duplicate_pair_with_same_stem(hi_w, hi_l, same_unique_stem) {
        Ok(sim) => HighResPreviewOutcome::Passed(sim),
        Err((sim, reason)) => HighResPreviewOutcome::Rejected(sim, reason),
    }
}

/// Asset IDs whose high-res preview the 2nd pass will need in this chunk: image pairs that pass
/// the 1st-pass thumbnail check but were not both already inspected at high resolution.
fn plan_hires_prefetch(
    chunk: &[Box<DuplicateMergePlan>],
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let sig_of = |id: &str| chunk_sigs.get(id).map(|(s, hi, un)| (s.as_ref(), *hi, *un));
    for p in chunk {
        if p.winner.is_offline || normalized_asset_media_kind(&p.winner) != "IMAGE" {
            continue;
        }
        let Some((Some(w_sig), w_hi, w_un)) = sig_of(&p.winner.id) else {
            continue;
        };
        for loser in &p.losers {
            if normalized_asset_media_kind(loser) != "IMAGE" || asset_stack_id(loser).is_some() {
                continue;
            }
            let Some((Some(l_sig), l_hi, l_un)) = sig_of(&loser.id) else {
                continue;
            };
            let same_stem = is_same_unique_asset_stem_pair(
                &p.winner.original_file_name,
                &loser.original_file_name,
            );
            if (w_hi && l_hi)
                || w_un
                || l_un
                || verify_visual_duplicate_pair_with_same_stem(w_sig, l_sig, same_stem).is_err()
            {
                continue;
            }
            for (id, already_hi) in [(&p.winner.id, w_hi), (&loser.id, l_hi)] {
                if !already_hi && seen.insert(id.clone()) {
                    ids.push(id.clone());
                }
            }
        }
    }
    ids
}

/// Stable fingerprint of a duplicate group's composition (winner + every asset's identity, content
/// checksum, and state). Any asset change, addition, removal, or winner flip changes the value.
fn duplicate_plan_fingerprint(plan: &DuplicateMergePlan) -> String {
    let mut assets: Vec<&ImmichDuplicateAssetDto> = std::iter::once(&plan.winner)
        .chain(plan.losers.iter())
        .collect();
    assets.sort_by(|a, b| a.id.cmp(&b.id));
    let mut parts: Vec<String> = Vec::with_capacity(assets.len() + 1);
    parts.push(format!("w={}", plan.winner.id.trim()));
    for a in assets {
        parts.push(format!(
            "{}|{}|{}|{}|{}|{}|{}",
            a.id.trim(),
            a.checksum.as_deref().unwrap_or(""),
            a.is_offline,
            asset_stack_id(a).unwrap_or(""),
            normalized_asset_media_kind(a),
            a.file_modified_at.as_deref().unwrap_or(""),
            a.original_file_name.trim()
        ));
    }
    parts.join(";")
}

fn should_prefer_preview_for_asset(asset: &ImmichDuplicateAssetDto) -> bool {
    if normalized_asset_media_kind(asset) != "IMAGE" {
        return false;
    }
    let ext = Path::new(asset.original_file_name.trim())
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    if ext == "png" {
        return true;
    }
    if let Some(exif) = asset.exif_info.as_ref() {
        if let (Some(w), Some(h)) = (exif.exif_image_width, exif.exif_image_height) {
            if w > 0 && h > 0 {
                let ar = (w as f64) / (h as f64);
                if !(0.65..=1.54).contains(&ar) {
                    return true;
                }
            }
        }
    }
    false
}

/// Returns `(signature, used_high_res_preview, preview_unavailable)` so 2nd-pass preview checks
/// neither re-fetch already-known 404 previews nor misreport failed decodes as high-res passes.
async fn fetch_asset_signature_for_merge(
    immich_target: &ImmichTarget,
    asset_id: &str,
    prefer_preview: bool,
) -> (Option<ImageSignature>, bool, bool) {
    let (bytes_opt, used_preview, preview_unavailable) = if prefer_preview {
        match immich_target.fetch_preview_bytes(asset_id).await {
            Ok(Some((bytes, _))) => (Some(bytes), true, false),
            Ok(None) => (
                immich_target
                    .fetch_thumbnail_bytes(asset_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|(b, _)| b),
                false,
                true,
            ),
            Err(_) => (
                immich_target
                    .fetch_thumbnail_bytes(asset_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|(b, _)| b),
                false,
                false,
            ),
        }
    } else {
        (
            immich_target
                .fetch_thumbnail_bytes(asset_id)
                .await
                .ok()
                .flatten()
                .map(|(b, _)| b),
            false,
            false,
        )
    };

    let Some(bytes) = bytes_opt else {
        return (None, false, preview_unavailable);
    };
    let sig = tokio::task::spawn_blocking(move || {
        if used_preview {
            decode_high_res_image_signature(&bytes)
        } else {
            decode_image_signature(&bytes)
        }
    })
    .await
    .ok()
    .flatten();
    let used_hires = sig.is_some() && used_preview;
    (sig, used_hires, preview_unavailable)
}

fn build_absorbed_summary(
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    db_rename_enabled: bool,
) -> String {
    let mut absorbed_parts: Vec<String> = Vec::new();
    if let Some(ref dt) = plan.metadata_update.date_time_original {
        absorbed_parts.push(format!("촬영일={}", &dt[..dt.len().min(19)]));
    }
    if let Some(ref tz) = plan.metadata_update.time_zone {
        absorbed_parts.push(format!("시간대={}", tz));
    }
    if !albums_to_join.is_empty() {
        let names: Vec<&str> = albums_to_join.iter().map(|(_, n)| n.as_str()).collect();
        absorbed_parts.push(format!(
            "앨범 {}개({})",
            albums_to_join.len(),
            names.join(", ")
        ));
    }
    if !plan.tag_ids_to_add.is_empty() {
        absorbed_parts.push(format!("태그 {}개", plan.tag_ids_to_add.len()));
    }
    if plan.metadata_update.latitude.is_some() && plan.metadata_update.longitude.is_some() {
        absorbed_parts.push("GPS 좌표".to_string());
    }
    if plan.metadata_update.is_favorite == Some(true) {
        absorbed_parts.push("즐겨찾기".to_string());
    }
    if plan.metadata_update.description.is_some() {
        absorbed_parts.push("설명".to_string());
    }
    if plan.metadata_update.rating.is_some() {
        absorbed_parts.push("별점".to_string());
    }
    if plan.merged_live_photo_video_id.is_some() {
        absorbed_parts.push("라이브포토 영상".to_string());
    }
    if db_rename_enabled {
        if let Some(ref name) = plan.merged_original_file_name {
            absorbed_parts.push(format!("파일명(비공식 DB)={}", name));
        }
    }

    if absorbed_parts.is_empty() {
        "Winner에 이미 모든 최신/최적 메타데이터 보유".to_string()
    } else {
        format!("흡수 병합: {}", absorbed_parts.join(", "))
    }
}

#[derive(Debug)]
pub enum DuplicateMergeExecutionError {
    GroupHeld(anyhow::Error),
    DbInfrastructure(String),
}

impl std::fmt::Display for DuplicateMergeExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GroupHeld(err) => write!(f, "{}", err),
            Self::DbInfrastructure(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for DuplicateMergeExecutionError {}

pub(crate) async fn preflight_immich_db_client(
    state: &Arc<AppState>,
    config: &AppConfig,
    immich_target: &ImmichTarget,
) -> Result<Option<ImmichDbClient>> {
    if !config.enable_immich_db_rename {
        return Ok(None);
    }
    match ImmichDbClient::connect_and_verify(
        &config.immich_db_url,
        Some(immich_target),
        config.immich_filename_rollback_path(),
    )
    .await
    {
        Ok((client, msg)) => {
            state.record_connection_result("immich_db", true, msg).await;
            Ok(Some(client))
        }
        Err(err) => {
            let err_msg = err.to_string();
            state
                .record_connection_result("immich_db", false, err_msg.clone())
                .await;
            Err(anyhow!(
                "비공식 Immich DB 사전 검증(Preflight) 실패: {}",
                err_msg
            ))
        }
    }
}

pub async fn execute_duplicate_merge_plan_with_updater(
    state: &Arc<AppState>,
    immich_target: &ImmichTarget,
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    mode_tag: &str,
    job_state: JobState,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> std::result::Result<Option<String>, DuplicateMergeExecutionError> {
    if plan.metadata_update.has_updates() {
        immich_target
            .update_asset_metadata(&plan.metadata_update)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "메타데이터 병합 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    if let Some(ref vid_id) = plan.merged_live_photo_video_id {
        immich_target
            .link_live_photo_video(&plan.winner.id, vid_id)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "라이브포토 영상 연결 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    for (album_id, album_name) in albums_to_join {
        if let Err(err) = immich_target
            .add_assets_to_album(album_id, std::slice::from_ref(&plan.winner.id))
            .await
        {
            let err_str = err.to_string();
            if err_str.contains("HTTP 403") {
                return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "공유 앨범('{}') 쓰기 권한 부족(HTTP 403)으로 삭제 보류: {}",
                    album_name,
                    err_str
                )));
            }
            return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                "앨범('{}') 편입 실패로 삭제 보류: {}",
                album_name,
                err_str
            )));
        }
    }

    for tag_id in &plan.tag_ids_to_add {
        immich_target
            .add_assets_to_tag(tag_id, std::slice::from_ref(&plan.winner.id))
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "태그 편입 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    let mut applied_new_name: Option<String> = None;
    if let (Some(updater), Some(ref new_name)) = (filename_updater, &plan.merged_original_file_name)
    {
        match updater
            .rename_asset_original_file_name(
                &plan.duplicate_id,
                &plan.winner.id,
                &plan.winner.original_file_name,
                new_name,
            )
            .await
        {
            Ok(()) => {
                applied_new_name = Some(new_name.clone());
            }
            Err(ImmichDbRenameError::RowMismatch {
                asset_id,
                expected_db_value,
            }) => {
                return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "Immich DB 파일명 불일치(asset={}, expected='{}')로 패자 삭제 보류(Fail-Closed)",
                    asset_id,
                    expected_db_value
                )));
            }
            Err(ImmichDbRenameError::Infrastructure(msg)) => {
                return Err(DuplicateMergeExecutionError::DbInfrastructure(msg));
            }
        }
    }

    for loser_id in &plan.loser_ids_to_unlink_live_video {
        immich_target
            .unlink_live_photo_video(loser_id)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "중복본 라이브포토 연결 해제 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    immich_target
        .trash_assets(&plan.loser_ids)
        .await
        .map_err(|err| {
            DuplicateMergeExecutionError::GroupHeld(anyhow!("중복본 휴지통 이동 실패: {}", err))
        })?;

    // Only match local DB `resource_id` against `device_asset_id` when the asset was uploaded
    // by this sync engine (or when `device_id` is omitted in older/mock responses).
    let loser_device_ids: Vec<String> = plan
        .losers
        .iter()
        .filter(|l| {
            l.device_id
                .as_deref()
                .map(|d| d.trim().is_empty() || d.trim() == IMMICH_SYNC_DEVICE_ID)
                .unwrap_or(true)
        })
        .filter_map(|l| l.device_asset_id.clone())
        .collect();
    let loser_sha1_hashes: Vec<String> = plan
        .losers
        .iter()
        .filter_map(|l| decode_immich_checksum_to_hex(l.checksum.as_deref()))
        .collect();
    let winner_sha1_hex = decode_immich_checksum_to_hex(plan.winner.checksum.as_deref());
    if let Err(err) = state
        .db
        .remap_merged_immich_assets_with_hashes(
            &plan.loser_ids,
            &loser_device_ids,
            &loser_sha1_hashes,
            &plan.winner.id,
            winner_sha1_hex.as_deref(),
        )
        .await
    {
        state
            .emit_warn(
                "repair",
                job_state,
                Some(plan.winner.original_file_name.clone()),
                format!(
                    "[{}] 로컬 DB 매핑 갱신 경고 ({}): {}",
                    mode_tag, plan.winner.original_file_name, err
                ),
            )
            .await;
    }

    Ok(applied_new_name)
}

pub async fn execute_duplicate_merge_plan(
    state: &Arc<AppState>,
    immich_target: &ImmichTarget,
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    mode_tag: &str,
    job_state: JobState,
) -> Result<()> {
    execute_duplicate_merge_plan_with_updater(
        state,
        immich_target,
        plan,
        albums_to_join,
        mode_tag,
        job_state,
        None,
    )
    .await
    .map(|_| ())
    .map_err(|err| match err {
        DuplicateMergeExecutionError::GroupHeld(e) => e,
        DuplicateMergeExecutionError::DbInfrastructure(msg) => anyhow!(msg),
    })
}

fn loser_entry_from_sim(
    loser: &ImmichDuplicateAssetDto,
    verified: bool,
    sim: Option<VisualSimilarity>,
    reason: String,
) -> DuplicateMergeLoserEntry {
    DuplicateMergeLoserEntry {
        asset: DuplicateMergeAssetSummary::from_dto(loser),
        verified,
        trashed: false,
        dhash_distance: sim.map(|s| s.dhash_distance),
        similarity_score: sim.map(|s| s.rgb_correlation.clamp(0.0, 1.0)),
        chroma_mae: sim.map(|s| s.chroma_mae),
        max_patch_chroma_mae: sim.map(|s| s.max_patch_chroma_mae),
        max_patch_mae: sim.map(|s| s.max_patch_mae),
        p98_luma_diff: sim.map(|s| s.p98_luma_diff),
        aspect_ratio_diff: sim.map(|s| s.aspect_ratio_diff),
        reason,
    }
}

pub async fn run_merge_immich_duplicates(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
) -> Result<u64> {
    run_merge_immich_duplicates_with_limit(state, config, dry_run, None).await
}

fn build_merge_immich_target(
    state: &Arc<AppState>,
    config: &AppConfig,
) -> Result<Arc<ImmichTarget>> {
    if config.immich_url.trim().is_empty() || config.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
        ));
    }

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    Ok(Arc::new(ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter,
    )))
}

async fn persist_duplicate_merge_report(
    state: &Arc<AppState>,
    config: &AppConfig,
    mode_tag: &str,
    dry_run: bool,
    mut report_entries: Vec<DuplicateMergeGroupEntry>,
) {
    // Order held-back and partial-hold groups first so reviewers see exceptions immediately
    report_entries.sort_by_key(|e| match e.verdict {
        DuplicateMergeVerdict::HeldBack => 0u8,
        DuplicateMergeVerdict::PartialHold => 1u8,
        DuplicateMergeVerdict::ReadyToMerge => 2u8,
    });

    let mut report = DuplicateMergeReport {
        generated_at: chrono::Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        dry_run,
        policy_version: DUPLICATE_MERGE_POLICY_VERSION,
        summary: DuplicateMergeSummary::default(),
        entries: report_entries,
    };
    report.recompute_summary();
    if let Err(err) = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &report) {
        state
            .emit_warn(
                "repair",
                JobState::Syncing,
                None,
                format!("[{}] 비교 리포트 저장 경고: {}", mode_tag, err),
            )
            .await;
    }
    *state.duplicate_merge_report.write().await = Some(report);
}

pub async fn run_merge_immich_duplicates_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;
    let preflight_client = preflight_immich_db_client(&state, &config, &immich_target).await?;
    let db_client = if dry_run {
        if let Some(client) = preflight_client {
            client.close().await;
        }
        None
    } else {
        preflight_client
    };

    let result = run_merge_immich_duplicates_core(
        state,
        config,
        immich_target,
        dry_run,
        limit,
        db_client.as_ref().map(|c| c as &dyn ImmichFilenameUpdater),
        true,
    )
    .await;
    if let Some(client) = db_client {
        client.close().await;
    }
    result
}

pub async fn run_merge_immich_duplicates_with_updater(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;
    let updater = if dry_run { None } else { filename_updater };
    run_merge_immich_duplicates_core(state, config, immich_target, dry_run, limit, updater, true)
        .await
}

/// Outcome of classifying a held image group as a non-destructive stack candidate.
#[derive(Debug, Default)]
struct StackClassification {
    burst: bool,
    similar_scene: bool,
    reason: Option<String>,
    reject_reason: Option<String>,
    partial_stack_hint: Option<String>,
}

impl StackClassification {
    fn rejected(reason: impl Into<String>) -> Self {
        Self {
            reject_reason: Some(reason.into()),
            ..Self::default()
        }
    }

    fn apply_to(self, entry: &mut DuplicateMergeGroupEntry) {
        entry.burst_candidate = self.burst;
        entry.similar_scene_candidate = self.similar_scene;
        entry.burst_reason = self.reason;
        entry.stack_reject_reason = self.reject_reason;
        entry.partial_stack_hint = self.partial_stack_hint;
    }
}

/// Stacking is reversible, so unlike merge it does not fail closed on missing/erroring high-res
/// previews: pairs without a high-res similarity are evaluated on the chunk (thumbnail) signatures.
fn classify_group_stack_candidate(
    winner: &ImmichDuplicateAssetDto,
    remaining_losers: &[&ImmichDuplicateAssetDto],
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_pair_sims: &HashMap<(String, String), VisualSimilarity>,
) -> StackClassification {
    if remaining_losers.is_empty() {
        return StackClassification::default();
    }

    struct BurstFrameRecord<'a> {
        asset: &'a ImmichDuplicateAssetDto,
        exif_iso: Option<String>,
        fallback_iso: Option<String>,
        has_camera_exif: bool,
        sig: &'a ImageSignature,
    }

    // Ineligible assets block the whole-group candidate but are only excluded (not fatal) for
    // the diagnostic partial-stack hint.
    let total_frames = 1 + remaining_losers.len();
    let mut ineligible_reason: Option<String> = None;
    let mut frame_records: Vec<BurstFrameRecord<'_>> = Vec::with_capacity(total_frames);
    for (idx, asset) in std::iter::once(winner)
        .chain(remaining_losers.iter().copied())
        .enumerate()
    {
        let role = if idx == 0 { "대표 자산" } else { "자산" };
        let blocked = if asset.is_offline {
            Some("오프라인(손상)")
        } else if normalized_asset_media_kind(asset) != "IMAGE" {
            Some("이미지가 아님")
        } else if asset_stack_id(asset).is_some() {
            Some("기존 Immich 스택 소속")
        } else {
            None
        };
        let sig = chunk_sigs.get(&asset.id).and_then(|(s, _, _)| s.as_ref());
        let blocked = blocked.or(if sig.is_none() {
            Some("썸네일 없음")
        } else {
            None
        });
        match (blocked, sig) {
            (None, Some(sig)) => frame_records.push(BurstFrameRecord {
                asset,
                exif_iso: asset_exif_capture_iso(asset),
                fallback_iso: asset_capture_iso(asset),
                has_camera_exif: has_camera_exif(asset),
                sig,
            }),
            (blocked, _) => {
                if ineligible_reason.is_none() {
                    ineligible_reason = Some(format!(
                        "{} {} ({})",
                        role,
                        blocked.unwrap_or("썸네일 없음"),
                        asset.original_file_name
                    ));
                }
            }
        }
    }

    let frames: Vec<BurstFrameInput<'_>> = frame_records
        .iter()
        .map(|rec| BurstFrameInput {
            asset_id: &rec.asset.id,
            file_name: &rec.asset.original_file_name,
            exif_capture_iso: rec.exif_iso.as_deref(),
            fallback_capture_iso: rec.fallback_iso.as_deref(),
            has_camera_exif: rec.has_camera_exif,
            sig: rec.sig,
        })
        .collect();

    let whole_group = match ineligible_reason {
        Some(reason) => Err(reason),
        None => evaluate_stack_sequence_candidate(&frames, hires_pair_sims),
    };
    match whole_group {
        Ok((kind, reason)) => StackClassification {
            burst: kind == StackCandidateKind::Burst,
            similar_scene: kind == StackCandidateKind::SimilarScene,
            reason: Some(reason),
            ..StackClassification::default()
        },
        Err(reject) => {
            let mut out = StackClassification::rejected(reject);
            if total_frames >= 3 {
                out.partial_stack_hint =
                    find_longest_stackable_subrun(&frames, hires_pair_sims, total_frames).map(
                        |hint| {
                            format!(
                                "부분 스택 가능 {}/{}장 ({}): {}",
                                hint.frame_count,
                                hint.total_frames,
                                match hint.kind {
                                    StackCandidateKind::Burst => "연사",
                                    StackCandidateKind::SimilarScene => "유사 장면",
                                },
                                hint.file_names.join(", ")
                            )
                        },
                    );
            }
            out
        }
    }
}

async fn run_merge_immich_duplicates_core(
    state: Arc<AppState>,
    config: AppConfig,
    immich_target: Arc<ImmichTarget>,
    dry_run: bool,
    limit: Option<u64>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
    finish_job_on_return: bool,
) -> Result<u64> {
    let groups = immich_target.get_duplicates().await?;
    let mut plans: Vec<Box<DuplicateMergePlan>> = groups
        .into_iter()
        .filter_map(|g| match evaluate_duplicate_group(&g) {
            DuplicateGroupEvaluation::Merge(p) => Some(p),
            DuplicateGroupEvaluation::SkippedInsufficientAssets => None,
        })
        .collect();

    if plans.is_empty() {
        let empty_report = DuplicateMergeReport {
            generated_at: chrono::Utc::now().to_rfc3339(),
            immich_url: config.immich_url.clone(),
            dry_run,
            policy_version: DUPLICATE_MERGE_POLICY_VERSION,
            summary: DuplicateMergeSummary::default(),
            entries: Vec::new(),
        };
        let _ = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &empty_report);
        *state.duplicate_merge_report.write().await = Some(empty_report);
        if finish_job_on_return {
            state
                .finish_job(
                    "repair",
                    "[중복 스마트 병합] Immich에서 감지된 중복 사진 그룹이 없습니다.",
                )
                .await;
        }
        return Ok(0);
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        plans.truncate(n as usize);
    }

    let mode_tag = if dry_run {
        "중복 스마트 병합 Dry-Run"
    } else {
        "중복 스마트 병합"
    };

    state
        .begin_phase("repair", JobState::Syncing, plans.len() as u64)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[{}] Immich 중복 그룹 {}건 분석 및 선택적 메타데이터 병합을 시작합니다.",
                mode_tag,
                plans.len()
            ),
        )
        .await;

    // Execution reuses deterministic holds / stack candidates from the latest same-policy report
    // when the group's composition fingerprint is unchanged, skipping thumbnail and high-res
    // re-verification. Ready/partial-hold groups are always re-verified before any trash move.
    let mut carried_entries: Vec<DuplicateMergeGroupEntry> = Vec::new();
    if !dry_run {
        let prior = {
            let in_mem = state.duplicate_merge_report.read().await.clone();
            in_mem.or_else(|| load_duplicate_merge_report(&config.duplicate_merge_report_path()))
        };
        let carry_map: HashMap<String, DuplicateMergeGroupEntry> = prior
            .filter(|r| {
                r.policy_version == DUPLICATE_MERGE_POLICY_VERSION
                    && normalize_immich_url_key(&r.immich_url)
                        == normalize_immich_url_key(&config.immich_url)
            })
            .map(|r| {
                r.entries
                    .into_iter()
                    .filter(|e| {
                        e.verdict == DuplicateMergeVerdict::HeldBack
                            && e.resolution == DuplicateMergeResolution::Pending
                            && e.fingerprint.is_some()
                    })
                    .map(|e| (e.duplicate_id.trim().to_string(), e))
                    .collect()
            })
            .unwrap_or_default();
        if !carry_map.is_empty() {
            plans.retain(|p| {
                let Some(prev) = carry_map.get(p.duplicate_id.trim()) else {
                    return true;
                };
                if prev.fingerprint.as_deref() != Some(duplicate_plan_fingerprint(p).as_str()) {
                    return true;
                }
                carried_entries.push(prev.clone());
                false
            });
        }
        if !carried_entries.is_empty() {
            state
                .processed_files
                .fetch_add(carried_entries.len() as u64, Ordering::SeqCst);
            state
                .emit_event(
                    "repair",
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 구성이 변하지 않은 보류·스택 후보 {}그룹은 직전 리포트 판정을 이월하고, 나머지 {}그룹만 검증합니다.",
                        mode_tag,
                        carried_entries.len(),
                        plans.len()
                    ),
                )
                .await;
        }
    }

    let all_albums = if plans.is_empty() {
        Vec::new()
    } else {
        immich_target.list_all_albums().await?
    };
    let has_non_empty_albums = !all_albums.is_empty();
    let mut album_map: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let mut albums_preloaded = !has_non_empty_albums;

    if has_non_empty_albums {
        let populated: Vec<(String, String)> = all_albums
            .iter()
            .filter(|a| a.asset_count > 0 && !a.id.trim().is_empty())
            .map(|a| (a.id.clone(), a.album_name.clone()))
            .collect();
        let fetched: Vec<Result<(String, String, Vec<_>)>> = stream::iter(populated)
            .map(|(aid, aname)| {
                let target = Arc::clone(&immich_target);
                async move {
                    let assets = target.get_album_assets(&aid).await?;
                    Ok((aid, aname, assets))
                }
            })
            .buffer_unordered(4)
            .collect()
            .await;

        let mut all_ok = true;
        for item in fetched {
            match item {
                Ok((aid, aname, assets)) => {
                    for asset in assets {
                        if !asset.id.is_empty() {
                            album_map
                                .entry(asset.id)
                                .or_default()
                                .push((aid.clone(), aname.clone()));
                        }
                    }
                }
                Err(_) => {
                    all_ok = false;
                    break;
                }
            }
        }
        albums_preloaded = all_ok;
    }

    let total_plans = (plans.len() + carried_entries.len()) as u64;
    let mut merged_groups = 0u64;
    let mut trashed_assets = 0u64;
    let mut skipped_visual_groups = carried_entries.len() as u64;
    let mut skipped_visual_losers: u64 =
        carried_entries.iter().map(|e| e.losers.len() as u64).sum();
    let mut report_entries: Vec<DuplicateMergeGroupEntry> =
        Vec::with_capacity(plans.len() + carried_entries.len());
    report_entries.append(&mut carried_entries);

    // Process in bounded chunks so decoded image signatures (~22 KB each) are dropped immediately
    // after each chunk instead of accumulating in RAM across thousands of duplicate groups.
    let mut remaining_plans = plans.into_iter();
    loop {
        if state.is_stopping() {
            break;
        }
        let chunk: Vec<Box<DuplicateMergePlan>> = remaining_plans
            .by_ref()
            .take(DUP_MERGE_VERIFY_CHUNK_SIZE)
            .collect();
        if chunk.is_empty() {
            break;
        }

        // Prefetch & decode thumbnails/previews concurrently for this chunk only (skip offline winners)
        let mut fetch_targets: Vec<(String, bool)> = Vec::new();
        let mut seen_fetch_ids: HashSet<String> = HashSet::new();
        for p in &chunk {
            if p.winner.is_offline {
                continue;
            }
            let winner_kind = normalized_asset_media_kind(&p.winner);
            let group_prefers_preview = winner_kind == "IMAGE"
                && (should_prefer_preview_for_asset(&p.winner)
                    || p.losers.iter().any(should_prefer_preview_for_asset));
            if seen_fetch_ids.insert(p.winner.id.clone()) {
                fetch_targets.push((p.winner.id.clone(), group_prefers_preview));
            }
            for loser in &p.losers {
                if seen_fetch_ids.insert(loser.id.clone()) {
                    fetch_targets.push((loser.id.clone(), group_prefers_preview));
                }
            }
        }

        let chunk_sigs: HashMap<String, (Option<ImageSignature>, bool, bool)> =
            stream::iter(fetch_targets)
                .map(|(aid, prefer_preview)| {
                    let target = Arc::clone(&immich_target);
                    async move {
                        let sig =
                            fetch_asset_signature_for_merge(&target, &aid, prefer_preview).await;
                        (aid, sig)
                    }
                })
                .buffer_unordered(DUP_MERGE_VERIFY_CONCURRENCY)
                .collect()
                .await;

        // Prefetch each needed high-res preview once, concurrently, instead of downloading both
        // previews sequentially for every winner/loser pair inside the per-group loop.
        let hires_cache: HashMap<String, HiresSig> =
            stream::iter(plan_hires_prefetch(&chunk, &chunk_sigs))
                .map(|aid| {
                    let target = Arc::clone(&immich_target);
                    async move {
                        let sig = fetch_hires_signature(&target, &aid).await;
                        (aid, sig)
                    }
                })
                .buffer_unordered(DUP_MERGE_VERIFY_CONCURRENCY)
                .collect()
                .await;

        for initial_plan in chunk {
            if state.is_stopping() {
                break;
            }

            let winner_kind = normalized_asset_media_kind(&initial_plan.winner);
            let winner_stack = asset_stack_id(&initial_plan.winner);
            let winner_duration =
                parse_immich_duration_secs(initial_plan.winner.duration.as_deref());
            let winner_exif_capture_iso = asset_exif_capture_iso(&initial_plan.winner);
            let winner_has_camera_exif = has_camera_exif(&initial_plan.winner);
            let (winner_sig, winner_used_hires, winner_preview_unavail) = chunk_sigs
                .get(&initial_plan.winner.id)
                .map(|(s, hi, unavail)| (s.as_ref(), *hi, *unavail))
                .unwrap_or((None, false, false));

            let mut verified_losers: Vec<ImmichDuplicateAssetDto> =
                Vec::with_capacity(initial_plan.losers.len());
            let mut loser_reports: Vec<DuplicateMergeLoserEntry> =
                Vec::with_capacity(initial_plan.losers.len());
            let mut hold_reasons: Vec<String> = Vec::new();
            let mut hires_pair_sims: HashMap<(String, String), VisualSimilarity> = HashMap::new();
            // Holds caused by transient fetch/decode failures are never fingerprinted for reuse.
            let mut had_transient_hold = false;
            let plan_fingerprint = duplicate_plan_fingerprint(&initial_plan);

            if initial_plan.winner.is_offline {
                skipped_visual_groups += 1;
                skipped_visual_losers += initial_plan.losers.len() as u64;
                let msg = "Winner 자산이 오프라인(손상) 상태여서 자동 병합 보류".to_string();
                for loser in &initial_plan.losers {
                    loser_reports.push(loser_entry_from_sim(loser, false, None, msg.clone()));
                }
                report_entries.push(DuplicateMergeGroupEntry {
                    duplicate_id: initial_plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                    losers: loser_reports,
                    verdict: DuplicateMergeVerdict::HeldBack,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: "보류됨".to_string(),
                    reason: msg.clone(),
                    target_file_name: None,
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    fingerprint: Some(plan_fingerprint.clone()),
                });
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(initial_plan.winner.original_file_name.clone()),
                        format!(
                            "[{}] {} ({})",
                            mode_tag, msg, initial_plan.winner.original_file_name
                        ),
                    )
                    .await;
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            if winner_kind == "IMAGE" {
                let Some(w_sig) = winner_sig else {
                    skipped_visual_groups += 1;
                    skipped_visual_losers += initial_plan.losers.len() as u64;
                    let msg =
                        "Winner 썸네일 시각 검증 불가(Fail-Closed)로 자동 병합 보류".to_string();
                    for loser in &initial_plan.losers {
                        loser_reports.push(loser_entry_from_sim(loser, false, None, msg.clone()));
                    }
                    report_entries.push(DuplicateMergeGroupEntry {
                        duplicate_id: initial_plan.duplicate_id.clone(),
                        winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                        losers: loser_reports,
                        verdict: DuplicateMergeVerdict::HeldBack,
                        resolution: DuplicateMergeResolution::Pending,
                        absorbed_summary: "보류됨".to_string(),
                        reason: msg.clone(),
                        target_file_name: None,
                        renamed_from: None,
                        burst_candidate: false,
                        burst_reason: None,
                        stacked_id: None,
                        stack_dismiss_failed: false,
                        similar_scene_candidate: false,
                        stack_reject_reason: None,
                        partial_stack_hint: None,
                        fingerprint: None,
                    });
                    state
                        .emit_warn(
                            "repair",
                            JobState::Syncing,
                            Some(initial_plan.winner.original_file_name.clone()),
                            format!(
                                "[{}] {} ({})",
                                mode_tag, msg, initial_plan.winner.original_file_name
                            ),
                        )
                        .await;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                };

                for loser in &initial_plan.losers {
                    if normalized_asset_media_kind(loser) != "IMAGE" {
                        skipped_visual_losers += 1;
                        let reason = "미디어 타입 불일치로 중복 병합 보류".to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] 미디어 타입 불일치로 중복 병합 보류 ({} ↔ {})",
                                    mode_tag,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name
                                ),
                            )
                            .await;
                        continue;
                    }

                    if let Some(l_stack) = asset_stack_id(loser) {
                        skipped_visual_losers += 1;
                        let reason = if Some(l_stack) == winner_stack {
                            "동일 Immich 스택(사용자 묶음)에 소속된 자산으로 보류".to_string()
                        } else {
                            "별도 Immich 스택(Stack)에 소속된 자산으로 보류".to_string()
                        };
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(
                            loser,
                            false,
                            None,
                            reason.clone(),
                        ));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] {} ({} ↔ {})",
                                    mode_tag,
                                    reason,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name
                                ),
                            )
                            .await;
                        continue;
                    }

                    let (loser_sig, loser_used_hires, loser_preview_unavail) = chunk_sigs
                        .get(&loser.id)
                        .map(|(s, hi, unavail)| (s.as_ref(), *hi, *unavail))
                        .unwrap_or((None, false, false));

                    let loser_exif_capture_iso = asset_exif_capture_iso(loser);
                    let loser_has_camera_exif = has_camera_exif(loser);
                    let burst_reason_opt = detect_burst_metadata_mismatch_with_exif(
                        &initial_plan.winner.original_file_name,
                        winner_exif_capture_iso.as_deref(),
                        winner_has_camera_exif,
                        &loser.original_file_name,
                        loser_exif_capture_iso.as_deref(),
                        loser_has_camera_exif,
                    );

                    let same_stem = is_same_unique_asset_stem_pair(
                        &initial_plan.winner.original_file_name,
                        &loser.original_file_name,
                    );
                    match loser_sig {
                        Some(l_sig) => {
                            match verify_visual_duplicate_pair_with_same_stem(
                                w_sig, l_sig, same_stem,
                            ) {
                                Ok(sim) => {
                                    // 2nd-pass high-res preview verification when 1st pass only inspected 250px thumbnails
                                    let already_hires = winner_used_hires && loser_used_hires;
                                    let hi_outcome = if already_hires {
                                        HighResPreviewOutcome::Passed(sim)
                                    } else if winner_preview_unavail || loser_preview_unavail {
                                        HighResPreviewOutcome::PreviewUnavailable
                                    } else {
                                        resolve_hires_outcome(
                                            &initial_plan.winner.id,
                                            &loser.id,
                                            same_stem,
                                            &chunk_sigs,
                                            &hires_cache,
                                        )
                                    };

                                    match hi_outcome {
                                        HighResPreviewOutcome::Rejected(hi_sim, hi_reason) => {
                                            hires_pair_sims.insert(
                                                (initial_plan.winner.id.clone(), loser.id.clone()),
                                                hi_sim,
                                            );
                                            skipped_visual_losers += 1;
                                            let reason = match burst_reason_opt {
                                                Some(b_reason) => format!(
                                                    "{} · 고해상도 프리뷰 정밀 비교 보류: {}",
                                                    b_reason, hi_reason
                                                ),
                                                None => format!(
                                                    "고해상도 프리뷰 정밀 비교 보류: {}",
                                                    hi_reason
                                                ),
                                            };
                                            hold_reasons.push(reason.clone());
                                            loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                false,
                                                Some(hi_sim),
                                                reason.clone(),
                                            ));
                                            state
                                            .emit_warn(
                                                "repair",
                                                JobState::Syncing,
                                                Some(loser.original_file_name.clone()),
                                                format!(
                                                    "[{}] 시각·비율·텍스트 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                    mode_tag,
                                                    loser.original_file_name,
                                                    initial_plan.winner.original_file_name,
                                                    reason
                                                ),
                                            )
                                            .await;
                                        }
                                        HighResPreviewOutcome::TransientError(err_msg) => {
                                            had_transient_hold = true;
                                            skipped_visual_losers += 1;
                                            let reason = match burst_reason_opt {
                                                Some(b_reason) => {
                                                    format!("{} · {}", b_reason, err_msg)
                                                }
                                                None => err_msg,
                                            };
                                            hold_reasons.push(reason.clone());
                                            loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                false,
                                                Some(sim),
                                                reason.clone(),
                                            ));
                                            state
                                            .emit_warn(
                                                "repair",
                                                JobState::Syncing,
                                                Some(loser.original_file_name.clone()),
                                                format!(
                                                    "[{}] 고해상도 프리뷰 검증 오류로 병합 보류 ({} ↔ {}): {}",
                                                    mode_tag,
                                                    loser.original_file_name,
                                                    initial_plan.winner.original_file_name,
                                                    reason
                                                ),
                                            )
                                            .await;
                                        }
                                        HighResPreviewOutcome::Passed(hi_sim) => {
                                            hires_pair_sims.insert(
                                                (initial_plan.winner.id.clone(), loser.id.clone()),
                                                hi_sim,
                                            );
                                            if let Some(b_reason) = burst_reason_opt {
                                                match verify_ultra_strict_burst_override(&hi_sim) {
                                                    Ok(()) => {
                                                        verified_losers.push(loser.clone());
                                                        loser_reports.push(loser_entry_from_sim(
                                                        loser,
                                                        true,
                                                        Some(hi_sim),
                                                        format!(
                                                            "연사 의심 메타데이터를 고해상도 프리뷰 초고정밀 픽셀 일치로 해제·통과 (유사도 {:.1}%, dHash {}/64, 최대패치 {:.1}%, 상위2% {:.1}%)",
                                                            hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                            hi_sim.dhash_distance,
                                                            hi_sim.max_patch_mae * 100.0,
                                                            hi_sim.p98_luma_diff * 100.0
                                                        ),
                                                    ));
                                                    }
                                                    Err(strict_err) => {
                                                        skipped_visual_losers += 1;
                                                        let reason = format!(
                                                            "{} (고해상도 초고정밀 미달: {})",
                                                            b_reason, strict_err
                                                        );
                                                        hold_reasons.push(reason.clone());
                                                        loser_reports.push(loser_entry_from_sim(
                                                            loser,
                                                            false,
                                                            Some(hi_sim),
                                                            reason.clone(),
                                                        ));
                                                        state
                                                        .emit_warn(
                                                            "repair",
                                                            JobState::Syncing,
                                                            Some(loser.original_file_name.clone()),
                                                            format!(
                                                                "[{}] 연속 촬영 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                                mode_tag,
                                                                loser.original_file_name,
                                                                initial_plan.winner.original_file_name,
                                                                reason
                                                            ),
                                                        )
                                                        .await;
                                                    }
                                                }
                                            } else {
                                                verified_losers.push(loser.clone());
                                                loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                true,
                                                Some(hi_sim),
                                                format!(
                                                    "고해상도 프리뷰·비율·색감·8×8 패치 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                                    hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                    hi_sim.dhash_distance
                                                ),
                                            ));
                                            }
                                        }
                                        HighResPreviewOutcome::PreviewUnavailable => {
                                            if let Some(b_reason) = burst_reason_opt {
                                                // Fail-closed: never override burst metadata using only a
                                                // 250px thumbnail when high-res preview is unavailable.
                                                skipped_visual_losers += 1;
                                                let reason = format!(
                                                    "{} (고해상도 프리뷰 미제공으로 보류 유지)",
                                                    b_reason
                                                );
                                                hold_reasons.push(reason.clone());
                                                loser_reports.push(loser_entry_from_sim(
                                                    loser,
                                                    false,
                                                    Some(sim),
                                                    reason.clone(),
                                                ));
                                                state
                                                .emit_warn(
                                                    "repair",
                                                    JobState::Syncing,
                                                    Some(loser.original_file_name.clone()),
                                                    format!(
                                                        "[{}] 연속 촬영 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                        mode_tag,
                                                        loser.original_file_name,
                                                        initial_plan.winner.original_file_name,
                                                        reason
                                                    ),
                                                )
                                                .await;
                                            } else {
                                                verified_losers.push(loser.clone());
                                                loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                true,
                                                Some(sim),
                                                format!(
                                                    "시각·비율·색감·8×8 패치 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                                    sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                    sim.dhash_distance
                                                ),
                                            ));
                                            }
                                        }
                                    }
                                }
                                Err((sim, vis_reason)) => {
                                    skipped_visual_losers += 1;
                                    let reason = match burst_reason_opt {
                                        Some(b_reason) => format!("{} · {}", b_reason, vis_reason),
                                        None => vis_reason,
                                    };
                                    hold_reasons.push(reason.clone());
                                    loser_reports.push(loser_entry_from_sim(
                                        loser,
                                        false,
                                        Some(sim),
                                        reason.clone(),
                                    ));
                                    state
                                    .emit_warn(
                                        "repair",
                                        JobState::Syncing,
                                        Some(loser.original_file_name.clone()),
                                        format!(
                                            "[{}] 시각·비율·텍스트 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                            mode_tag,
                                            loser.original_file_name,
                                            initial_plan.winner.original_file_name,
                                            reason
                                        ),
                                    )
                                    .await;
                                }
                            }
                        }
                        None => {
                            had_transient_hold = true;
                            skipped_visual_losers += 1;
                            let reason = match burst_reason_opt {
                                Some(b_reason) => format!(
                                    "{} · 중복본 썸네일 시각 검증 불가(Fail-Closed)",
                                    b_reason
                                ),
                                None => "중복본 썸네일 시각 검증 불가(Fail-Closed)로 병합 보류"
                                    .to_string(),
                            };
                            hold_reasons.push(reason.clone());
                            loser_reports.push(loser_entry_from_sim(
                                loser,
                                false,
                                None,
                                reason.clone(),
                            ));
                            state
                                .emit_warn(
                                    "repair",
                                    JobState::Syncing,
                                    Some(loser.original_file_name.clone()),
                                    format!(
                                        "[{}] 중복본 썸네일 시각 검증 불가로 병합 보류 ({} ↔ {}): {}",
                                        mode_tag,
                                        loser.original_file_name,
                                        initial_plan.winner.original_file_name,
                                        reason
                                    ),
                                )
                                .await;
                        }
                    }
                }
            } else {
                // Non-image (VIDEO / AUDIO): Fail-closed duration + thumbnail visual guard
                for loser in &initial_plan.losers {
                    if normalized_asset_media_kind(loser) != winner_kind {
                        skipped_visual_losers += 1;
                        let reason = "미디어 타입 불일치로 중복 병합 보류".to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        continue;
                    }

                    if let Some(l_stack) = asset_stack_id(loser) {
                        skipped_visual_losers += 1;
                        let reason = if Some(l_stack) == winner_stack {
                            "동일 Immich 스택(사용자 묶음)에 소속된 자산으로 보류".to_string()
                        } else {
                            "별도 Immich 스택(Stack)에 소속된 자산으로 보류".to_string()
                        };
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        continue;
                    }

                    let loser_sig = chunk_sigs.get(&loser.id).and_then(|(s, _, _)| s.as_ref());
                    if winner_sig.is_none() || loser_sig.is_none() {
                        had_transient_hold = true;
                    }
                    let loser_duration = parse_immich_duration_secs(loser.duration.as_deref());
                    match verify_visual_duplicate_video_pair(
                        winner_sig,
                        loser_sig,
                        winner_duration,
                        loser_duration,
                    ) {
                        Ok(sim) => {
                            verified_losers.push(loser.clone());
                            loser_reports.push(loser_entry_from_sim(
                                loser,
                                true,
                                Some(sim),
                                format!(
                                    "동영상 썸네일·비율·재생시간 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                    sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                    sim.dhash_distance
                                ),
                            ));
                        }
                        Err((sim_opt, reason)) => {
                            skipped_visual_losers += 1;
                            hold_reasons.push(reason.clone());
                            loser_reports.push(loser_entry_from_sim(
                                loser,
                                false,
                                sim_opt,
                                reason.clone(),
                            ));
                            state
                                .emit_warn(
                                    "repair",
                                    JobState::Syncing,
                                    Some(loser.original_file_name.clone()),
                                    format!(
                                        "[{}] 동영상 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                        mode_tag,
                                        loser.original_file_name,
                                        initial_plan.winner.original_file_name,
                                        reason
                                    ),
                                )
                                .await;
                        }
                    }
                }
            }

            if verified_losers.is_empty() {
                skipped_visual_groups += 1;
                let classification = if winner_kind == "IMAGE" {
                    let loser_refs: Vec<&ImmichDuplicateAssetDto> =
                        initial_plan.losers.iter().collect();
                    classify_group_stack_candidate(
                        &initial_plan.winner,
                        &loser_refs,
                        &chunk_sigs,
                        &hires_pair_sims,
                    )
                } else {
                    StackClassification::default()
                };
                let summary_reason = if hold_reasons.is_empty() {
                    "시각·비율·텍스트 보호 가드로 자동 병합 보류".to_string()
                } else {
                    hold_reasons.join(" / ")
                };
                let mut entry = DuplicateMergeGroupEntry {
                    duplicate_id: initial_plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                    losers: loser_reports,
                    verdict: DuplicateMergeVerdict::HeldBack,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: "보류됨".to_string(),
                    reason: summary_reason,
                    target_file_name: None,
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    fingerprint: (!had_transient_hold).then(|| plan_fingerprint.clone()),
                };
                classification.apply_to(&mut entry);
                report_entries.push(entry);
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            let had_partial_hold = verified_losers.len() < initial_plan.losers.len();
            let remaining_held_losers: Vec<ImmichDuplicateAssetDto> = if had_partial_hold {
                let verified_ids: HashSet<&str> =
                    verified_losers.iter().map(|v| v.id.as_str()).collect();
                initial_plan
                    .losers
                    .iter()
                    .filter(|l| !verified_ids.contains(l.id.as_str()))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            let plan = if !had_partial_hold {
                initial_plan
            } else {
                // Lock the original winner while rebuilding metadata/live-photo/tag merge for verified losers only,
                // preventing effective_max_px changes from flipping the winner.
                match build_duplicate_merge_plan_with_winner(
                    initial_plan.duplicate_id.clone(),
                    initial_plan.winner.clone(),
                    verified_losers,
                ) {
                    DuplicateGroupEvaluation::Merge(rebuilt) => rebuilt,
                    DuplicateGroupEvaluation::SkippedInsufficientAssets => {
                        skipped_visual_groups += 1;
                        report_entries.push(DuplicateMergeGroupEntry {
                            duplicate_id: initial_plan.duplicate_id.clone(),
                            winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                            losers: loser_reports,
                            verdict: DuplicateMergeVerdict::HeldBack,
                            resolution: DuplicateMergeResolution::Pending,
                            absorbed_summary: "보류됨".to_string(),
                            reason: "유효 중복본 부족으로 보류".to_string(),
                            target_file_name: None,
                            renamed_from: None,
                            burst_candidate: false,
                            burst_reason: None,
                            stacked_id: None,
                            stack_dismiss_failed: false,
                            similar_scene_candidate: false,
                            stack_reject_reason: None,
                            partial_stack_hint: None,
                            fingerprint: None,
                        });
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                }
            };

            let mut albums_to_join: Vec<(String, String)> = Vec::new();
            if has_non_empty_albums && albums_preloaded {
                let mut seen_album_ids: HashSet<String> = album_map
                    .get(&plan.winner.id)
                    .into_iter()
                    .flatten()
                    .map(|(aid, _)| aid.clone())
                    .collect();
                for loser in &plan.losers {
                    if let Some(list) = album_map.get(&loser.id) {
                        for (aid, aname) in list {
                            if seen_album_ids.insert(aid.clone()) {
                                albums_to_join.push((aid.clone(), aname.clone()));
                            }
                        }
                    }
                }
            } else if has_non_empty_albums {
                let winner_albums = match immich_target.get_albums_for_asset(&plan.winner.id).await
                {
                    Ok(list) => list,
                    Err(err) => {
                        skipped_visual_groups += 1;
                        for l in &mut loser_reports {
                            l.verified = false;
                        }
                        let msg = format!("Winner 소속 앨범 조회 실패로 삭제 보류: {}", err);
                        report_entries.push(DuplicateMergeGroupEntry {
                            duplicate_id: plan.duplicate_id.clone(),
                            winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                            losers: loser_reports,
                            verdict: DuplicateMergeVerdict::HeldBack,
                            resolution: DuplicateMergeResolution::Pending,
                            absorbed_summary: "보류됨".to_string(),
                            reason: msg.clone(),
                            target_file_name: None,
                            renamed_from: None,
                            burst_candidate: false,
                            burst_reason: None,
                            stacked_id: None,
                            stack_dismiss_failed: false,
                            similar_scene_candidate: false,
                            stack_reject_reason: None,
                            partial_stack_hint: None,
                            fingerprint: None,
                        });
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(plan.winner.original_file_name.clone()),
                                format!(
                                    "[{}] {} ({})",
                                    mode_tag, msg, plan.winner.original_file_name
                                ),
                            )
                            .await;
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                };

                let mut seen_album_ids: HashSet<String> = winner_albums
                    .into_iter()
                    .map(|a| a.id.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();

                let mut album_query_err: Option<String> = None;
                for loser in &plan.losers {
                    match immich_target.get_albums_for_asset(&loser.id).await {
                        Ok(loser_albums) => {
                            for album in loser_albums {
                                let aid = album.id.trim().to_string();
                                if !aid.is_empty() && seen_album_ids.insert(aid.clone()) {
                                    albums_to_join.push((aid, album.album_name));
                                }
                            }
                        }
                        Err(err) => {
                            album_query_err = Some(format!(
                                "중복본 소속 앨범 조회 실패로 삭제 보류 ({}): {}",
                                loser.original_file_name, err
                            ));
                            break;
                        }
                    }
                }
                if let Some(err_msg) = album_query_err {
                    skipped_visual_groups += 1;
                    for l in &mut loser_reports {
                        l.verified = false;
                    }
                    report_entries.push(DuplicateMergeGroupEntry {
                        duplicate_id: plan.duplicate_id.clone(),
                        winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                        losers: loser_reports,
                        verdict: DuplicateMergeVerdict::HeldBack,
                        resolution: DuplicateMergeResolution::Pending,
                        absorbed_summary: "보류됨".to_string(),
                        reason: err_msg.clone(),
                        target_file_name: None,
                        renamed_from: None,
                        burst_candidate: false,
                        burst_reason: None,
                        stacked_id: None,
                        stack_dismiss_failed: false,
                        similar_scene_candidate: false,
                        stack_reject_reason: None,
                        partial_stack_hint: None,
                        fingerprint: None,
                    });
                    state
                        .emit_error(
                            "repair",
                            JobState::Syncing,
                            Some(plan.winner.original_file_name.clone()),
                            format!("[{}] {}", mode_tag, err_msg),
                        )
                        .await;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
            }

            let absorbed_summary =
                build_absorbed_summary(&plan, &albums_to_join, config.enable_immich_db_rename);
            let verdict = if had_partial_hold {
                DuplicateMergeVerdict::PartialHold
            } else {
                DuplicateMergeVerdict::ReadyToMerge
            };

            let winner_mb = plan
                .winner
                .exif_info
                .as_ref()
                .and_then(|e| e.file_size_in_byte)
                .unwrap_or(0) as f64
                / (1024.0 * 1024.0);
            let loser_names: Vec<&str> = plan
                .losers
                .iter()
                .map(|l| l.original_file_name.as_str())
                .collect();

            // Classify remaining held frames once; Dry-Run shows it as a predicted (post-merge)
            // candidate, execution applies it after the verified copies are trashed.
            let partial_classification = if had_partial_hold
                && winner_kind == "IMAGE"
                && !remaining_held_losers.is_empty()
            {
                let rem_refs: Vec<&ImmichDuplicateAssetDto> =
                    remaining_held_losers.iter().collect();
                classify_group_stack_candidate(
                    &plan.winner,
                    &rem_refs,
                    &chunk_sigs,
                    &hires_pair_sims,
                )
            } else {
                StackClassification::default()
            };

            if dry_run {
                merged_groups += 1;
                trashed_assets += plan.loser_ids.len() as u64;
                let entry_reason = if had_partial_hold {
                    format!(
                        "일부 중복본({})은 검증 통과, 나머지 보류: {}",
                        plan.losers.len(),
                        hold_reasons.join(" / ")
                    )
                } else {
                    format!("검증 통과 — {}건 휴지통 이동 예정", plan.loser_ids.len())
                };
                report_entries.push(DuplicateMergeGroupEntry {
                    duplicate_id: plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                    losers: loser_reports,
                    verdict,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: absorbed_summary.clone(),
                    reason: entry_reason,
                    target_file_name: if config.enable_immich_db_rename {
                        plan.merged_original_file_name.clone()
                    } else {
                        None
                    },
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    fingerprint: None,
                });
                if let Some(last) = report_entries.last_mut() {
                    partial_classification.apply_to(last);
                }
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                state
                    .emit_progress_throttled(
                        "repair",
                        JobState::Syncing,
                        Some(plan.winner.original_file_name.clone()),
                        || {
                            format!(
                                "[{}] 유지: {} ({:.2} MB) | {} | 휴지통 이동 예정: {}건 ({})",
                                mode_tag,
                                plan.winner.original_file_name,
                                winner_mb,
                                absorbed_summary,
                                plan.loser_ids.len(),
                                loser_names.join(", ")
                            )
                        },
                    )
                    .await;
                continue;
            }

            let applied_new_name = match execute_duplicate_merge_plan_with_updater(
                &state,
                &immich_target,
                &plan,
                &albums_to_join,
                mode_tag,
                JobState::Syncing,
                filename_updater,
            )
            .await
            {
                Ok(new_name) => new_name,
                Err(DuplicateMergeExecutionError::GroupHeld(err)) => {
                    skipped_visual_groups += 1;
                    for l in &mut loser_reports {
                        l.verified = false;
                    }
                    let msg = err.to_string();
                    report_entries.push(DuplicateMergeGroupEntry {
                        duplicate_id: plan.duplicate_id.clone(),
                        winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                        losers: loser_reports,
                        verdict: DuplicateMergeVerdict::HeldBack,
                        resolution: DuplicateMergeResolution::Pending,
                        absorbed_summary,
                        reason: msg.clone(),
                        target_file_name: None,
                        renamed_from: None,
                        burst_candidate: false,
                        burst_reason: None,
                        stacked_id: None,
                        stack_dismiss_failed: false,
                        similar_scene_candidate: false,
                        stack_reject_reason: None,
                        partial_stack_hint: None,
                        fingerprint: None,
                    });
                    state
                        .emit_error(
                            "repair",
                            JobState::Syncing,
                            Some(plan.winner.original_file_name.clone()),
                            format!(
                                "[{}] {} ({})",
                                mode_tag, msg, plan.winner.original_file_name
                            ),
                        )
                        .await;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                Err(DuplicateMergeExecutionError::DbInfrastructure(msg)) => {
                    state
                        .record_connection_result("immich_db", false, msg.clone())
                        .await;
                    let cb_err_msg = format!(
                        "비공식 Immich DB 연결 오류로 중복 병합을 즉시 중단했습니다(Circuit-Breaker): {}",
                        msg
                    );
                    state
                        .emit_error(
                            "repair",
                            JobState::Syncing,
                            Some(plan.winner.original_file_name.clone()),
                            format!("[{}] {}", mode_tag, cb_err_msg),
                        )
                        .await;
                    if !report_entries.is_empty() {
                        persist_duplicate_merge_report(
                            &state,
                            &config,
                            mode_tag,
                            dry_run,
                            report_entries,
                        )
                        .await;
                    }
                    return Err(anyhow!(cb_err_msg));
                }
            };

            merged_groups += 1;
            trashed_assets += plan.loser_ids.len() as u64;
            let trashed_loser_set: HashSet<&str> =
                plan.losers.iter().map(|l| l.id.as_str()).collect();
            for l in &mut loser_reports {
                if trashed_loser_set.contains(l.asset.id.as_str()) {
                    l.trashed = true;
                }
            }
            let done_reason = if had_partial_hold {
                format!(
                    "검증 통과 {}건 휴지통 이동 완료 (잔여 보류 항목 검토 필요: {})",
                    plan.loser_ids.len(),
                    hold_reasons.join(" / ")
                )
            } else {
                format!("중복 {}건 휴지통 이동 완료", plan.loser_ids.len())
            };
            let entry_resolution = if had_partial_hold {
                DuplicateMergeResolution::PartiallyMerged
            } else {
                DuplicateMergeResolution::Merged
            };
            let mut winner_summary = DuplicateMergeAssetSummary::from_dto(&plan.winner);
            let (target_file_name, renamed_from) = if let Some(ref new_name) = applied_new_name {
                let old_name = winner_summary.original_file_name.clone();
                winner_summary.original_file_name = new_name.clone();
                (Some(new_name.clone()), Some(old_name))
            } else {
                (None, None)
            };
            let winner_display_name = winner_summary.original_file_name.clone();
            let mut done_entry = DuplicateMergeGroupEntry {
                duplicate_id: plan.duplicate_id.clone(),
                winner: winner_summary,
                losers: loser_reports,
                verdict,
                resolution: entry_resolution,
                absorbed_summary: absorbed_summary.clone(),
                reason: done_reason,
                target_file_name,
                renamed_from,
                burst_candidate: false,
                burst_reason: None,
                stacked_id: None,
                stack_dismiss_failed: false,
                similar_scene_candidate: false,
                stack_reject_reason: None,
                partial_stack_hint: None,
                fingerprint: None,
            };
            partial_classification.apply_to(&mut done_entry);
            report_entries.push(done_entry);
            state.processed_files.fetch_add(1, Ordering::SeqCst);
            state
                .emit_progress_throttled(
                    "repair",
                    JobState::Syncing,
                    Some(winner_display_name.clone()),
                    || {
                        format!(
                            "[{}] 병합 완료: {} ({:.2} MB) 유지 | {} | 중복 {}건 휴지통 이동",
                            mode_tag,
                            winner_display_name,
                            winner_mb,
                            absorbed_summary,
                            plan.loser_ids.len()
                        )
                    },
                )
                .await;
        }
    }

    let stopped_early = state.is_stopping();
    let processed_count = report_entries.len() as u64;
    let burst_candidate_groups = report_entries.iter().filter(|e| e.burst_candidate).count() as u64;
    let similar_scene_groups = report_entries
        .iter()
        .filter(|e| e.similar_scene_candidate)
        .count() as u64;
    let partial_stack_possible_groups = report_entries
        .iter()
        .filter(|e| e.partial_stack_hint.is_some() && !e.is_stack_candidate())
        .count() as u64;
    // Stack-candidate groups are reported separately from protective-guard holds.
    let (burst_held_groups, burst_held_losers) = report_entries
        .iter()
        .filter(|e| e.is_stack_candidate() && e.verdict == DuplicateMergeVerdict::HeldBack)
        .fold((0u64, 0u64), |(g, l), e| (g + 1, l + e.losers.len() as u64));
    let skipped_visual_groups = skipped_visual_groups.saturating_sub(burst_held_groups);
    let skipped_visual_losers = skipped_visual_losers.saturating_sub(burst_held_losers);

    // Do not overwrite an existing completed Dry-Run report if stopped early during Dry-Run.
    let should_persist_report = !stopped_early || (!dry_run && !report_entries.is_empty());
    if should_persist_report {
        persist_duplicate_merge_report(&state, &config, mode_tag, dry_run, report_entries).await;
    }

    let mut burst_suffix = String::new();
    if burst_candidate_groups > 0 {
        burst_suffix.push_str(&format!(" · 연사 후보 {}그룹", burst_candidate_groups));
    }
    if similar_scene_groups > 0 {
        burst_suffix.push_str(&format!(" · 유사 장면 후보 {}그룹", similar_scene_groups));
    }
    if partial_stack_possible_groups > 0 {
        burst_suffix.push_str(&format!(
            " · 부분 스택 가능 {}그룹(진단)",
            partial_stack_possible_groups
        ));
    }

    let finish_msg = if stopped_early {
        format!(
            "[{}] 안전 일시정지되었습니다 (처리 {}/{}그룹 · 병합 {}그룹 · 중복 {}건 {} · 보류 {}그룹{})",
            mode_tag,
            processed_count,
            total_plans,
            merged_groups,
            trashed_assets,
            if dry_run {
                "휴지통 이동 예정"
            } else {
                "휴지통 이동됨"
            },
            skipped_visual_groups,
            burst_suffix
        )
    } else {
        format!(
            "[{}] 완료 — 병합 {}그룹 (중복 자산 {}건 {}) · 보호 가드 보류 {}그룹 ({}건){} · 상세 비교는 [비교 리포트 열기]에서 확인",
            mode_tag,
            merged_groups,
            trashed_assets,
            if dry_run {
                "휴지통 이동 예정"
            } else {
                "휴지통 이동됨"
            },
            skipped_visual_groups,
            skipped_visual_losers,
            burst_suffix
        )
    };

    if finish_job_on_return {
        state.finish_job("repair", finish_msg).await;
    }

    Ok(merged_groups)
}

fn normalize_immich_url_key(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// Scans for or reuses the duplicate-merge comparison report and stacks ONLY groups verified
/// as continuous-shooting burst sequences (`burst_candidate == true`), dismissing each stacked
/// group's duplicate record in Immich.
pub async fn run_stack_immich_bursts_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;

    let mut report_opt: Option<DuplicateMergeReport> = if !dry_run {
        let in_mem = state.duplicate_merge_report.read().await.clone();
        let candidate =
            in_mem.or_else(|| load_duplicate_merge_report(&config.duplicate_merge_report_path()));
        candidate.filter(|r| {
            normalize_immich_url_key(&r.immich_url) == normalize_immich_url_key(&config.immich_url)
                && r.summary.pending_burst_groups > 0
        })
    } else {
        None
    };

    if report_opt.is_none() {
        run_merge_immich_duplicates_core(
            state.clone(),
            config.clone(),
            Arc::clone(&immich_target),
            true,
            limit,
            None,
            false,
        )
        .await?;
        if state.is_stopping() {
            state
                .finish_job("repair", "[연사 후보 분석] 안전 일시정지되었습니다.")
                .await;
            return Ok(0);
        }
        report_opt = state.duplicate_merge_report.read().await.clone();
    }

    let mut report = report_opt.unwrap_or_else(|| DuplicateMergeReport {
        generated_at: chrono::Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        dry_run,
        policy_version: DUPLICATE_MERGE_POLICY_VERSION,
        summary: DuplicateMergeSummary::default(),
        entries: Vec::new(),
    });

    if dry_run {
        let burst_count = report.summary.pending_burst_groups;
        state
            .finish_job(
                "repair",
                format!(
                    "[연사 후보 분석 Dry-Run] 완료 — 연사 후보 {}그룹 발견 (전체 분석 {}그룹)",
                    burst_count, report.summary.total_groups
                ),
            )
            .await;
        return Ok(burst_count);
    }

    let mut target_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            // Bulk stacking covers only the burst tier; similar-scene candidates are stacked
            // individually. Predicted partial-hold candidates must be merged first.
            e.burst_candidate
                && !e.awaits_merge_before_stack()
                && matches!(
                    e.resolution,
                    DuplicateMergeResolution::Pending | DuplicateMergeResolution::PartiallyMerged
                )
        })
        .map(|(idx, _)| idx)
        .collect();

    if target_indices.is_empty() {
        state
            .finish_job(
                "repair",
                "[연사 후보 일괄 스택] 처리할 대기 중인 연사 후보 그룹이 없습니다.",
            )
            .await;
        return Ok(0);
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        target_indices.truncate(n as usize);
    }

    let total_targets = target_indices.len() as u64;
    let live_groups = immich_target.get_duplicates().await?;
    let live_by_id: HashMap<String, ImmichDuplicateGroupDto> = live_groups
        .into_iter()
        .map(|g| (g.duplicate_id.trim().to_string(), g))
        .collect();

    state
        .begin_phase("repair", JobState::Syncing, total_targets)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[연사 후보 일괄 스택] 연사 후보 {}그룹에 대해 Immich 스택 묶기 및 중복 해제를 시작합니다.",
                total_targets
            ),
        )
        .await;

    let mut stacked_count = 0u64;
    let mut skipped_count = 0u64;
    let mut failed_count = 0u64;

    for idx in target_indices {
        if state.is_stopping() {
            break;
        }

        let (dup_id, winner_id, winner_name, expected_pending_losers) = {
            let e = &report.entries[idx];
            let pending_losers: Vec<String> = e
                .losers
                .iter()
                .filter(|l| !l.trashed)
                .map(|l| l.asset.id.clone())
                .collect();
            (
                e.duplicate_id.trim().to_string(),
                e.winner.id.clone(),
                e.winner.original_file_name.clone(),
                pending_losers,
            )
        };

        let Some(live_group) = live_by_id.get(&dup_id) else {
            skipped_count += 1;
            {
                let entry = &mut report.entries[idx];
                entry.burst_candidate = false;
                entry.burst_reason = None;
                entry.reason = "Immich에서 이미 처리·해제된 그룹 (건너뜀)".to_string();
            }
            state
                .emit_event(
                    "repair",
                    JobState::Syncing,
                    Some(winner_name.clone()),
                    format!(
                        "[연사 후보 일괄 스택] Immich에서 이미 처리·해제된 그룹 건너뜀 ({})",
                        dup_id
                    ),
                )
                .await;
            state.processed_files.fetch_add(1, Ordering::SeqCst);
            continue;
        };

        match stack_verified_duplicate_group(
            &immich_target,
            live_group,
            Some(&winner_id),
            Some(&expected_pending_losers),
        )
        .await
        {
            Ok((created, dismiss_warn)) => {
                stacked_count += 1;
                if let Some(ref warn_msg) = dismiss_warn {
                    state
                        .emit_warn(
                            "repair",
                            JobState::Syncing,
                            Some(winner_name.clone()),
                            format!("[연사 후보 일괄 스택] {}", warn_msg),
                        )
                        .await;
                }
                let entry = &mut report.entries[idx];
                entry.resolution = DuplicateMergeResolution::Stacked;
                entry.stacked_id = Some(created.id.clone());
                if entry.renamed_from.is_none() {
                    entry.target_file_name = None;
                }
                entry.stack_dismiss_failed = dismiss_warn.is_some();
                entry.reason = dismiss_warn
                    .unwrap_or_else(|| "Immich 스택 생성 및 중복 해제 완료".to_string());

                let asset_count = 1 + expected_pending_losers.len();
                state
                    .emit_progress_throttled(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        || {
                            format!(
                                "[연사 후보 일괄 스택] 스택 묶음 완료: {} ({}장, stack={})",
                                winner_name, asset_count, created.id
                            )
                        },
                    )
                    .await;
            }
            Err(err) => {
                failed_count += 1;
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        format!(
                            "[연사 후보 일괄 스택] 안전 검증 실패로 건너뜀 ({}): {}",
                            dup_id, err
                        ),
                    )
                    .await;
            }
        }

        state.processed_files.fetch_add(1, Ordering::SeqCst);
    }

    report.recompute_summary();
    if let Err(err) = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &report) {
        state
            .emit_warn(
                "repair",
                JobState::Syncing,
                None,
                format!("[연사 후보 일괄 스택] 리포트 디스크 저장 경고: {}", err),
            )
            .await;
    }
    *state.duplicate_merge_report.write().await = Some(report);

    let finish_msg = if state.is_stopping() {
        format!(
            "[연사 후보 일괄 스택] 안전 일시정지되었습니다 (스택 완료 {}그룹 · 건너뜀 {}그룹 · 실패 {}그룹)",
            stacked_count, skipped_count, failed_count
        )
    } else {
        format!(
            "[연사 후보 일괄 스택] 완료 — 스택 묶음 {}그룹 (건너뜀 {}그룹 · 보류/실패 {}그룹)",
            stacked_count, skipped_count, failed_count
        )
    };
    state.finish_job("repair", finish_msg).await;

    Ok(stacked_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::CheckpointDB;

    #[tokio::test]
    async fn test_merge_immich_duplicates_requires_configured_immich() {
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            immich_url: String::new(),
            immich_api_key: String::new(),
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let res = run_merge_immich_duplicates(state, cfg, true).await;
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Immich 서버 URL 또는 API Key가 설정되지 않았습니다"));
    }

    #[tokio::test]
    async fn test_burst_classification_and_bulk_stack_pipeline() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_pattern(w: u32, h: u32) -> RgbImage {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let r = ((x * 7 + y * 3) % 256) as u8;
                    let g = ((x * 3 + y * 11) % 256) as u8;
                    let b = (((x ^ y) * 13) % 256) as u8;
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        }

        fn shift_x(img: &RgbImage, dx: u32) -> RgbImage {
            let (w, h) = img.dimensions();
            let mut out = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    out.put_pixel(x, y, *img.get_pixel((x + dx) % w, y));
                }
            }
            out
        }

        let base = make_pattern(160, 120);
        let shifted = shift_x(&base, 3);
        let mut inverted = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels() {
            inverted.put_pixel(x, y, Rgb([255 - p[0], 255 - p[1], 255 - p[2]]));
        }

        let png_base = encode_png(&base);
        let png_shifted = encode_png(&shifted);
        let png_inverted = encode_png(&inverted);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("burst_pipe.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let duplicates_payload = json!([
            {
                "duplicateId": "dup-burst",
                "assets": [
                    {
                        "id": "b-loser",
                        "originalFileName": "IMG_6369.HEIC",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2000000,
                            "dateTimeOriginal": "2025-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "b-winner",
                        "originalFileName": "IMG_6370.DNG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 15000000,
                            "dateTimeOriginal": "2025-05-01T10:00:02Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-exact",
                "assets": [
                    {
                        "id": "e-winner",
                        "originalFileName": "photo_orig.png",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 5000000,
                            "dateTimeOriginal": "2025-05-02T12:00:00Z"
                        }
                    },
                    {
                        "id": "e-loser",
                        "originalFileName": "photo_orig (1).jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2000000,
                            "dateTimeOriginal": "2025-05-02T12:00:00Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-unrelated",
                "assets": [
                    {
                        "id": "u-winner",
                        "originalFileName": "scene_a.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 3000000,
                            "dateTimeOriginal": "2025-05-03T12:00:00Z"
                        }
                    },
                    {
                        "id": "u-loser",
                        "originalFileName": "scene_b.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2500000,
                            "dateTimeOriginal": "2025-05-03T12:00:02Z"
                        }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(duplicates_payload))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        for (id, bytes) in [
            ("b-winner", &png_base),
            ("b-loser", &png_shifted),
            ("e-winner", &png_base),
            ("e-loser", &png_base),
            ("u-winner", &png_base),
            ("u-loser", &png_inverted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(bytes.clone()),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-run duplicate analysis classifies only dup-burst as burst_candidate
        let dry_merged = run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        assert_eq!(dry_merged, 1);

        {
            let report = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(report.summary.total_groups, 3);
            assert_eq!(report.summary.burst_candidate_groups, 1);
            assert_eq!(report.summary.pending_burst_groups, 1);

            let burst_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-burst")
                .unwrap();
            assert_eq!(burst_e.verdict, DuplicateMergeVerdict::HeldBack);
            assert!(burst_e.burst_candidate);
            assert!(burst_e.burst_reason.is_some());

            let exact_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-exact")
                .unwrap();
            assert_eq!(exact_e.verdict, DuplicateMergeVerdict::ReadyToMerge);
            assert!(!exact_e.burst_candidate);

            let unrel_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-unrelated")
                .unwrap();
            assert_eq!(unrel_e.verdict, DuplicateMergeVerdict::HeldBack);
            assert!(!unrel_e.burst_candidate);
        }

        // 2. Bulk burst stack stacks ONLY dup-burst and dismisses only dup-burst
        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(body_json(json!({
                "assetIds": ["b-winner", "b-loser"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-burst-1",
                "primaryAssetId": "b-winner"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-burst"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let stacked = run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, None)
            .await
            .unwrap();
        assert_eq!(stacked, 1);

        let updated = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(updated.summary.stacked_groups, 1);
        assert_eq!(updated.summary.pending_burst_groups, 0);
        let burst_e = updated
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        assert_eq!(burst_e.resolution, DuplicateMergeResolution::Stacked);
        assert_eq!(burst_e.stacked_id.as_deref(), Some("stack-burst-1"));
    }

    #[tokio::test]
    async fn test_execution_reuses_unchanged_dry_run_holds_and_reverifies_changed_groups() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }
        let mut base = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels_mut() {
            *p = Rgb([
                ((x * 7 + y * 3) % 256) as u8,
                ((x * 3 + y * 11) % 256) as u8,
                (((x ^ y) * 13) % 256) as u8,
            ]);
        }
        let mut shifted = RgbImage::new(160, 120);
        let mut inverted = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels() {
            shifted.put_pixel(x, y, *base.get_pixel((x + 3) % 160, y));
            inverted.put_pixel(x, y, Rgb([255 - p[0], 255 - p[1], 255 - p[2]]));
        }

        let asset = |id: &str, name: &str, size: i64, ts: &str, checksum: &str| {
            json!({
                "id": id,
                "originalFileName": name,
                "type": "IMAGE",
                "checksum": checksum,
                "exifInfo": {
                    "make": "Apple",
                    "exifImageWidth": 4000,
                    "exifImageHeight": 3000,
                    "fileSizeInByte": size,
                    "dateTimeOriginal": ts
                }
            })
        };
        let payload = |u_loser_checksum: &str| {
            json!([
                {
                    "duplicateId": "dup-burst",
                    "assets": [
                        asset("b-loser", "IMG_6369.HEIC", 2_000_000, "2025-05-01T10:00:00Z", "c1"),
                        asset("b-winner", "IMG_6370.DNG", 15_000_000, "2025-05-01T10:00:02Z", "c2")
                    ]
                },
                {
                    "duplicateId": "dup-unrelated",
                    "assets": [
                        asset("u-winner", "scene_a.jpg", 3_000_000, "2025-05-03T12:00:00Z", "c3"),
                        asset("u-loser", "scene_b.jpg", 2_500_000, "2025-05-03T12:00:02Z", u_loser_checksum)
                    ]
                }
            ])
        };

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("reuse.db").to_str().unwrap().to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        async fn mount_base(server: &MockServer, dups: serde_json::Value) {
            Mock::given(method("GET"))
                .and(path("/api/duplicates"))
                .respond_with(ResponseTemplate::new(200).set_body_json(dups))
                .mount(server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/albums"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
                .mount(server)
                .await;
        }

        mount_base(&server, payload("c4")).await;
        for (id, img) in [
            ("b-winner", &base),
            ("b-loser", &shifted),
            ("u-winner", &base),
            ("u-loser", &inverted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(encode_png(img)),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-run: both groups are deterministic holds and get fingerprints.
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        let dry = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(dry.policy_version, DUPLICATE_MERGE_POLICY_VERSION);
        let dry_burst = dry
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap()
            .clone();
        let dry_unrel = dry
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap()
            .clone();
        assert!(dry_burst.burst_candidate && dry_burst.fingerprint.is_some());
        assert!(!dry_unrel.is_stack_candidate());
        assert!(
            dry_unrel.stack_reject_reason.is_some(),
            "held image group must record why it is not a stack candidate"
        );
        assert!(dry_unrel.fingerprint.is_some());

        // 2. Execute with thumbnails unavailable: unchanged groups are carried over verbatim
        //    (re-verification would have produced a thumbnail fail-closed hold instead).
        server.reset().await;
        mount_base(&server, payload("c4")).await;
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        let exec = state.duplicate_merge_report.read().await.clone().unwrap();
        let ex_burst = exec
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        let ex_unrel = exec
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap();
        assert!(ex_burst.burst_candidate);
        assert_eq!(ex_burst.burst_reason, dry_burst.burst_reason);
        assert_eq!(ex_unrel.reason, dry_unrel.reason);
        assert_eq!(exec.summary.burst_candidate_groups, 1);
        assert_eq!(exec.summary.held_back_groups, 1);

        // 3. A changed asset checksum invalidates the fingerprint and forces re-verification.
        server.reset().await;
        mount_base(&server, payload("c4-edited")).await;
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        let exec2 = state.duplicate_merge_report.read().await.clone().unwrap();
        let ex2_unrel = exec2
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap();
        assert!(
            ex2_unrel.reason.contains("Winner 썸네일"),
            "changed group must be re-verified: {}",
            ex2_unrel.reason
        );
        assert!(
            ex2_unrel.fingerprint.is_none(),
            "transient thumbnail holds are never reusable"
        );
        let ex2_burst = exec2
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        assert!(
            ex2_burst.burst_candidate,
            "unchanged group stays carried over"
        );
    }

    #[tokio::test]
    async fn test_hires_preview_fetched_once_per_asset_for_multi_loser_group() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mut img = RgbImage::new(160, 120);
        for (x, y, p) in img.enumerate_pixels_mut() {
            *p = Rgb([
                ((x * 7 + y * 3) % 256) as u8,
                ((x * 3 + y * 11) % 256) as u8,
                (((x ^ y) * 13) % 256) as u8,
            ]);
        }
        let mut png = Vec::new();
        img.write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("hires_once.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let asset = |id: &str, name: &str, size: i64| {
            json!({
                "id": id,
                "originalFileName": name,
                "type": "IMAGE",
                "exifInfo": {
                    "make": "Apple",
                    "exifImageWidth": 4000,
                    "exifImageHeight": 3000,
                    "fileSizeInByte": size,
                    "dateTimeOriginal": "2025-06-01T09:00:00Z"
                }
            })
        };
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-multi",
                "assets": [
                    asset("m-winner", "holiday.jpg", 9_000_000),
                    asset("m-loser1", "holiday_copy.jpg", 2_000_000),
                    asset("m-loser2", "holiday_export.jpg", 1_500_000)
                ]
            }])))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for id in ["m-winner", "m-loser1", "m-loser2"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "thumbnail"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png.clone()),
                )
                .mount(&server)
                .await;
            // Previously the winner preview was downloaded once per loser (2x here).
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "preview"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png.clone()),
                )
                .expect(1)
                .mount(&server)
                .await;
        }

        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        let report = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(report.summary.ready_groups, 1);
        assert!(report.entries[0].losers.iter().all(|l| l.verified));
        server.verify().await;
    }

    #[tokio::test]
    async fn test_hires_transient_error_never_stacks_thumbnail_identical_copies() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        let mut base = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                base.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 7 + y * 3) % 256) as u8,
                        ((x * 3 + y * 11) % 256) as u8,
                        (((x ^ y) * 13) % 256) as u8,
                    ]),
                );
            }
        }
        let png_base = encode_png(&base);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("hires_fail.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-hires-500",
                "assets": [
                    {
                        "id": "w1",
                        "originalFileName": "IMG_6369.HEIC",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 5000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "l1",
                        "originalFileName": "IMG_6370.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            }])))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        // 250px thumbnails succeed (identical -> passes 1st-pass verify_visual_duplicate_pair)
        for id in ["w1", "l1"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "thumbnail"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png_base.clone()),
                )
                .mount(&server)
                .await;
            // 2nd-pass preview fails with 500 -> TransientError
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "preview"))
                .respond_with(ResponseTemplate::new(500).set_body_string("preview error"))
                .mount(&server)
                .await;
        }

        run_merge_immich_duplicates(state.clone(), cfg, true)
            .await
            .unwrap();
        let report = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(report.summary.total_groups, 1);
        assert_eq!(report.summary.burst_candidate_groups, 0);
        assert!(!report.entries[0].burst_candidate);
        // Stack classification falls back to thumbnails on transient preview errors (stacking is
        // reversible), but thumbnail-identical frames are still rejected as copies, not bursts.
        assert!(report.entries[0]
            .stack_reject_reason
            .as_deref()
            .is_some_and(|r| r.contains("동일 사본")));
        assert!(
            report.entries[0].fingerprint.is_none(),
            "transient holds are never reusable"
        );
    }

    #[tokio::test]
    async fn test_partial_hold_to_partially_merged_burst_lifecycle_and_limit_cache_reuse() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        let mut base = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                base.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 7 + y * 3) % 256) as u8,
                        ((x * 3 + y * 11) % 256) as u8,
                        (((x ^ y) * 13) % 256) as u8,
                    ]),
                );
            }
        }
        let mut shifted = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                shifted.put_pixel(x, y, *base.get_pixel((x + 3) % 160, y));
            }
        }
        let png_base = encode_png(&base);
        let png_shifted = encode_png(&shifted);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("partial_burst.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        // Group 1: Winner + Exact copy + Burst frame -> PartialHold on Dry-Run, PartiallyMerged on Execute
        // Group 2: Pure burst group (testing --limit 1 preservation + stale live_by_id cleanup)
        let dup_payload = json!([
            {
                "duplicateId": "dup-partial",
                "assets": [
                    {
                        "id": "p-win",
                        "originalFileName": "IMG_5000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-exact",
                        "originalFileName": "IMG_5000.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-burst",
                        "originalFileName": "IMG_5001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            },
            {
                "duplicateId": "dup-gone-in-immich",
                "assets": [
                    {
                        "id": "g-win",
                        "originalFileName": "IMG_8000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-02T10:00:00Z" }
                    },
                    {
                        "id": "g-burst",
                        "originalFileName": "IMG_8001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-02T10:00:02Z" }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(dup_payload))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        for (id, bytes) in [
            ("p-win", &png_base),
            ("p-exact", &png_base),
            ("p-burst", &png_shifted),
            ("g-win", &png_base),
            ("g-burst", &png_shifted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(bytes.clone()),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-Run: dup-partial is PartialHold and shown as a predicted (post-merge) burst
        //    candidate, but it must NOT be counted as stack-ready until the exact copy is merged.
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            let partial = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-partial")
                .unwrap();
            assert_eq!(partial.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(partial.burst_candidate);
            assert!(partial.awaits_merge_before_stack());
            assert_eq!(rep.summary.burst_candidate_groups, 2);
            assert_eq!(rep.summary.pending_burst_groups, 1);
            assert_eq!(rep.summary.partial_hold_groups, 0);
            let gone = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-gone-in-immich")
                .unwrap();
            assert!(gone.burst_candidate);
            assert!(
                gone.fingerprint.is_some(),
                "deterministic hold must be fingerprinted for reuse"
            );
        }

        // 2. Execute merge: p-exact is trashed -> dup-partial becomes PartiallyMerged AND burst_candidate!
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.trashed_assets, 1);
            assert_eq!(rep.summary.pending_burst_groups, 2);
            let partial = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-partial")
                .unwrap();
            assert_eq!(
                partial.resolution,
                DuplicateMergeResolution::PartiallyMerged
            );
            assert!(partial.burst_candidate);
        }

        // 3. Bulk burst stack with limit=1 reuses existing report (keeping all entries),
        //    clears stale burst_candidate if dup-gone-in-immich is missing from live Immich,
        //    and stacks dup-partial with ONLY [p-win, p-burst] while preserving trashed_assets == 1.
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-partial",
                "assets": [
                    {
                        "id": "p-win",
                        "originalFileName": "IMG_5000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-burst",
                        "originalFileName": "IMG_5001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            }])))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(body_json(json!({
                "assetIds": ["p-win", "p-burst"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-partial-rem",
                "primaryAssetId": "p-win"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-partial"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        // First run with limit = Some(1): dup-gone-in-immich is first (HeldBack sorted before PartialHold),
        // gets cleared as gone from live_by_id while dup-partial stays intact in the reused report!
        let stacked_limit1 =
            run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, Some(1))
                .await
                .unwrap();
        assert_eq!(stacked_limit1, 0);
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(
                rep.entries.len(),
                2,
                "limit=1 must reuse full report without truncating entries"
            );
            let gone = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-gone-in-immich")
                .unwrap();
            assert!(
                !gone.burst_candidate,
                "missing live group must clear stale burst_candidate"
            );
            assert_eq!(rep.summary.pending_burst_groups, 1);
        }

        // Second run stacks the remaining dup-partial and preserves trashed_assets == 1
        let stacked_next =
            run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, None)
                .await
                .unwrap();
        assert_eq!(stacked_next, 1);
        let rep_final = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(rep_final.summary.stacked_groups, 1);
        assert_eq!(rep_final.summary.pending_burst_groups, 0);
        assert_eq!(rep_final.summary.trashed_assets, 1);
    }

    #[test]
    fn test_same_unique_stem_hires_prefetch_and_resolution_vs_distinct_filenames() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_sharp_1px_pair(size: u32) -> (Vec<u8>, Vec<u8>) {
            let mut img = RgbImage::new(size, size);
            let max_i = size - 1;
            let x0 = size / 2 - 4;
            let x1 = size / 2 + 4;
            let y0 = size / 2 - 8;
            let y1 = size / 2 + 8;
            for y in 0..size {
                for x in 0..size {
                    let r = (x * 255 / max_i) as u8;
                    let g = (y * 255 / max_i) as u8;
                    let b = 255u8.saturating_sub(((x + y) * 255 / (2 * max_i)) as u8);
                    if (x0..x1).contains(&x) && (y0..y1).contains(&y) {
                        img.put_pixel(x, y, Rgb([250, 250, 250]));
                    } else {
                        img.put_pixel(x, y, Rgb([r, g, b]));
                    }
                }
            }
            let mut shifted = RgbImage::new(size, size);
            for y in 0..size {
                for x in 0..size {
                    shifted.put_pixel(x, y, *img.get_pixel((x + 1).min(max_i), y));
                }
            }
            (encode_png(&img), encode_png(&shifted))
        }

        // Match Immich's separate thumbnail (128x128) and preview (256x256) grids with an exact
        // 1px shift on each grid.
        let (thumb_a, thumb_b) = make_sharp_1px_pair(128);
        let (prev_a, prev_b) = make_sharp_1px_pair(256);
        let sig_a = decode_image_signature(&thumb_a).unwrap();
        let sig_b = decode_image_signature(&thumb_b).unwrap();
        let hi_a = decode_high_res_image_signature(&prev_a).unwrap();
        let hi_b = decode_high_res_image_signature(&prev_b).unwrap();

        let make_plan = |dup_id: &str, w_id: &str, w_name: &str, l_id: &str, l_name: &str| {
            let group: ImmichDuplicateGroupDto = serde_json::from_value(json!({
                "duplicateId": dup_id,
                "assets": [
                    { "id": w_id, "originalFileName": w_name, "type": "IMAGE" },
                    { "id": l_id, "originalFileName": l_name, "type": "IMAGE" }
                ]
            }))
            .unwrap();
            match evaluate_duplicate_group(&group) {
                DuplicateGroupEvaluation::Merge(plan) => plan,
                other => panic!("expected Merge plan, got {other:?}"),
            }
        };

        let same_stem_plan = make_plan(
            "dup-same-stem",
            "ss-win",
            "IMG_7777.HEIC",
            "ss-lose",
            "IMG_7777.JPG",
        );
        let distinct_plan = make_plan(
            "dup-distinct",
            "dt-win",
            "1525668613687.jpg",
            "dt-lose",
            "1531112678965.jpg",
        );

        let chunk = vec![same_stem_plan, distinct_plan];
        let mut chunk_sigs: HashMap<String, (Option<ImageSignature>, bool, bool)> = HashMap::new();
        chunk_sigs.insert("ss-win".to_string(), (Some(sig_a.clone()), false, false));
        chunk_sigs.insert("ss-lose".to_string(), (Some(sig_b.clone()), false, false));
        chunk_sigs.insert("dt-win".to_string(), (Some(sig_a), false, false));
        chunk_sigs.insert("dt-lose".to_string(), (Some(sig_b), false, false));

        let prefetch = plan_hires_prefetch(&chunk, &chunk_sigs);
        assert_eq!(
            prefetch,
            vec!["ss-win".to_string(), "ss-lose".to_string()],
            "only same-unique-stem pair should pass 1st pass and trigger high-res prefetch"
        );

        let mut hires_cache: HashMap<String, HiresSig> = HashMap::new();
        hires_cache.insert("ss-win".to_string(), HiresSig::Ready(hi_a.clone()));
        hires_cache.insert("ss-lose".to_string(), HiresSig::Ready(hi_b.clone()));
        hires_cache.insert("dt-win".to_string(), HiresSig::Ready(hi_a));
        hires_cache.insert("dt-lose".to_string(), HiresSig::Ready(hi_b));

        assert!(matches!(
            resolve_hires_outcome("ss-win", "ss-lose", true, &chunk_sigs, &hires_cache),
            HighResPreviewOutcome::Passed(_)
        ));
        assert!(matches!(
            resolve_hires_outcome("dt-win", "dt-lose", false, &chunk_sigs, &hires_cache),
            HighResPreviewOutcome::Rejected(_, _)
        ));
    }
}
