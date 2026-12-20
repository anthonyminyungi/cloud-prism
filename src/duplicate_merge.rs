use crate::config::AppConfig;
use crate::immich_db::ImmichFilenameUpdater;
use crate::limiter::RateLimiter;
use crate::pipeline::{
    execute_duplicate_merge_plan_with_updater, preflight_immich_db_client,
    DuplicateMergeExecutionError,
};
use crate::state::{AppState, JobState, LogLevel};
use crate::targets::immich::{
    asset_capture_iso, asset_stack_id, evaluate_duplicate_group, normalized_asset_media_kind,
    parse_immich_duration_secs, DuplicateGroupEvaluation, ImmichCreatedStackDto,
    ImmichDuplicateAssetDto, ImmichDuplicateGroupDto, ImmichTarget,
};
use crate::visual::build_ordered_stack_asset_ids;
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

/// Bump whenever verification or stack-candidate classification rules change so stale holds are
/// never carried over into an execution run.
pub const DUPLICATE_MERGE_POLICY_VERSION: u32 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateMergeVerdict {
    ReadyToMerge,
    PartialHold,
    HeldBack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateMergeResolution {
    Pending,
    PartiallyMerged,
    Merged,
    Stacked,
    Dismissed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DuplicateMergeAssetSummary {
    pub id: String,
    pub original_file_name: String,
    pub media_kind: String,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub file_size: Option<i64>,
    pub capture_time: Option<String>,
    pub duration_secs: Option<f64>,
    pub is_offline: bool,
    pub stack_id: Option<String>,
}

impl DuplicateMergeAssetSummary {
    pub fn from_dto(asset: &ImmichDuplicateAssetDto) -> Self {
        let exif = asset.exif_info.as_ref();
        Self {
            id: asset.id.clone(),
            original_file_name: asset.original_file_name.clone(),
            media_kind: normalized_asset_media_kind(asset).to_string(),
            width: exif.and_then(|e| e.exif_image_width),
            height: exif.and_then(|e| e.exif_image_height),
            file_size: exif.and_then(|e| e.file_size_in_byte),
            capture_time: asset_capture_iso(asset),
            duration_secs: parse_immich_duration_secs(asset.duration.as_deref()),
            is_offline: asset.is_offline,
            stack_id: asset_stack_id(asset).map(str::to_string),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateMergeLoserEntry {
    pub asset: DuplicateMergeAssetSummary,
    pub verified: bool,
    #[serde(default)]
    pub trashed: bool,
    pub dhash_distance: Option<u32>,
    pub similarity_score: Option<f32>,
    pub chroma_mae: Option<f32>,
    #[serde(default)]
    pub max_patch_chroma_mae: Option<f32>,
    pub max_patch_mae: Option<f32>,
    #[serde(default)]
    pub p98_luma_diff: Option<f32>,
    pub aspect_ratio_diff: Option<f64>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateMergeGroupEntry {
    pub duplicate_id: String,
    pub winner: DuplicateMergeAssetSummary,
    pub losers: Vec<DuplicateMergeLoserEntry>,
    pub verdict: DuplicateMergeVerdict,
    pub resolution: DuplicateMergeResolution,
    pub absorbed_summary: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_file_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renamed_from: Option<String>,
    #[serde(default)]
    pub burst_candidate: bool,
    /// Explanation for the detected stack candidate (burst or similar-scene tier).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst_reason: Option<String>,
    /// Retake tier: adjacent frames within 10 minutes (mutually exclusive with `burst_candidate`).
    #[serde(default)]
    pub similar_scene_candidate: bool,
    /// Diagnostic: why a held image group did not qualify as a stack candidate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack_reject_reason: Option<String>,
    /// Diagnostic: a contiguous sub-run of a rejected 3+ asset group that would qualify for
    /// stacking on its own. Informational only; stacking still requires the whole group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_stack_hint: Option<String>,
    /// True when a pair (at least one `NaturalPhoto`) matches globally with 1–3 localized edits or
    /// occlusions; kept in manual review (`HeldBack` or `PartialHold`, never auto-merged or stacked).
    #[serde(default)]
    pub partial_edit_candidate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_edit_reason: Option<String>,
    /// True when all surviving unmerged assets in the group are provably distinct images/screens
    /// (non-destructive Immich dismiss candidate; never set for partial edits, videos, or low-variance).
    #[serde(default)]
    pub distinct_candidate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct_reason: Option<String>,
    /// Group composition fingerprint; set only for deterministic holds so execution can reuse them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stacked_id: Option<String>,
    #[serde(default)]
    pub stack_dismiss_failed: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DuplicateMergeSummary {
    pub total_groups: u64,
    pub ready_groups: u64,
    pub partial_hold_groups: u64,
    pub held_back_groups: u64,
    pub pending_groups: u64,
    pub merged_groups: u64,
    pub dismissed_groups: u64,
    pub trashed_assets: u64,
    pub held_back_losers: u64,
    #[serde(default)]
    pub burst_candidate_groups: u64,
    #[serde(default)]
    pub pending_burst_groups: u64,
    #[serde(default)]
    pub stacked_groups: u64,
    #[serde(default)]
    pub similar_scene_groups: u64,
    #[serde(default)]
    pub pending_similar_scene_groups: u64,
    #[serde(default)]
    pub partial_stack_possible_groups: u64,
    #[serde(default)]
    pub partial_edit_groups: u64,
    #[serde(default)]
    pub distinct_candidate_groups: u64,
    #[serde(default)]
    pub pending_distinct_groups: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateMergeReport {
    pub generated_at: String,
    pub immich_url: String,
    pub dry_run: bool,
    /// Classification policy version; reports from older policies are never reused.
    #[serde(default)]
    pub policy_version: u32,
    pub summary: DuplicateMergeSummary,
    pub entries: Vec<DuplicateMergeGroupEntry>,
}

impl DuplicateMergeGroupEntry {
    pub fn is_stack_candidate(&self) -> bool {
        self.burst_candidate || self.similar_scene_candidate
    }

    pub fn is_classified_special(&self) -> bool {
        self.burst_candidate
            || self.similar_scene_candidate
            || self.distinct_candidate
            || self.partial_edit_candidate
    }

    /// A predicted candidate whose verified copies are not merged yet must be merged before stacking.
    pub fn awaits_merge_before_stack(&self) -> bool {
        self.verdict == DuplicateMergeVerdict::PartialHold
            && self.resolution == DuplicateMergeResolution::Pending
    }
}

impl DuplicateMergeReport {
    pub fn recompute_summary(&mut self) {
        let mut ready_groups = 0u64;
        let mut partial_hold_groups = 0u64;
        let mut held_back_groups = 0u64;
        let mut pending_groups = 0u64;
        let mut merged_groups = 0u64;
        let mut dismissed_groups = 0u64;
        let mut trashed_assets = 0u64;
        let mut held_back_losers = 0u64;
        let mut burst_candidate_groups = 0u64;
        let mut pending_burst_groups = 0u64;
        let mut stacked_groups = 0u64;
        let mut similar_scene_groups = 0u64;
        let mut pending_similar_scene_groups = 0u64;
        let mut partial_stack_possible_groups = 0u64;
        let mut partial_edit_groups = 0u64;
        let mut distinct_candidate_groups = 0u64;
        let mut pending_distinct_groups = 0u64;

        for entry in &self.entries {
            if entry.partial_edit_candidate {
                partial_edit_groups += 1;
            }
            if entry.partial_stack_hint.is_some()
                && !entry.is_classified_special()
                && entry.resolution == DuplicateMergeResolution::Pending
            {
                partial_stack_possible_groups += 1;
            }
            // Special classifications (stack candidates, distinct candidates, partial edits) are
            // strictly separated from the uncategorized held/partial-hold buckets.
            match entry.verdict {
                DuplicateMergeVerdict::ReadyToMerge => ready_groups += 1,
                DuplicateMergeVerdict::PartialHold if !entry.is_classified_special() => {
                    partial_hold_groups += 1
                }
                DuplicateMergeVerdict::HeldBack if !entry.is_classified_special() => {
                    held_back_groups += 1
                }
                _ => {}
            }
            let stack_pending = matches!(
                entry.resolution,
                DuplicateMergeResolution::Pending | DuplicateMergeResolution::PartiallyMerged
            ) && !entry.awaits_merge_before_stack();
            if entry.burst_candidate {
                burst_candidate_groups += 1;
                if stack_pending && !entry.partial_edit_candidate {
                    pending_burst_groups += 1;
                }
            }
            if entry.similar_scene_candidate {
                similar_scene_groups += 1;
                if stack_pending && !entry.partial_edit_candidate {
                    pending_similar_scene_groups += 1;
                }
            }
            if entry.distinct_candidate {
                distinct_candidate_groups += 1;
                if stack_pending && !entry.partial_edit_candidate {
                    pending_distinct_groups += 1;
                }
            }
            match entry.resolution {
                DuplicateMergeResolution::Pending => pending_groups += 1,
                DuplicateMergeResolution::PartiallyMerged => {
                    pending_groups += 1;
                    trashed_assets += entry.losers.iter().filter(|l| l.trashed).count() as u64;
                }
                DuplicateMergeResolution::Merged => {
                    merged_groups += 1;
                    let trashed_in_entry = entry.losers.iter().filter(|l| l.trashed).count() as u64;
                    trashed_assets += if trashed_in_entry > 0 {
                        trashed_in_entry
                    } else {
                        entry.losers.iter().filter(|l| l.verified).count() as u64
                    };
                }
                DuplicateMergeResolution::Stacked => {
                    stacked_groups += 1;
                    trashed_assets += entry.losers.iter().filter(|l| l.trashed).count() as u64;
                }
                DuplicateMergeResolution::Dismissed => {
                    dismissed_groups += 1;
                    trashed_assets += entry.losers.iter().filter(|l| l.trashed).count() as u64;
                }
            }
            if !matches!(
                entry.resolution,
                DuplicateMergeResolution::Dismissed | DuplicateMergeResolution::Stacked
            ) {
                held_back_losers += entry
                    .losers
                    .iter()
                    .filter(|l| !l.verified && !l.trashed)
                    .count() as u64;
            }
        }

        self.summary = DuplicateMergeSummary {
            total_groups: self.entries.len() as u64,
            ready_groups,
            partial_hold_groups,
            held_back_groups,
            pending_groups,
            merged_groups,
            dismissed_groups,
            trashed_assets,
            held_back_losers,
            burst_candidate_groups,
            pending_burst_groups,
            stacked_groups,
            similar_scene_groups,
            pending_similar_scene_groups,
            partial_stack_possible_groups,
            partial_edit_groups,
            distinct_candidate_groups,
            pending_distinct_groups,
        };
    }
}

pub fn load_duplicate_merge_report(path: &Path) -> Option<DuplicateMergeReport> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn save_duplicate_merge_report(path: &Path, report: &DuplicateMergeReport) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = path.with_extension("json.tmp");
    let json_bytes = serde_json::to_vec_pretty(report)?;
    std::fs::write(&tmp_path, json_bytes)?;
    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(anyhow!("중복 병합 리포트 저장 실패: {}", err));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateMergeSingleAction {
    Merge,
    Stack,
    Dismiss,
}

#[derive(Debug, Clone, Serialize)]
pub struct DuplicateMergeSingleActionResult {
    pub duplicate_id: String,
    pub action: DuplicateMergeSingleAction,
    pub resolution: DuplicateMergeResolution,
    pub entry: Option<DuplicateMergeGroupEntry>,
    pub summary: Option<DuplicateMergeSummary>,
}

fn build_immich_target(state: &Arc<AppState>, cfg: &AppConfig) -> Result<ImmichTarget> {
    if cfg.immich_url.trim().is_empty() || cfg.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
        ));
    }

    let limiter = RateLimiter::new((cfg.rate_limit_rps * 10.0).max(50.0), cfg.max_retries);
    Ok(ImmichTarget::new_with_client(
        cfg.immich_url.clone(),
        cfg.immich_api_key.clone(),
        state.http_client.clone(),
        limiter,
    ))
}

pub async fn execute_single_duplicate_merge_action(
    state: &Arc<AppState>,
    duplicate_id: &str,
    action: DuplicateMergeSingleAction,
    expected_winner_id: Option<&str>,
    expected_loser_ids: Option<&[String]>,
) -> Result<DuplicateMergeSingleActionResult> {
    let cfg = state.effective_config().await;
    let immich_target = build_immich_target(state, &cfg)?;

    let db_client = match action {
        // Dismiss and Stack never touch Immich PostgreSQL; allow even if unofficial DB is unavailable.
        DuplicateMergeSingleAction::Dismiss | DuplicateMergeSingleAction::Stack => None,
        DuplicateMergeSingleAction::Merge => {
            preflight_immich_db_client(state, &cfg, &immich_target).await?
        }
    };

    let result = execute_single_duplicate_merge_action_with_target(
        state,
        &cfg,
        &immich_target,
        duplicate_id,
        action,
        expected_winner_id,
        expected_loser_ids,
        db_client.as_ref().map(|c| c as &dyn ImmichFilenameUpdater),
    )
    .await;
    if let Some(client) = db_client {
        client.close().await;
    }
    result
}

pub async fn execute_single_duplicate_merge_action_with_updater(
    state: &Arc<AppState>,
    duplicate_id: &str,
    action: DuplicateMergeSingleAction,
    expected_winner_id: Option<&str>,
    expected_loser_ids: Option<&[String]>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> Result<DuplicateMergeSingleActionResult> {
    let cfg = state.effective_config().await;
    let immich_target = build_immich_target(state, &cfg)?;
    execute_single_duplicate_merge_action_with_target(
        state,
        &cfg,
        &immich_target,
        duplicate_id,
        action,
        expected_winner_id,
        expected_loser_ids,
        filename_updater,
    )
    .await
}

/// Validates safety preconditions (active count, optimistic lock, online status, media kind,
/// existing stack membership) and groups the group's remaining assets into an Immich stack,
/// then dismisses the Immich duplicate group.
pub(crate) async fn stack_verified_duplicate_group(
    immich_target: &ImmichTarget,
    group: &ImmichDuplicateGroupDto,
    expected_winner_id: Option<&str>,
    expected_loser_ids: Option<&[String]>,
) -> Result<(ImmichCreatedStackDto, Option<String>)> {
    let clean_id = group.duplicate_id.trim();
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(group) else {
        return Err(anyhow!(
            "해당 중복 그룹({})에 스택으로 묶을 활성 자산이 2개 미만입니다.",
            clean_id
        ));
    };

    if let Some(exp_w) = expected_winner_id.map(str::trim).filter(|s| !s.is_empty()) {
        if plan.winner.id != exp_w {
            return Err(anyhow!(
                "리포트 생성 이후 Immich 중복 그룹({})의 대표(Winner)가 변경되어 안전을 위해 중단했습니다. 리포트를 새로고침하세요.",
                clean_id
            ));
        }
    }

    if let Some(exp_losers) = expected_loser_ids {
        let expected_set: HashSet<&str> = exp_losers
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        let actual_set: HashSet<&str> = plan.losers.iter().map(|l| l.id.trim()).collect();
        if expected_set != actual_set {
            return Err(anyhow!(
                "리포트 생성 이후 Immich 중복 그룹({})의 구성 자산이 변경되어 안전을 위해 중단했습니다. 리포트를 새로고침하세요.",
                clean_id
            ));
        }
    }

    if plan.winner.is_offline {
        return Err(anyhow!(
            "대표 자산({})이 오프라인(손상) 상태여서 스택 생성을 차단했습니다.",
            plan.winner.original_file_name
        ));
    }
    if let Some(offline_loser) = plan.losers.iter().find(|l| l.is_offline) {
        return Err(anyhow!(
            "구성 자산({})이 오프라인(손상) 상태여서 스택 생성을 차단했습니다.",
            offline_loser.original_file_name
        ));
    }

    let winner_kind = normalized_asset_media_kind(&plan.winner);
    if let Some(mismatch_loser) = plan
        .losers
        .iter()
        .find(|l| normalized_asset_media_kind(l) != winner_kind)
    {
        return Err(anyhow!(
            "미디어 타입 불일치({} vs {})로 스택 생성을 차단했습니다.",
            plan.winner.original_file_name,
            mismatch_loser.original_file_name
        ));
    }

    if let Some(existing_stack) = asset_stack_id(&plan.winner) {
        return Err(anyhow!(
            "대표 자산({})이 이미 다른 Immich 스택({})에 소속되어 있어 기존 스택 보호를 위해 차단했습니다.",
            plan.winner.original_file_name,
            existing_stack
        ));
    }
    if let Some(stacked_loser) = plan.losers.iter().find(|l| asset_stack_id(l).is_some()) {
        return Err(anyhow!(
            "자산({})이 이미 다른 Immich 스택({})에 소속되어 있어 기존 스택 보호를 위해 차단했습니다.",
            stacked_loser.original_file_name,
            asset_stack_id(stacked_loser).unwrap_or("-")
        ));
    }

    let asset_ids = build_ordered_stack_asset_ids(&plan.winner, &plan.losers);
    let created = immich_target.create_stack(&asset_ids).await?;
    let dismiss_warn = match immich_target.dismiss_duplicate_group(clean_id).await {
        Ok(()) => None,
        Err(err) => Some(format!(
            "스택은 생성되었으나({}) Immich 중복 해제 실패: {}",
            created.id, err
        )),
    };
    Ok((created, dismiss_warn))
}

/// Validates active group composition against the report snapshot and non-destructively dismisses
/// the Immich duplicate group (assets are never deleted or modified).
pub(crate) async fn dismiss_verified_duplicate_group(
    immich_target: &ImmichTarget,
    group: &ImmichDuplicateGroupDto,
    expected_winner_id: Option<&str>,
    expected_loser_ids: Option<&[String]>,
) -> Result<()> {
    let clean_id = group.duplicate_id.trim();
    let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(group) else {
        return Err(anyhow!(
            "해당 중복 그룹({})에 활성 자산이 2개 미만입니다.",
            clean_id
        ));
    };
    let actual_active_ids: HashSet<&str> = std::iter::once(plan.winner.id.trim())
        .chain(plan.losers.iter().map(|l| l.id.trim()))
        .filter(|s| !s.is_empty())
        .collect();
    if expected_winner_id.is_some() || expected_loser_ids.is_some() {
        let mut expected_set: HashSet<&str> = HashSet::new();
        if let Some(exp_w) = expected_winner_id.map(str::trim).filter(|s| !s.is_empty()) {
            expected_set.insert(exp_w);
        }
        if let Some(exp_losers) = expected_loser_ids {
            for id in exp_losers
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                expected_set.insert(id);
            }
        }
        if expected_set != actual_active_ids {
            return Err(anyhow!(
                "리포트 생성 이후 Immich 중복 그룹({})의 구성 자산이 변경되어 안전을 위해 중단했습니다. 리포트를 새로고침하세요.",
                clean_id
            ));
        }
    }
    immich_target.dismiss_duplicate_group(clean_id).await
}

async fn execute_single_duplicate_merge_action_with_target(
    state: &Arc<AppState>,
    cfg: &AppConfig,
    immich_target: &ImmichTarget,
    duplicate_id: &str,
    action: DuplicateMergeSingleAction,
    expected_winner_id: Option<&str>,
    expected_loser_ids: Option<&[String]>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> Result<DuplicateMergeSingleActionResult> {
    let clean_id = duplicate_id.trim();
    let (new_resolution, renamed_to, created_stack_id, stack_dismiss_warn) = match action {
        DuplicateMergeSingleAction::Dismiss => {
            immich_target.dismiss_duplicate_group(clean_id).await?;
            (DuplicateMergeResolution::Dismissed, None, None, None)
        }
        DuplicateMergeSingleAction::Stack => {
            let groups = immich_target.get_duplicates().await?;
            let group = groups
                .into_iter()
                .find(|g| g.duplicate_id.trim() == clean_id)
                .ok_or_else(|| {
                    anyhow!(
                        "Immich에서 해당 중복 그룹({})을 찾을 수 없습니다 (이미 병합·스택 또는 해제되었을 수 있습니다).",
                        clean_id
                    )
                })?;

            let (created, dismiss_warn) = stack_verified_duplicate_group(
                immich_target,
                &group,
                expected_winner_id,
                expected_loser_ids,
            )
            .await?;

            if let Some(ref warn_msg) = dismiss_warn {
                state
                    .emit_warn(
                        "repair",
                        JobState::Idle,
                        Some(clean_id.to_string()),
                        format!("[중복 단건 스택] {}", warn_msg),
                    )
                    .await;
            }
            (
                DuplicateMergeResolution::Stacked,
                None,
                Some(created.id),
                dismiss_warn,
            )
        }
        DuplicateMergeSingleAction::Merge => {
            let groups = immich_target.get_duplicates().await?;
            let group = groups
                .into_iter()
                .find(|g| g.duplicate_id.trim() == clean_id)
                .ok_or_else(|| {
                    anyhow!(
                        "Immich에서 해당 중복 그룹({})을 찾을 수 없습니다 (이미 병합 또는 해제되었을 수 있습니다).",
                        clean_id
                    )
                })?;

            let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
                return Err(anyhow!(
                    "해당 중복 그룹({})에 병합 가능한 활성 자산이 2개 미만입니다.",
                    clean_id
                ));
            };

            if plan.winner.is_offline {
                return Err(anyhow!(
                    "Winner 자산({})이 오프라인(손상) 상태여서 수동 병합을 차단했습니다.",
                    plan.winner.original_file_name
                ));
            }

            if let Some(exp_w) = expected_winner_id.map(str::trim).filter(|s| !s.is_empty()) {
                if plan.winner.id != exp_w {
                    return Err(anyhow!(
                        "리포트 생성 이후 Immich 중복 그룹({})의 Winner가 변경되어 안전을 위해 중단했습니다. 리포트를 새로고침하세요.",
                        clean_id
                    ));
                }
            }

            if let Some(exp_losers) = expected_loser_ids {
                let expected_set: HashSet<&str> = exp_losers
                    .iter()
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .collect();
                let actual_set: HashSet<&str> = plan.losers.iter().map(|l| l.id.trim()).collect();
                if expected_set != actual_set {
                    return Err(anyhow!(
                        "리포트 생성 이후 Immich 중복 그룹({})의 구성 자산이 변경되어 안전을 위해 중단했습니다. 리포트를 새로고침하세요.",
                        clean_id
                    ));
                }
            }

            let winner_albums = immich_target
                .get_albums_for_asset_with_shared(&plan.winner.id)
                .await?;
            let mut seen_album_ids: HashSet<String> = winner_albums
                .into_iter()
                .map(|a| a.id.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            let mut albums_to_join: Vec<(String, String)> = Vec::new();
            for loser in &plan.losers {
                let loser_albums = immich_target
                    .get_albums_for_asset_with_shared(&loser.id)
                    .await?;
                for album in loser_albums {
                    let aid = album.id.trim().to_string();
                    if !aid.is_empty() && seen_album_ids.insert(aid.clone()) {
                        albums_to_join.push((aid, album.album_name));
                    }
                }
            }

            let renamed_to = match execute_duplicate_merge_plan_with_updater(
                state,
                immich_target,
                &plan,
                &albums_to_join,
                "중복 수동 병합",
                JobState::Idle,
                filename_updater,
            )
            .await
            {
                Ok(new_name) => new_name,
                Err(DuplicateMergeExecutionError::GroupHeld(err)) => return Err(err),
                Err(DuplicateMergeExecutionError::DbInfrastructure(msg)) => {
                    state
                        .record_connection_result("immich_db", false, msg.clone())
                        .await;
                    return Err(anyhow!(msg));
                }
            };

            (DuplicateMergeResolution::Merged, renamed_to, None, None)
        }
    };

    let mut final_resolution = new_resolution;
    let mut updated_entry: Option<DuplicateMergeGroupEntry> = None;
    let mut updated_summary: Option<DuplicateMergeSummary> = None;
    let mut report_snapshot: Option<DuplicateMergeReport> = None;

    {
        let mut guard = state.duplicate_merge_report.write().await;
        if let Some(report) = guard.as_mut() {
            if let Some(entry) = report
                .entries
                .iter_mut()
                .find(|e| e.duplicate_id.trim() == clean_id)
            {
                let is_stack_dismiss_retry = action == DuplicateMergeSingleAction::Dismiss
                    && entry.resolution == DuplicateMergeResolution::Stacked
                    && entry.stack_dismiss_failed;
                if is_stack_dismiss_retry {
                    final_resolution = DuplicateMergeResolution::Stacked;
                    entry.stack_dismiss_failed = false;
                    entry.reason = "Immich 스택 생성 및 중복 해제 완료".to_string();
                } else {
                    entry.resolution = new_resolution;
                    if new_resolution == DuplicateMergeResolution::Merged {
                        entry.stack_dismiss_failed = false;
                        for loser in &mut entry.losers {
                            loser.verified = true;
                            loser.trashed = true;
                        }
                        if let Some(ref new_name) = renamed_to {
                            entry.renamed_from = Some(entry.winner.original_file_name.clone());
                            entry.winner.original_file_name = new_name.clone();
                            entry.target_file_name = Some(new_name.clone());
                        } else if !cfg.enable_immich_db_rename && entry.renamed_from.is_none() {
                            entry.target_file_name = None;
                        }
                    } else if new_resolution == DuplicateMergeResolution::Stacked {
                        if let Some(ref sid) = created_stack_id {
                            entry.stacked_id = Some(sid.clone());
                        }
                        if entry.renamed_from.is_none() {
                            entry.target_file_name = None;
                        }
                        entry.stack_dismiss_failed = stack_dismiss_warn.is_some();
                        if let Some(ref warn_msg) = stack_dismiss_warn {
                            entry.reason = warn_msg.clone();
                        } else {
                            entry.reason = "Immich 스택 생성 및 중복 해제 완료".to_string();
                        }
                    } else if new_resolution == DuplicateMergeResolution::Dismissed {
                        entry.stack_dismiss_failed = false;
                    }
                }
                updated_entry = Some(entry.clone());
            }
            report.recompute_summary();
            updated_summary = Some(report.summary.clone());
            report_snapshot = Some(report.clone());
        }
    }

    if let Some(ref snapshot) = report_snapshot {
        if let Err(err) = save_duplicate_merge_report(&cfg.duplicate_merge_report_path(), snapshot)
        {
            state
                .emit_detached_log(
                    LogLevel::Warn,
                    "repair",
                    JobState::Idle,
                    Some(clean_id.to_string()),
                    format!("[중복 단건 처리] 리포트 디스크 저장 경고: {}", err),
                )
                .await;
        }
    }

    let action_label = match action {
        DuplicateMergeSingleAction::Merge => "수동 병합 완료",
        DuplicateMergeSingleAction::Stack => "스택 묶음 완료",
        DuplicateMergeSingleAction::Dismiss => "Immich 중복 해제 완료",
    };
    state
        .emit_detached_log(
            LogLevel::Info,
            "repair",
            JobState::Idle,
            Some(clean_id.to_string()),
            format!("[중복 단건 처리] {} ({})", action_label, clean_id),
        )
        .await;

    Ok(DuplicateMergeSingleActionResult {
        duplicate_id: clean_id.to_string(),
        action,
        resolution: final_resolution,
        entry: updated_entry,
        summary: updated_summary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::CheckpointDB;
    use serde_json::json;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn test_legacy_report_deserializes_with_default_burst_fields() {
        let legacy_json = json!({
            "generated_at": "2026-01-01T00:00:00Z",
            "immich_url": "http://localhost:2283",
            "dry_run": true,
            "summary": {
                "total_groups": 1,
                "ready_groups": 0,
                "partial_hold_groups": 0,
                "held_back_groups": 1,
                "pending_groups": 1,
                "merged_groups": 0,
                "dismissed_groups": 0,
                "trashed_assets": 0,
                "held_back_losers": 1
            },
            "entries": [{
                "duplicate_id": "dup-legacy",
                "winner": {
                    "id": "w1",
                    "original_file_name": "IMG_0001.HEIC",
                    "media_kind": "IMAGE",
                    "width": 4000,
                    "height": 3000,
                    "file_size": 1000,
                    "capture_time": null,
                    "duration_secs": null,
                    "is_offline": false,
                    "stack_id": null
                },
                "losers": [{
                    "asset": {
                        "id": "l1",
                        "original_file_name": "IMG_0002.HEIC",
                        "media_kind": "IMAGE",
                        "width": 4000,
                        "height": 3000,
                        "file_size": 900,
                        "capture_time": null,
                        "duration_secs": null,
                        "is_offline": false,
                        "stack_id": null
                    },
                    "verified": false,
                    "trashed": false,
                    "dhash_distance": 5,
                    "similarity_score": 0.95,
                    "chroma_mae": 0.02,
                    "max_patch_chroma_mae": 0.03,
                    "max_patch_mae": 0.05,
                    "p98_luma_diff": 0.12,
                    "aspect_ratio_diff": 0.0,
                    "reason": "hold"
                }],
                "verdict": "held_back",
                "resolution": "pending",
                "absorbed_summary": "보류됨",
                "reason": "hold"
            }]
        });

        let mut report: DuplicateMergeReport = serde_json::from_value(legacy_json).unwrap();
        assert!(!report.entries[0].burst_candidate);
        assert_eq!(report.entries[0].burst_reason, None);
        assert_eq!(report.entries[0].stacked_id, None);
        assert_eq!(report.summary.burst_candidate_groups, 0);
        assert_eq!(report.summary.pending_burst_groups, 0);
        assert_eq!(report.summary.stacked_groups, 0);
        report.recompute_summary();
        assert_eq!(report.summary.held_back_losers, 1);
    }

    #[test]
    fn test_burst_candidates_are_not_counted_as_held_back_or_partial_hold() {
        let base = json!({
            "generated_at": "2026-01-01T00:00:00Z",
            "immich_url": "http://localhost:2283",
            "dry_run": true,
            "summary": {
                "total_groups": 0, "ready_groups": 0, "partial_hold_groups": 0,
                "held_back_groups": 0, "pending_groups": 0, "merged_groups": 0,
                "dismissed_groups": 0, "trashed_assets": 0, "held_back_losers": 0
            },
            "entries": []
        });
        let mut report: DuplicateMergeReport = serde_json::from_value(base).unwrap();
        let mk = |id: &str, verdict: DuplicateMergeVerdict, resolution, burst: bool| {
            let asset = DuplicateMergeAssetSummary {
                id: format!("{id}-w"),
                original_file_name: "IMG_0001.HEIC".to_string(),
                media_kind: "IMAGE".to_string(),
                width: None,
                height: None,
                file_size: None,
                capture_time: None,
                duration_secs: None,
                is_offline: false,
                stack_id: None,
            };
            DuplicateMergeGroupEntry {
                duplicate_id: id.to_string(),
                winner: asset,
                losers: Vec::new(),
                verdict,
                resolution,
                absorbed_summary: String::new(),
                reason: String::new(),
                target_file_name: None,
                renamed_from: None,
                burst_candidate: burst,
                burst_reason: burst.then(|| "연사".to_string()),
                stacked_id: None,
                stack_dismiss_failed: false,
                similar_scene_candidate: false,
                stack_reject_reason: None,
                partial_stack_hint: None,
                partial_edit_candidate: false,
                partial_edit_reason: None,
                distinct_candidate: false,
                distinct_reason: None,
                fingerprint: None,
            }
        };
        report.entries = vec![
            mk(
                "held",
                DuplicateMergeVerdict::HeldBack,
                DuplicateMergeResolution::Pending,
                false,
            ),
            mk(
                "burst",
                DuplicateMergeVerdict::HeldBack,
                DuplicateMergeResolution::Pending,
                true,
            ),
            mk(
                "partial",
                DuplicateMergeVerdict::PartialHold,
                DuplicateMergeResolution::Pending,
                false,
            ),
            mk(
                "partial-burst",
                DuplicateMergeVerdict::PartialHold,
                DuplicateMergeResolution::PartiallyMerged,
                true,
            ),
        ];
        report.recompute_summary();
        assert_eq!(report.summary.total_groups, 4);
        assert_eq!(report.summary.held_back_groups, 1);
        assert_eq!(report.summary.partial_hold_groups, 1);
        assert_eq!(report.summary.burst_candidate_groups, 2);
        assert_eq!(report.summary.pending_burst_groups, 2);

        // Verify strict mutual exclusivity across all 6 buckets:
        // ready, burst, similar_scene, distinct, partial_edit, and uncategorized held/partial_hold.
        let mut sim = mk(
            "sim",
            DuplicateMergeVerdict::HeldBack,
            DuplicateMergeResolution::Pending,
            false,
        );
        sim.similar_scene_candidate = true;
        let mut dist = mk(
            "dist",
            DuplicateMergeVerdict::HeldBack,
            DuplicateMergeResolution::Pending,
            false,
        );
        dist.distinct_candidate = true;
        let mut pe = mk(
            "pe",
            DuplicateMergeVerdict::PartialHold,
            DuplicateMergeResolution::PartiallyMerged,
            false,
        );
        pe.partial_edit_candidate = true;
        let mut dist_ph_pending = mk(
            "dist-ph-pending",
            DuplicateMergeVerdict::PartialHold,
            DuplicateMergeResolution::Pending,
            false,
        );
        dist_ph_pending.distinct_candidate = true;
        let ready = mk(
            "ready",
            DuplicateMergeVerdict::ReadyToMerge,
            DuplicateMergeResolution::Pending,
            false,
        );
        report
            .entries
            .extend([sim, dist, pe, dist_ph_pending, ready]);
        report.recompute_summary();
        assert_eq!(report.summary.total_groups, 9);
        assert_eq!(report.summary.ready_groups, 1);
        assert_eq!(report.summary.held_back_groups, 1);
        assert_eq!(report.summary.partial_hold_groups, 1);
        assert_eq!(report.summary.burst_candidate_groups, 2);
        assert_eq!(report.summary.pending_burst_groups, 2);
        assert_eq!(report.summary.similar_scene_groups, 1);
        assert_eq!(report.summary.pending_similar_scene_groups, 1);
        assert_eq!(report.summary.distinct_candidate_groups, 2);
        assert_eq!(report.summary.pending_distinct_groups, 1);
        assert_eq!(report.summary.partial_edit_groups, 1);
    }

    #[tokio::test]
    async fn test_single_stack_action_creates_stack_dismisses_dup_and_rejects_existing_stack() {
        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("dup_stack.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            enable_immich_db_rename: true,
            immich_db_url: "postgres://invalid:5432/immich".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let duplicates_payload = json!([
            {
                "duplicateId": "dup-burst-1",
                "assets": [
                    {
                        "id": "asset-early",
                        "originalFileName": "IMG_6369.JPG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2000000,
                            "dateTimeOriginal": "2025-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "asset-winner-dng",
                        "originalFileName": "IMG_6370.DNG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 15000000,
                            "dateTimeOriginal": "2025-05-01T10:00:02Z"
                        }
                    },
                    {
                        "id": "asset-late",
                        "originalFileName": "IMG_6371.JPG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2100000,
                            "dateTimeOriginal": "2025-05-01T10:00:04Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-already-stacked",
                "assets": [
                    {
                        "id": "stacked-w",
                        "originalFileName": "IMG_7001.JPG",
                        "type": "IMAGE",
                        "stack": { "id": "existing-stack-1", "assetCount": 2 },
                        "exifInfo": { "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000 }
                    },
                    {
                        "id": "stacked-l",
                        "originalFileName": "IMG_7002.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 1800000 }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(duplicates_payload))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(body_json(json!({
                "assetIds": ["asset-winner-dng", "asset-early", "asset-late"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "new-stack-123",
                "primaryAssetId": "asset-winner-dng"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-burst-1"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        // Seed report so summary recomputes on single action
        let seeded_report = DuplicateMergeReport {
            generated_at: "2026-01-01T00:00:00Z".to_string(),
            immich_url: server.uri(),
            dry_run: true,
            policy_version: DUPLICATE_MERGE_POLICY_VERSION,
            summary: DuplicateMergeSummary::default(),
            entries: vec![DuplicateMergeGroupEntry {
                duplicate_id: "dup-burst-1".to_string(),
                winner: DuplicateMergeAssetSummary {
                    id: "asset-winner-dng".to_string(),
                    original_file_name: "IMG_6370.DNG".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: Some(4000),
                    height: Some(3000),
                    file_size: Some(15_000_000),
                    capture_time: Some("2025-05-01T10:00:02Z".to_string()),
                    duration_secs: None,
                    is_offline: false,
                    stack_id: None,
                },
                losers: vec![],
                verdict: DuplicateMergeVerdict::HeldBack,
                resolution: DuplicateMergeResolution::Pending,
                absorbed_summary: "보류됨".to_string(),
                reason: "burst".to_string(),
                target_file_name: None,
                renamed_from: None,
                burst_candidate: true,
                burst_reason: Some("연속 촬영".to_string()),
                stacked_id: None,
                stack_dismiss_failed: false,
                similar_scene_candidate: false,
                stack_reject_reason: None,
                partial_stack_hint: None,
                partial_edit_candidate: false,
                partial_edit_reason: None,
                distinct_candidate: false,
                distinct_reason: None,
                fingerprint: None,
            }],
        };
        *state.duplicate_merge_report.write().await = Some(seeded_report);

        // Even with enable_immich_db_rename = true and unreachable DB URL, Stack succeeds via official REST API
        let expected_losers = vec!["asset-early".to_string(), "asset-late".to_string()];
        let res = execute_single_duplicate_merge_action(
            &state,
            "dup-burst-1",
            DuplicateMergeSingleAction::Stack,
            Some("asset-winner-dng"),
            Some(&expected_losers),
        )
        .await
        .unwrap();

        assert_eq!(res.resolution, DuplicateMergeResolution::Stacked);
        let entry = res.entry.unwrap();
        assert_eq!(entry.stacked_id.as_deref(), Some("new-stack-123"));
        let summary = res.summary.unwrap();
        assert_eq!(summary.stacked_groups, 1);
        assert_eq!(summary.pending_burst_groups, 0);

        // Existing stack protection must reject dup-already-stacked
        let err = execute_single_duplicate_merge_action(
            &state,
            "dup-already-stacked",
            DuplicateMergeSingleAction::Stack,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("기존 스택 보호"));
    }

    #[tokio::test]
    async fn test_single_stack_partial_dismiss_failure_and_retry_dismiss_preserves_stacked() {
        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("partial_dismiss.db")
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
                "duplicateId": "dup-partial-dismiss",
                "assets": [
                    { "id": "w1", "originalFileName": "IMG_1001.DNG", "type": "IMAGE", "exifInfo": { "fileSizeInByte": 10000000 } },
                    { "id": "l1", "originalFileName": "IMG_1002.JPG", "type": "IMAGE", "exifInfo": { "fileSizeInByte": 2000000 } }
                ]
            }])))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-partial-1",
                "primaryAssetId": "w1"
            })))
            .mount(&server)
            .await;

        // First DELETE fails with 500
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-partial-dismiss"))
            .respond_with(ResponseTemplate::new(500).set_body_string("transient db error"))
            .mount(&server)
            .await;

        let seeded = DuplicateMergeReport {
            generated_at: "2026-01-01T00:00:00Z".to_string(),
            immich_url: server.uri(),
            dry_run: true,
            policy_version: DUPLICATE_MERGE_POLICY_VERSION,
            summary: DuplicateMergeSummary::default(),
            entries: vec![DuplicateMergeGroupEntry {
                duplicate_id: "dup-partial-dismiss".to_string(),
                winner: DuplicateMergeAssetSummary {
                    id: "w1".to_string(),
                    original_file_name: "IMG_1001.DNG".to_string(),
                    media_kind: "IMAGE".to_string(),
                    width: None,
                    height: None,
                    file_size: Some(10_000_000),
                    capture_time: None,
                    duration_secs: None,
                    is_offline: false,
                    stack_id: None,
                },
                losers: vec![],
                verdict: DuplicateMergeVerdict::HeldBack,
                resolution: DuplicateMergeResolution::Pending,
                absorbed_summary: "보류됨".to_string(),
                reason: "burst".to_string(),
                target_file_name: Some("IMG_1001.DNG".to_string()),
                renamed_from: None,
                burst_candidate: true,
                burst_reason: Some("연속 촬영".to_string()),
                stacked_id: None,
                stack_dismiss_failed: false,
                similar_scene_candidate: false,
                stack_reject_reason: None,
                partial_stack_hint: None,
                partial_edit_candidate: false,
                partial_edit_reason: None,
                distinct_candidate: false,
                distinct_reason: None,
                fingerprint: None,
            }],
        };
        *state.duplicate_merge_report.write().await = Some(seeded);

        let first = execute_single_duplicate_merge_action(
            &state,
            "dup-partial-dismiss",
            DuplicateMergeSingleAction::Stack,
            Some("w1"),
            Some(&["l1".to_string()]),
        )
        .await
        .unwrap();
        assert_eq!(first.resolution, DuplicateMergeResolution::Stacked);
        let e1 = first.entry.unwrap();
        assert!(e1.stack_dismiss_failed);
        assert_eq!(e1.stacked_id.as_deref(), Some("stack-partial-1"));
        assert_eq!(e1.target_file_name, None);

        // Retry Dismiss with 204 -> keeps Stacked resolution and clears stack_dismiss_failed
        server.reset().await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-partial-dismiss"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let retry = execute_single_duplicate_merge_action(
            &state,
            "dup-partial-dismiss",
            DuplicateMergeSingleAction::Dismiss,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(retry.resolution, DuplicateMergeResolution::Stacked);
        let e2 = retry.entry.unwrap();
        assert_eq!(e2.resolution, DuplicateMergeResolution::Stacked);
        assert!(!e2.stack_dismiss_failed);
        assert_eq!(retry.summary.unwrap().stacked_groups, 1);
    }

    #[tokio::test]
    async fn test_stack_verified_duplicate_group_guards_offline_mixed_media_and_optimistic_lock() {
        let target = ImmichTarget::new(
            "http://127.0.0.1:9999".to_string(),
            "test-key".to_string(),
            RateLimiter::new(50.0, 0),
        );

        // 1. Offline asset blocked
        let offline_group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-offline".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "w1".to_string(),
                    original_file_name: "IMG_1.JPG".to_string(),
                    asset_type: Some("IMAGE".to_string()),
                    is_offline: true,
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "l1".to_string(),
                    original_file_name: "IMG_2.JPG".to_string(),
                    asset_type: Some("IMAGE".to_string()),
                    ..Default::default()
                },
            ],
        };
        let err_off = stack_verified_duplicate_group(&target, &offline_group, None, None)
            .await
            .unwrap_err();
        assert!(err_off.to_string().contains("오프라인"));

        // 2. Mixed media kind (IMAGE + VIDEO) blocked
        let mixed_group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-mixed".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "w1".to_string(),
                    original_file_name: "IMG_1.JPG".to_string(),
                    asset_type: Some("IMAGE".to_string()),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "v1".to_string(),
                    original_file_name: "VID_1.MP4".to_string(),
                    asset_type: Some("VIDEO".to_string()),
                    ..Default::default()
                },
            ],
        };
        let err_mix = stack_verified_duplicate_group(&target, &mixed_group, None, None)
            .await
            .unwrap_err();
        assert!(err_mix.to_string().contains("미디어 타입 불일치"));

        // 3. Optimistic lock mismatch on expected_winner_id and expected_loser_ids
        let normal_group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-lock".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "w1".to_string(),
                    original_file_name: "IMG_1.DNG".to_string(),
                    asset_type: Some("IMAGE".to_string()),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "l1".to_string(),
                    original_file_name: "IMG_2.JPG".to_string(),
                    asset_type: Some("IMAGE".to_string()),
                    ..Default::default()
                },
            ],
        };
        let err_w = stack_verified_duplicate_group(&target, &normal_group, Some("w-other"), None)
            .await
            .unwrap_err();
        assert!(err_w.to_string().contains("대표(Winner)가 변경"));

        let err_l = stack_verified_duplicate_group(
            &target,
            &normal_group,
            Some("w1"),
            Some(&["l-other".to_string()]),
        )
        .await
        .unwrap_err();
        assert!(err_l.to_string().contains("구성 자산이 변경"));
    }
}
