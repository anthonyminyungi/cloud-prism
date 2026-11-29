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
    parse_immich_duration_secs, DuplicateGroupEvaluation, ImmichDuplicateAssetDto, ImmichTarget,
};
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateMergeReport {
    pub generated_at: String,
    pub immich_url: String,
    pub dry_run: bool,
    pub summary: DuplicateMergeSummary,
    pub entries: Vec<DuplicateMergeGroupEntry>,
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

        for entry in &self.entries {
            match entry.verdict {
                DuplicateMergeVerdict::ReadyToMerge => ready_groups += 1,
                DuplicateMergeVerdict::PartialHold => partial_hold_groups += 1,
                DuplicateMergeVerdict::HeldBack => held_back_groups += 1,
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
                DuplicateMergeResolution::Dismissed => dismissed_groups += 1,
            }
            if entry.resolution != DuplicateMergeResolution::Dismissed {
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
        // Dismiss never touches Immich PostgreSQL; allow even if unofficial DB is unavailable.
        DuplicateMergeSingleAction::Dismiss => None,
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
    let (new_resolution, renamed_to) = match action {
        DuplicateMergeSingleAction::Dismiss => {
            immich_target.dismiss_duplicate_group(clean_id).await?;
            (DuplicateMergeResolution::Dismissed, None)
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
                let actual_set: HashSet<&str> =
                    plan.losers.iter().map(|l| l.id.trim()).collect();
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

            (DuplicateMergeResolution::Merged, renamed_to)
        }
    };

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
                entry.resolution = new_resolution;
                if new_resolution == DuplicateMergeResolution::Merged {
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
                }
                updated_entry = Some(entry.clone());
            }
            report.recompute_summary();
            updated_summary = Some(report.summary.clone());
            report_snapshot = Some(report.clone());
        }
    }

    if let Some(ref snapshot) = report_snapshot {
        if let Err(err) =
            save_duplicate_merge_report(&cfg.duplicate_merge_report_path(), snapshot)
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
        resolution: new_resolution,
        entry: updated_entry,
        summary: updated_summary,
    })
}
