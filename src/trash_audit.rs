use crate::config::AppConfig;
use crate::limiter::RateLimiter;
use crate::state::{AppState, JobState, LogLevel};
use crate::targets::immich::{
    asset_capture_epoch_secs, asset_capture_iso, asset_exif_capture_iso, format_quality_tier,
    has_camera_exif, normalize_filename_stem, normalized_asset_media_kind, ImmichDuplicateAssetDto,
    ImmichTarget, SmartSearchOutcome,
};
pub use crate::visual::{
    build_ordered_stack_asset_ids, burst_frame_sort_key, compare_signatures,
    decode_high_res_image_signature, decode_image_signature, detect_burst_metadata_mismatch,
    detect_burst_metadata_mismatch_with_exif, evaluate_burst_sequence_candidate,
    is_aspect_ratio_compatible, verify_pair_high_res_preview, verify_ultra_strict_burst_override,
    verify_visual_duplicate_pair, verify_visual_duplicate_video_pair, BurstFrameInput,
    HighResPreviewOutcome, ImageSignature, VisualSimilarity,
};
use crate::visual::{
    collect_secondary_visual_guard_violations, SecondaryVisualGuardViolation,
    SAFE_MAX_DHASH_DISTANCE, SAFE_MIN_RGB_CORRELATION,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

const SEARCH_PAGE_SIZE: u32 = 500;
const SMART_SEARCH_TOP_K: u32 = 5;
const MAX_CANDIDATES_PER_TRASHED: usize = 8;
const MAX_DUPLICATE_ID_INITIAL_CANDIDATES: usize = 3;
const MAX_SMART_SEARCH_INITIAL_CANDIDATES: usize = 3;
const VERIFY_CHUNK_SIZE: usize = 16;
const VERIFY_CONCURRENCY: usize = 4;
const DELETE_CHUNK_SIZE: usize = 100;

const REVIEW_MAX_DHASH_DISTANCE: u32 = 14;
const REVIEW_MIN_RGB_CORRELATION: f32 = 0.85;
const DUP_ID_REVIEW_MAX_DHASH_DISTANCE: u32 = 16;
const DUP_ID_REVIEW_MIN_RGB_CORRELATION: f32 = 0.70;
const RESOLUTION_DOWNGRADE_RATIO: f64 = 1.15;

pub const TRASH_AUDIT_POLICY_VERSION: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrashAuditVerdict {
    SafeDuplicate,
    NeedsReview,
    NoMatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrashAuditResolution {
    Pending,
    Deleted,
    Restored,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateSource {
    DuplicateId,
    SmartSearch,
    FilenameStem,
    CaptureTime,
}

impl CandidateSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            CandidateSource::DuplicateId => "duplicate_id",
            CandidateSource::SmartSearch => "smart_search",
            CandidateSource::FilenameStem => "filename_stem",
            CandidateSource::CaptureTime => "capture_time",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrashAuditAssetSummary {
    pub id: String,
    pub original_file_name: String,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub file_size: Option<i64>,
    pub capture_time: Option<String>,
    pub duplicate_id: Option<String>,
}

impl TrashAuditAssetSummary {
    pub fn from_dto(asset: &ImmichDuplicateAssetDto) -> Self {
        let exif = asset.exif_info.as_ref();
        Self {
            id: asset.id.clone(),
            original_file_name: asset.original_file_name.clone(),
            width: exif.and_then(|e| e.exif_image_width),
            height: exif.and_then(|e| e.exif_image_height),
            file_size: exif.and_then(|e| e.file_size_in_byte),
            capture_time: asset_capture_iso(asset),
            duplicate_id: asset
                .duplicate_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        }
    }

    pub fn from_active_meta(meta: &ActiveImageMeta) -> Self {
        Self {
            id: meta.id.clone(),
            original_file_name: meta.original_file_name.clone(),
            width: meta.width,
            height: meta.height,
            file_size: meta.file_size,
            capture_time: meta.capture_time.clone(),
            duplicate_id: meta.duplicate_id.clone(),
        }
    }

    fn pixel_count(&self) -> u128 {
        match (self.width, self.height) {
            (Some(w), Some(h)) if w > 0 && h > 0 => (w as u128) * (h as u128),
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrashAuditSummary {
    pub total_trashed_images: u64,
    pub skipped_videos: u64,
    pub safe_duplicate: u64,
    pub needs_review: u64,
    pub no_match: u64,
    pub pending_safe_duplicate: u64,
    pub deleted_count: u64,
    pub restored_count: u64,
    pub smart_search_hits: u64,
    pub smart_search_fallback: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrashAuditEntry {
    pub trashed: TrashAuditAssetSummary,
    pub matched: Option<TrashAuditAssetSummary>,
    pub verdict: TrashAuditVerdict,
    pub resolution: TrashAuditResolution,
    pub match_source: Option<String>,
    pub dhash_distance: Option<u32>,
    pub similarity_score: Option<f32>,
    pub chroma_mae: Option<f32>,
    #[serde(default)]
    pub max_patch_mae: Option<f32>,
    #[serde(default)]
    pub p98_luma_diff: Option<f32>,
    pub aspect_ratio_diff: Option<f64>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrashAuditReport {
    pub generated_at: String,
    pub immich_url: String,
    #[serde(default)]
    pub policy_version: u32,
    pub summary: TrashAuditSummary,
    pub entries: Vec<TrashAuditEntry>,
}

impl TrashAuditReport {
    pub fn recompute_summary(&mut self) {
        let mut safe_duplicate = 0u64;
        let mut needs_review = 0u64;
        let mut no_match = 0u64;
        let mut pending_safe_duplicate = 0u64;
        let mut deleted_count = 0u64;
        let mut restored_count = 0u64;

        for entry in &self.entries {
            match entry.verdict {
                TrashAuditVerdict::SafeDuplicate => {
                    safe_duplicate += 1;
                    if entry.resolution == TrashAuditResolution::Pending {
                        pending_safe_duplicate += 1;
                    }
                }
                TrashAuditVerdict::NeedsReview => needs_review += 1,
                TrashAuditVerdict::NoMatch => no_match += 1,
            }
            match entry.resolution {
                TrashAuditResolution::Deleted => deleted_count += 1,
                TrashAuditResolution::Restored => restored_count += 1,
                TrashAuditResolution::Pending => {}
            }
        }

        self.summary.total_trashed_images = self.entries.len() as u64;
        self.summary.safe_duplicate = safe_duplicate;
        self.summary.needs_review = needs_review;
        self.summary.no_match = no_match;
        self.summary.pending_safe_duplicate = pending_safe_duplicate;
        self.summary.deleted_count = deleted_count;
        self.summary.restored_count = restored_count;
    }
}

#[derive(Debug, Clone)]
pub struct ActiveImageMeta {
    pub id: String,
    pub original_file_name: String,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub file_size: Option<i64>,
    pub capture_time: Option<String>,
    pub exif_capture_time: Option<String>,
    pub has_camera_exif: bool,
    pub capture_epoch: Option<i64>,
    pub duplicate_id: Option<String>,
    pub format_tier: u8,
}

impl ActiveImageMeta {
    pub fn from_dto(asset: &ImmichDuplicateAssetDto) -> Self {
        let exif = asset.exif_info.as_ref();
        Self {
            id: asset.id.clone(),
            original_file_name: asset.original_file_name.clone(),
            width: exif.and_then(|e| e.exif_image_width),
            height: exif.and_then(|e| e.exif_image_height),
            file_size: exif.and_then(|e| e.file_size_in_byte),
            capture_time: asset_capture_iso(asset),
            exif_capture_time: asset_exif_capture_iso(asset),
            has_camera_exif: has_camera_exif(asset),
            capture_epoch: asset_capture_epoch_secs(asset),
            duplicate_id: asset
                .duplicate_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            format_tier: format_quality_tier(&asset.original_file_name),
        }
    }
}

pub fn check_quality_regression(
    trashed: &TrashAuditAssetSummary,
    matched: &TrashAuditAssetSummary,
) -> (bool, bool) {
    let trashed_px = trashed.pixel_count();
    let matched_px = matched.pixel_count();
    let resolution_downgrade = trashed_px > 0
        && matched_px > 0
        && (trashed_px as f64) > (matched_px as f64) * RESOLUTION_DOWNGRADE_RATIO;

    let raw_downgrade = format_quality_tier(&trashed.original_file_name) == 4
        && format_quality_tier(&matched.original_file_name) < 4;

    (resolution_downgrade, raw_downgrade)
}

pub fn classify_candidate_match(
    trashed: &TrashAuditAssetSummary,
    matched: &TrashAuditAssetSummary,
    sim: VisualSimilarity,
    has_duplicate_id_candidate: bool,
) -> (TrashAuditVerdict, String) {
    classify_candidate_match_with_exif(
        trashed,
        trashed.capture_time.as_deref(),
        true,
        matched,
        matched.capture_time.as_deref(),
        true,
        sim,
        has_duplicate_id_candidate,
    )
}

#[allow(clippy::too_many_arguments)]
fn classify_candidate_match_with_exif(
    trashed: &TrashAuditAssetSummary,
    trashed_exif_capture: Option<&str>,
    trashed_has_camera_exif: bool,
    matched: &TrashAuditAssetSummary,
    matched_exif_capture: Option<&str>,
    matched_has_camera_exif: bool,
    sim: VisualSimilarity,
    has_duplicate_id_candidate: bool,
) -> (TrashAuditVerdict, String) {
    let (verdict, reason, _) = classify_candidate_match_detailed(
        trashed,
        trashed_exif_capture,
        trashed_has_camera_exif,
        matched,
        matched_exif_capture,
        matched_has_camera_exif,
        sim,
        has_duplicate_id_candidate,
    );
    (verdict, reason)
}

#[allow(clippy::too_many_arguments)]
fn classify_candidate_match_detailed(
    trashed: &TrashAuditAssetSummary,
    trashed_exif_capture: Option<&str>,
    trashed_has_camera_exif: bool,
    matched: &TrashAuditAssetSummary,
    matched_exif_capture: Option<&str>,
    matched_has_camera_exif: bool,
    sim: VisualSimilarity,
    has_duplicate_id_candidate: bool,
) -> (TrashAuditVerdict, String, Option<String>) {
    let (resolution_downgrade, raw_downgrade) = check_quality_regression(trashed, matched);
    let display_sim_pct = (sim.rgb_correlation.clamp(0.0, 1.0)) * 100.0;

    if sim.low_variance_warning {
        return (
            TrashAuditVerdict::NeedsReview,
            format!(
                "단색 또는 저대비 이미지로 상관계수 산출 불가 — 수동 확인 필요 (dHash {}/64)",
                sim.dhash_distance
            ),
            None,
        );
    }

    let visual_base_pass = sim.dhash_distance <= SAFE_MAX_DHASH_DISTANCE
        && sim.rgb_correlation >= SAFE_MIN_RGB_CORRELATION;

    let mut downgrade_reasons: Vec<String> = Vec::new();
    if raw_downgrade {
        downgrade_reasons.push("화질 역전 우려(휴지통이 RAW 원본, 보관본은 일반 포맷)".to_string());
    }
    if resolution_downgrade {
        downgrade_reasons.push("화질 역전 우려(휴지통 사진이 보관본보다 고해상도)".to_string());
    }
    for violation in collect_secondary_visual_guard_violations(&sim) {
        let msg = match violation {
            SecondaryVisualGuardViolation::AspectRatio(v) => {
                format!("종횡비 차이({:.1}%)로 크롭본 의심", v * 100.0)
            }
            SecondaryVisualGuardViolation::ColorMae(v) => {
                format!("밝기·노출 차이({:.3})로 노출 브라켓·밝기 보정본 의심", v)
            }
            SecondaryVisualGuardViolation::ChromaMae(v) => {
                format!("색상·채도 차이({:.3})로 흑백 변환 또는 색보정본 의심", v)
            }
            SecondaryVisualGuardViolation::PatchChromaMae(v) => {
                format!("국소 영역 색상·마킹 차이({:.2}) 감지", v)
            }
            SecondaryVisualGuardViolation::PatchLumaMae(v) => {
                format!("국소 영역 세부·텍스트 차이({:.1}%) 감지", v * 100.0)
            }
            SecondaryVisualGuardViolation::P98LumaDiff(v) => {
                format!("미세 변화(상위2% {:.1}%) 감지", v * 100.0)
            }
        };
        downgrade_reasons.push(msg);
    }
    let non_burst_downgrades = downgrade_reasons.len();
    let burst_reason_opt = detect_burst_metadata_mismatch_with_exif(
        &trashed.original_file_name,
        trashed_exif_capture,
        trashed_has_camera_exif,
        &matched.original_file_name,
        matched_exif_capture,
        matched_has_camera_exif,
    );
    if let Some(ref burst_reason) = burst_reason_opt {
        downgrade_reasons.push(burst_reason.clone());
    }

    if visual_base_pass {
        if downgrade_reasons.is_empty() {
            return (
                TrashAuditVerdict::SafeDuplicate,
                format!(
                    "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 (유사도 {:.1}%, dHash {}/64)",
                    display_sim_pct, sim.dhash_distance
                ),
                None,
            );
        } else {
            let burst_only = if non_burst_downgrades == 0 {
                burst_reason_opt
            } else {
                None
            };
            return (
                TrashAuditVerdict::NeedsReview,
                format!(
                    "시각 유사도 통과({:.1}%)했으나 보호 가드로 보류: {}",
                    display_sim_pct,
                    downgrade_reasons.join(" · ")
                ),
                burst_only,
            );
        }
    }

    if sim.dhash_distance <= REVIEW_MAX_DHASH_DISTANCE
        || sim.rgb_correlation >= REVIEW_MIN_RGB_CORRELATION
    {
        if !downgrade_reasons.is_empty() {
            return (
                TrashAuditVerdict::NeedsReview,
                format!(
                    "보호 가드 감지({}) — 좌우 비교 후 직접 판단 필요 (유사도 {:.1}%, dHash {}/64)",
                    downgrade_reasons.join(" · "),
                    display_sim_pct,
                    sim.dhash_distance
                ),
                None,
            );
        }
        return (
            TrashAuditVerdict::NeedsReview,
            format!(
                "중간 유사도 구간 — 좌우 비교 후 직접 판단 필요 (유사도 {:.1}%, dHash {}/64)",
                display_sim_pct, sim.dhash_distance
            ),
            None,
        );
    }

    if has_duplicate_id_candidate
        && (sim.dhash_distance <= DUP_ID_REVIEW_MAX_DHASH_DISTANCE
            || sim.rgb_correlation >= DUP_ID_REVIEW_MIN_RGB_CORRELATION)
    {
        return (
            TrashAuditVerdict::NeedsReview,
            format!(
                "Immich duplicateId 일치 후보가 있으나 시각 유사도 기준 미달 (유사도 {:.1}%, dHash {}/64)",
                display_sim_pct, sim.dhash_distance
            ),
            None,
        );
    }

    (
        TrashAuditVerdict::NoMatch,
        format!(
            "보관함에 시각적으로 일치하는 사진이 없습니다 (최고 유사도 {:.1}%, dHash {}/64 — 직접 삭제한 단독 사진일 수 있음)",
            display_sim_pct, sim.dhash_distance
        ),
        None,
    )
}

pub fn load_report(path: &Path) -> Option<TrashAuditReport> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn save_report(path: &Path, report: &TrashAuditReport) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = path.with_extension("json.tmp");
    let json_bytes = serde_json::to_vec_pretty(report)?;
    std::fs::write(&tmp_path, json_bytes)?;
    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(anyhow!("역검증 리포트 저장 실패: {}", err));
    }
    Ok(())
}

pub fn is_valid_asset_id_param(asset_id: &str) -> bool {
    let trimmed = asset_id.trim();
    !trimmed.is_empty()
        && trimmed.len() <= 128
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

struct ActiveImageIndex {
    by_id: HashMap<String, ActiveImageMeta>,
    by_duplicate_id: HashMap<String, Vec<String>>,
    by_stem: HashMap<String, Vec<String>>,
    by_time_bucket: HashMap<i64, Vec<String>>,
    offline_ids: HashSet<String>,
}

impl ActiveImageIndex {
    fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            by_duplicate_id: HashMap::new(),
            by_stem: HashMap::new(),
            by_time_bucket: HashMap::new(),
            offline_ids: HashSet::new(),
        }
    }

    fn record_offline(&mut self, id: String) {
        let trimmed = id.trim();
        if !trimmed.is_empty() {
            self.offline_ids.insert(trimmed.to_string());
        }
    }

    fn insert(&mut self, meta: ActiveImageMeta) {
        if meta.id.trim().is_empty() || self.by_id.contains_key(&meta.id) {
            return;
        }
        let id = meta.id.clone();
        if let Some(ref dup_id) = meta.duplicate_id {
            self.by_duplicate_id
                .entry(dup_id.clone())
                .or_default()
                .push(id.clone());
        }
        let stem = normalize_filename_stem(&meta.original_file_name);
        if stem.len() >= 4 {
            self.by_stem.entry(stem).or_default().push(id.clone());
        }
        if let Some(epoch) = meta.capture_epoch {
            let bucket = epoch.div_euclid(10);
            self.by_time_bucket
                .entry(bucket)
                .or_default()
                .push(id.clone());
        }
        self.by_id.insert(id, meta);
    }
}

async fn get_or_fetch_signature(
    immich_target: &ImmichTarget,
    asset_id: &str,
    cache: &RwLock<HashMap<String, Option<ImageSignature>>>,
) -> Option<ImageSignature> {
    {
        let guard = cache.read().await;
        if let Some(cached) = guard.get(asset_id) {
            return cached.clone();
        }
    }

    let sig = match immich_target.fetch_thumbnail_bytes(asset_id).await {
        Ok(Some((bytes, _ct))) => {
            tokio::task::spawn_blocking(move || decode_image_signature(&bytes))
                .await
                .ok()
                .flatten()
        }
        _ => None,
    };

    cache
        .write()
        .await
        .insert(asset_id.to_string(), sig.clone());
    sig
}

fn verdict_rank_with_burst(verdict: TrashAuditVerdict, burst_only: bool) -> u8 {
    match verdict {
        TrashAuditVerdict::SafeDuplicate => 3,
        TrashAuditVerdict::NeedsReview if burst_only => 2,
        TrashAuditVerdict::NeedsReview => 1,
        TrashAuditVerdict::NoMatch => 0,
    }
}

#[cfg(test)]
fn is_better_candidate_match(
    cand_verdict: TrashAuditVerdict,
    cand_sim: &VisualSimilarity,
    cand_meta: &ActiveImageMeta,
    best_verdict: TrashAuditVerdict,
    best_sim: &VisualSimilarity,
    best_meta: &ActiveImageMeta,
) -> bool {
    is_better_candidate_match_with_burst_rank(
        cand_verdict,
        false,
        cand_sim,
        cand_meta,
        best_verdict,
        false,
        best_sim,
        best_meta,
    )
}

#[allow(clippy::too_many_arguments)]
fn is_better_candidate_match_with_burst_rank(
    cand_verdict: TrashAuditVerdict,
    cand_burst_only: bool,
    cand_sim: &VisualSimilarity,
    cand_meta: &ActiveImageMeta,
    best_verdict: TrashAuditVerdict,
    best_burst_only: bool,
    best_sim: &VisualSimilarity,
    best_meta: &ActiveImageMeta,
) -> bool {
    let vr_c = verdict_rank_with_burst(cand_verdict, cand_burst_only);
    let vr_b = verdict_rank_with_burst(best_verdict, best_burst_only);
    if vr_c != vr_b {
        return vr_c > vr_b;
    }
    if (cand_sim.rgb_correlation - best_sim.rgb_correlation).abs() > 1e-5 {
        return cand_sim.rgb_correlation > best_sim.rgb_correlation;
    }
    if cand_sim.dhash_distance != best_sim.dhash_distance {
        return cand_sim.dhash_distance < best_sim.dhash_distance;
    }
    if (cand_sim.color_mae - best_sim.color_mae).abs() > 1e-5 {
        return cand_sim.color_mae < best_sim.color_mae;
    }
    if (cand_sim.chroma_mae - best_sim.chroma_mae).abs() > 1e-5 {
        return cand_sim.chroma_mae < best_sim.chroma_mae;
    }
    if (cand_sim.max_patch_mae - best_sim.max_patch_mae).abs() > 1e-5 {
        return cand_sim.max_patch_mae < best_sim.max_patch_mae;
    }
    if (cand_sim.p98_luma_diff - best_sim.p98_luma_diff).abs() > 1e-5 {
        return cand_sim.p98_luma_diff < best_sim.p98_luma_diff;
    }
    let cand_px = TrashAuditAssetSummary::from_active_meta(cand_meta).pixel_count();
    let best_px = TrashAuditAssetSummary::from_active_meta(best_meta).pixel_count();
    if cand_px != best_px {
        return cand_px > best_px;
    }
    cand_meta.format_tier > best_meta.format_tier
}

fn asset_aspect_ratio_opt(width: Option<i64>, height: Option<i64>) -> Option<f64> {
    match (width, height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some((w as f64) / (h as f64)),
        _ => None,
    }
}

/// Orders `duplicateId` group members so matching filename stems, closest capture times, and
/// matching aspect ratios are evaluated before arbitrary members of a large chained group.
fn prioritize_duplicate_id_candidates<'a>(
    ids: &[String],
    active_index: &'a ActiveImageIndex,
    trashed_id: &str,
    trashed_stem: &str,
    trashed_epoch: Option<i64>,
    trashed_aspect_ratio: Option<f64>,
) -> Vec<&'a ActiveImageMeta> {
    let mut metas: Vec<&'a ActiveImageMeta> = ids
        .iter()
        .filter(|cid| cid.as_str() != trashed_id)
        .filter_map(|cid| active_index.by_id.get(cid))
        .collect();

    metas.sort_by_cached_key(|m| {
        let stem_rank = if trashed_stem.len() >= 4
            && normalize_filename_stem(&m.original_file_name) == trashed_stem
        {
            0u8
        } else {
            1u8
        };
        let time_diff = match (trashed_epoch, m.capture_epoch) {
            (Some(t), Some(c)) => t.abs_diff(c),
            _ => u64::MAX,
        };
        let ar_diff_milli = match (
            trashed_aspect_ratio,
            asset_aspect_ratio_opt(m.width, m.height),
        ) {
            (Some(ta), Some(ca)) if ta.is_finite() && ta > 0.0 && ca.is_finite() && ca > 0.0 => {
                (((ta - ca).abs() / ta.max(ca).max(1e-9)) * 1000.0).round() as u32
            }
            _ => u32::MAX,
        };
        (stem_rank, time_diff, ar_diff_milli, m.id.clone())
    });

    metas
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_single_trashed_image(
    immich_target: &ImmichTarget,
    trashed: &ImmichDuplicateAssetDto,
    active_index: &ActiveImageIndex,
    sig_cache: &RwLock<HashMap<String, Option<ImageSignature>>>,
    smart_hits: &AtomicU64,
    smart_fallback: &AtomicU64,
) -> TrashAuditEntry {
    let trashed_summary = TrashAuditAssetSummary::from_dto(trashed);
    let trashed_epoch = asset_capture_epoch_secs(trashed);
    let trashed_stem = normalize_filename_stem(&trashed.original_file_name);
    let trashed_aspect_ratio =
        asset_aspect_ratio_opt(trashed_summary.width, trashed_summary.height);

    let mut candidates: Vec<(ActiveImageMeta, CandidateSource)> = Vec::new();
    let mut seen_cand_ids: HashSet<String> = HashSet::new();
    seen_cand_ids.insert(trashed.id.clone());
    let mut overflow_dup_candidates: Vec<&ActiveImageMeta> = Vec::new();
    let mut overflow_smart_candidates: Vec<ActiveImageMeta> = Vec::new();

    // 1. Immich duplicateId match (capped initially so SmartSearch / Stem / Time still get slots)
    if let Some(ref dup_id) = trashed_summary.duplicate_id {
        if let Some(ids) = active_index.by_duplicate_id.get(dup_id) {
            let prioritized = prioritize_duplicate_id_candidates(
                ids,
                active_index,
                &trashed.id,
                &trashed_stem,
                trashed_epoch,
                trashed_aspect_ratio,
            );
            let mut dup_added = 0usize;
            for meta in prioritized {
                if dup_added < MAX_DUPLICATE_ID_INITIAL_CANDIDATES
                    && candidates.len() < MAX_CANDIDATES_PER_TRASHED
                {
                    if seen_cand_ids.insert(meta.id.clone()) {
                        candidates.push((meta.clone(), CandidateSource::DuplicateId));
                        dup_added += 1;
                    }
                } else {
                    overflow_dup_candidates.push(meta);
                }
            }
        }
    }

    // 2. Immich Smart Search reverse lookup (CLIP embedding, capped initially so Stem / Time keep slots)
    match immich_target
        .search_smart_by_asset_id(&trashed.id, SMART_SEARCH_TOP_K)
        .await
    {
        Ok(SmartSearchOutcome::Hits(items)) => {
            let mut valid_hits = 0usize;
            let mut smart_added = 0usize;
            for item in items {
                let item_id = item.id.trim();
                if item_id.is_empty() || item_id == trashed.id.trim() {
                    continue;
                }
                if item.is_trashed
                    || item.is_offline
                    || active_index.offline_ids.contains(item_id)
                    || normalized_asset_media_kind(&item) != "IMAGE"
                {
                    continue;
                }
                valid_hits += 1;
                let meta = active_index
                    .by_id
                    .get(item_id)
                    .cloned()
                    .unwrap_or_else(|| ActiveImageMeta::from_dto(&item));
                if smart_added < MAX_SMART_SEARCH_INITIAL_CANDIDATES
                    && candidates.len() < MAX_CANDIDATES_PER_TRASHED
                {
                    if seen_cand_ids.insert(item_id.to_string()) {
                        candidates.push((meta, CandidateSource::SmartSearch));
                        smart_added += 1;
                    }
                } else if !seen_cand_ids.contains(item_id) {
                    overflow_smart_candidates.push(meta);
                }
            }
            if valid_hits > 0 {
                smart_hits.fetch_add(1, Ordering::Relaxed);
            } else {
                smart_fallback.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(SmartSearchOutcome::UnsupportedOrEmpty) | Err(_) => {
            smart_fallback.fetch_add(1, Ordering::Relaxed);
        }
    }

    // 3. Filename stem + capture timestamp fallback
    if candidates.len() < MAX_CANDIDATES_PER_TRASHED && trashed_stem.len() >= 4 {
        if let Some(ids) = active_index.by_stem.get(&trashed_stem) {
            for cid in ids {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if let Some(meta) = active_index.by_id.get(cid) {
                    let time_close = matches!(
                        (trashed_epoch, meta.capture_epoch),
                        (Some(a), Some(b)) if (a - b).abs() <= 86_400
                    );
                    if (time_close || trashed_stem.len() >= 16) && seen_cand_ids.insert(cid.clone())
                    {
                        candidates.push((meta.clone(), CandidateSource::FilenameStem));
                    }
                }
            }
        }
    }

    // 4. Same capture timestamp fallback (<= 5 seconds)
    if candidates.len() < MAX_CANDIDATES_PER_TRASHED {
        if let Some(epoch) = trashed_epoch {
            let bucket = epoch.div_euclid(10);
            for b in (bucket - 1)..=(bucket + 1) {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if let Some(ids) = active_index.by_time_bucket.get(&b) {
                    for cid in ids {
                        if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                            break;
                        }
                        if let Some(meta) = active_index.by_id.get(cid) {
                            if let Some(c_epoch) = meta.capture_epoch {
                                if (epoch - c_epoch).abs() <= 5 && seen_cand_ids.insert(cid.clone())
                                {
                                    candidates.push((meta.clone(), CandidateSource::CaptureTime));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 5. Backfill remaining candidate slots with overflow SmartSearch then duplicateId members
    for meta in overflow_smart_candidates {
        if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
            break;
        }
        if seen_cand_ids.insert(meta.id.clone()) {
            candidates.push((meta, CandidateSource::SmartSearch));
        }
    }
    for meta in overflow_dup_candidates {
        if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
            break;
        }
        if seen_cand_ids.insert(meta.id.clone()) {
            candidates.push((meta.clone(), CandidateSource::DuplicateId));
        }
    }

    // Decode trashed image thumbnail signature
    let trashed_sig = match immich_target.fetch_thumbnail_bytes(&trashed.id).await {
        Ok(Some((bytes, _ct))) => {
            tokio::task::spawn_blocking(move || decode_image_signature(&bytes))
                .await
                .ok()
                .flatten()
        }
        _ => None,
    };

    let Some(t_sig) = trashed_sig else {
        let fallback_matched = candidates
            .first()
            .map(|(m, _)| TrashAuditAssetSummary::from_active_meta(m));
        let fallback_source = candidates.first().map(|(_, s)| s.as_str().to_string());
        return TrashAuditEntry {
            trashed: trashed_summary,
            matched: fallback_matched,
            verdict: TrashAuditVerdict::NeedsReview,
            resolution: TrashAuditResolution::Pending,
            match_source: fallback_source,
            dhash_distance: None,
            similarity_score: None,
            chroma_mae: None,
            max_patch_mae: None,
            p98_luma_diff: None,
            aspect_ratio_diff: None,
            reason: "휴지통 사진 썸네일 조회 또는 디코딩 실패 — 자동 삭제 보류".to_string(),
        };
    };

    if candidates.is_empty() {
        return TrashAuditEntry {
            trashed: trashed_summary,
            matched: None,
            verdict: TrashAuditVerdict::NoMatch,
            resolution: TrashAuditResolution::Pending,
            match_source: None,
            dhash_distance: None,
            similarity_score: None,
            chroma_mae: None,
            max_patch_mae: None,
            p98_luma_diff: None,
            aspect_ratio_diff: None,
            reason: "보관함에 유사한 활성 사진이 없습니다 (직접 삭제한 단독 사진일 수 있음)"
                .to_string(),
        };
    }

    let trashed_exif_capture = asset_exif_capture_iso(trashed);
    let trashed_has_cam_exif = has_camera_exif(trashed);

    let mut best: Option<(
        ActiveImageMeta,
        CandidateSource,
        VisualSimilarity,
        TrashAuditVerdict,
        String,
        Option<String>,
    )> = None;
    for (cand_meta, source) in &candidates {
        if let Some(c_sig) = get_or_fetch_signature(immich_target, &cand_meta.id, sig_cache).await {
            let sim = compare_signatures(&t_sig, &c_sig);
            let cand_summary = TrashAuditAssetSummary::from_active_meta(cand_meta);
            let is_dup_id_cand = *source == CandidateSource::DuplicateId
                || (trashed_summary.duplicate_id.is_some()
                    && trashed_summary.duplicate_id == cand_meta.duplicate_id);
            let (cand_verdict, cand_reason, cand_burst_only) = classify_candidate_match_detailed(
                &trashed_summary,
                trashed_exif_capture.as_deref(),
                trashed_has_cam_exif,
                &cand_summary,
                cand_meta.exif_capture_time.as_deref(),
                cand_meta.has_camera_exif,
                sim,
                is_dup_id_cand,
            );
            let replace = match &best {
                None => true,
                Some((best_meta, _, best_sim, best_verdict, _, best_burst_only)) => {
                    is_better_candidate_match_with_burst_rank(
                        cand_verdict,
                        cand_burst_only.is_some(),
                        &sim,
                        cand_meta,
                        *best_verdict,
                        best_burst_only.is_some(),
                        best_sim,
                        best_meta,
                    )
                }
            };
            if replace {
                best = Some((
                    cand_meta.clone(),
                    *source,
                    sim,
                    cand_verdict,
                    cand_reason,
                    cand_burst_only,
                ));
            }
        }
    }

    let Some((best_meta, best_source, best_sim, mut verdict, mut reason, burst_only_reason)) = best
    else {
        let fallback_matched = candidates
            .first()
            .map(|(m, _)| TrashAuditAssetSummary::from_active_meta(m));
        let fallback_source = candidates.first().map(|(_, s)| s.as_str().to_string());
        return TrashAuditEntry {
            trashed: trashed_summary,
            matched: fallback_matched,
            verdict: TrashAuditVerdict::NeedsReview,
            resolution: TrashAuditResolution::Pending,
            match_source: fallback_source,
            dhash_distance: None,
            similarity_score: None,
            chroma_mae: None,
            max_patch_mae: None,
            p98_luma_diff: None,
            aspect_ratio_diff: None,
            reason: "비교 후보 사진의 썸네일 조회 또는 디코딩 실패 — 자동 삭제 보류".to_string(),
        };
    };

    let matched_summary = TrashAuditAssetSummary::from_active_meta(&best_meta);
    let mut final_sim = best_sim;

    // 2nd-pass high-resolution preview verification (~1440px -> 256x256 8x8 + p98)
    // for SafeDuplicate candidates AND burst-metadata-only holds (ultra-strict override, fail-closed).
    if verdict == TrashAuditVerdict::SafeDuplicate {
        match verify_pair_high_res_preview(immich_target, &trashed.id, &best_meta.id).await {
            HighResPreviewOutcome::Passed(hi_sim) => {
                final_sim = hi_sim;
                reason = format!(
                    "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 · 고해상도 프리뷰 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                    hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                    hi_sim.dhash_distance
                );
            }
            HighResPreviewOutcome::Rejected(hi_sim, hi_reason) => {
                final_sim = hi_sim;
                verdict = TrashAuditVerdict::NeedsReview;
                reason = format!(
                    "1차 썸네일 통과 후 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                    hi_reason
                );
            }
            HighResPreviewOutcome::TransientError(err_msg) => {
                verdict = TrashAuditVerdict::NeedsReview;
                reason = format!(
                    "고해상도 프리뷰 정밀 검증 불가 — 안전을 위해 수동 확인으로 보류: {}",
                    err_msg
                );
            }
            HighResPreviewOutcome::PreviewUnavailable => {}
        }
    } else if let Some(b_reason) = burst_only_reason {
        match verify_pair_high_res_preview(immich_target, &trashed.id, &best_meta.id).await {
            HighResPreviewOutcome::Passed(hi_sim) => {
                final_sim = hi_sim;
                match verify_ultra_strict_burst_override(&hi_sim) {
                    Ok(()) => {
                        verdict = TrashAuditVerdict::SafeDuplicate;
                        reason = format!(
                            "활성 사진첩에 동일 보관본 생존 확인 · 연사 의심 메타데이터를 고해상도 프리뷰 초고정밀 픽셀 일치로 해제·통과 (유사도 {:.1}%, dHash {}/64, 최대패치 {:.1}%, 상위2% {:.1}%)",
                            hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                            hi_sim.dhash_distance,
                            hi_sim.max_patch_mae * 100.0,
                            hi_sim.p98_luma_diff * 100.0
                        );
                    }
                    Err(strict_err) => {
                        reason = format!(
                            "시각 유사도 통과({:.1}%)했으나 보호 가드로 보류: {} (고해상도 초고정밀 미달: {})",
                            hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                            b_reason,
                            strict_err
                        );
                    }
                }
            }
            HighResPreviewOutcome::Rejected(hi_sim, hi_reason) => {
                final_sim = hi_sim;
                reason = format!(
                    "{} · 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                    b_reason, hi_reason
                );
            }
            HighResPreviewOutcome::TransientError(err_msg) => {
                // Fail-closed: surface transient preview failure alongside the burst guard reason.
                reason = format!("{} · {}", b_reason, err_msg);
            }
            HighResPreviewOutcome::PreviewUnavailable => {
                // Fail-closed: never override burst metadata without a verified high-res preview.
                reason = format!("{} (고해상도 프리뷰 미제공으로 보류 유지)", b_reason);
            }
        }
    }

    TrashAuditEntry {
        trashed: trashed_summary,
        matched: Some(matched_summary),
        verdict,
        resolution: TrashAuditResolution::Pending,
        match_source: Some(best_source.as_str().to_string()),
        dhash_distance: Some(final_sim.dhash_distance),
        similarity_score: Some(final_sim.rgb_correlation.clamp(0.0, 1.0)),
        chroma_mae: Some(final_sim.chroma_mae),
        max_patch_mae: Some(final_sim.max_patch_mae),
        p98_luma_diff: Some(final_sim.p98_luma_diff),
        aspect_ratio_diff: Some(final_sim.aspect_ratio_diff),
        reason,
    }
}

async fn scan_and_build_trash_audit_report(
    state: &Arc<AppState>,
    config: &AppConfig,
    immich_target: &Arc<ImmichTarget>,
    limit: Option<u64>,
    mode_tag: &str,
) -> Result<Option<TrashAuditReport>> {
    state.begin_phase("repair", JobState::Scanning, 0).await;
    state
        .emit_event(
            "repair",
            JobState::Scanning,
            None,
            format!(
                "[{}] Immich 휴지통 자산 목록 수집을 시작합니다 (타임라인 + 보관함)...",
                mode_tag
            ),
        )
        .await;

    // 1a. Collect trashed assets across timeline & archive
    let mut seen_trashed_ids: HashSet<String> = HashSet::new();
    let mut trashed_images: Vec<ImmichDuplicateAssetDto> = Vec::new();
    let mut skipped_videos: u64 = 0;

    for vis in [None, Some("archive")] {
        let mut page: u32 = 1;
        loop {
            if state.is_stopping() {
                state
                    .finish_job(
                        "repair",
                        format!("[{}] 휴지통 조회 중 안전 일시정지되었습니다.", mode_tag),
                    )
                    .await;
                return Ok(None);
            }
            let (items, next_page) = immich_target
                .search_trashed_assets_page(page, SEARCH_PAGE_SIZE, vis)
                .await?;
            for asset in items {
                if !asset.is_trashed || asset.id.trim().is_empty() {
                    continue;
                }
                if !seen_trashed_ids.insert(asset.id.clone()) {
                    continue;
                }
                if normalized_asset_media_kind(&asset) == "IMAGE" {
                    trashed_images.push(asset);
                } else {
                    skipped_videos += 1;
                }
            }
            match next_page {
                Some(np) => page = np,
                None => break,
            }
        }
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        trashed_images.truncate(n as usize);
    }

    if trashed_images.is_empty() {
        let empty_report = TrashAuditReport {
            generated_at: Utc::now().to_rfc3339(),
            immich_url: config.immich_url.clone(),
            policy_version: TRASH_AUDIT_POLICY_VERSION,
            summary: TrashAuditSummary {
                skipped_videos,
                ..Default::default()
            },
            entries: Vec::new(),
        };
        let report_path = config.trash_audit_report_path();
        save_report(&report_path, &empty_report)?;
        *state.trash_audit_report.write().await = Some(empty_report.clone());
        return Ok(Some(empty_report));
    }

    state
        .emit_event(
            "repair",
            JobState::Scanning,
            None,
            format!(
                "[{}] 휴지통 사진 {}건 확인 (동영상 등 {}건 자동 삭제 제외). 활성 사진첩 인덱스를 구축합니다...",
                mode_tag,
                trashed_images.len(),
                skipped_videos
            ),
        )
        .await;

    // 1b. Collect active images across timeline + archive
    let mut active_index = ActiveImageIndex::new();
    for vis in [None, Some("archive")] {
        let mut page: u32 = 1;
        loop {
            if state.is_stopping() {
                state
                    .finish_job(
                        "repair",
                        format!(
                            "[{}] 활성 사진첩 인덱스 구축 중 안전 일시정지되었습니다.",
                            mode_tag
                        ),
                    )
                    .await;
                return Ok(None);
            }
            let (items, next_page) = immich_target
                .search_active_images_page(page, SEARCH_PAGE_SIZE, vis)
                .await?;
            for asset in items {
                let clean_id = asset.id.trim();
                if asset.is_trashed || clean_id.is_empty() {
                    continue;
                }
                if asset.is_offline {
                    active_index.record_offline(clean_id.to_string());
                    continue;
                }
                if normalized_asset_media_kind(&asset) != "IMAGE" {
                    continue;
                }
                active_index.insert(ActiveImageMeta::from_dto(&asset));
            }
            state
                .emit_progress_throttled("repair", JobState::Scanning, None, || {
                    format!(
                        "[{}] 활성 사진첩 인덱스 구축 중... ({}장 인덱싱)",
                        mode_tag,
                        active_index.by_id.len()
                    )
                })
                .await;
            match next_page {
                Some(np) => page = np,
                None => break,
            }
        }
    }

    let total_trashed = trashed_images.len() as u64;
    state
        .begin_phase("repair", JobState::Syncing, total_trashed)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[{}] 활성 사진 {}장 인덱싱 완료 — 휴지통 사진 {}건 시각·화질 역검증을 시작합니다...",
                mode_tag,
                active_index.by_id.len(),
                total_trashed
            ),
        )
        .await;

    let active_index = Arc::new(active_index);
    let sig_cache: Arc<RwLock<HashMap<String, Option<ImageSignature>>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let smart_hits = Arc::new(AtomicU64::new(0));
    let smart_fallback = Arc::new(AtomicU64::new(0));

    let mut entries: Vec<TrashAuditEntry> = Vec::with_capacity(trashed_images.len());

    for chunk in trashed_images.chunks(VERIFY_CHUNK_SIZE) {
        if state.is_stopping() {
            state
                .finish_job(
                    "repair",
                    format!(
                        "[{}] 역검증 스캔 중 안전 일시정지되었습니다 ({}/{}건 처리).",
                        mode_tag,
                        entries.len(),
                        total_trashed
                    ),
                )
                .await;
            return Ok(None);
        }

        let chunk_vec: Vec<ImmichDuplicateAssetDto> = chunk.to_vec();
        let chunk_entries: Vec<TrashAuditEntry> = stream::iter(chunk_vec)
            .map(|trashed_asset| {
                let target = Arc::clone(immich_target);
                let index = Arc::clone(&active_index);
                let cache = Arc::clone(&sig_cache);
                let hits = Arc::clone(&smart_hits);
                let fb = Arc::clone(&smart_fallback);
                async move {
                    evaluate_single_trashed_image(
                        &target,
                        &trashed_asset,
                        &index,
                        &cache,
                        &hits,
                        &fb,
                    )
                    .await
                }
            })
            .buffer_unordered(VERIFY_CONCURRENCY)
            .collect()
            .await;

        let last_name = chunk_entries
            .last()
            .map(|e| e.trashed.original_file_name.clone());
        let chunk_len = chunk_entries.len() as u64;
        entries.extend(chunk_entries);
        let done = state.processed_files.fetch_add(chunk_len, Ordering::SeqCst) + chunk_len;

        state
            .emit_progress_throttled("repair", JobState::Syncing, last_name, || {
                format!(
                    "[{}] 휴지통 사진 역검증 진행 중... ({}/{}건)",
                    mode_tag, done, total_trashed
                )
            })
            .await;
    }

    entries.sort_by(|a, b| {
        let rank = |v: TrashAuditVerdict| match v {
            TrashAuditVerdict::NeedsReview => 0u8,
            TrashAuditVerdict::NoMatch => 1u8,
            TrashAuditVerdict::SafeDuplicate => 2u8,
        };
        rank(a.verdict)
            .cmp(&rank(b.verdict))
            .then_with(|| {
                a.trashed
                    .original_file_name
                    .cmp(&b.trashed.original_file_name)
            })
            .then_with(|| a.trashed.id.cmp(&b.trashed.id))
    });

    let mut report = TrashAuditReport {
        generated_at: Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        policy_version: TRASH_AUDIT_POLICY_VERSION,
        summary: TrashAuditSummary {
            skipped_videos,
            smart_search_hits: smart_hits.load(Ordering::Relaxed),
            smart_search_fallback: smart_fallback.load(Ordering::Relaxed),
            ..Default::default()
        },
        entries,
    };
    report.recompute_summary();

    let report_path = config.trash_audit_report_path();
    save_report(&report_path, &report)?;
    *state.trash_audit_report.write().await = Some(report.clone());

    Ok(Some(report))
}

pub async fn run_audit_immich_trash_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    if config.immich_url.trim().is_empty() || config.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
        ));
    }

    let mode_tag = if dry_run {
        "휴지통 역검증 Dry-Run"
    } else {
        "휴지통 안전 중복 영구 삭제"
    };

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = Arc::new(ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter,
    ));

    // Decide whether to reuse existing report (execute mode without limit) or perform a fresh scan.
    // Never auto-reuse pre-upgrade reports (policy_version < TRASH_AUDIT_POLICY_VERSION) so legacy
    // loose-threshold SafeDuplicate verdicts cannot bypass strict burst/micro-shift guards.
    let existing_reusable = if !dry_run && limit.is_none() {
        let guard = state.trash_audit_report.read().await;
        guard.as_ref().and_then(|r| {
            let same_server = r
                .immich_url
                .trim()
                .trim_end_matches('/')
                .eq_ignore_ascii_case(config.immich_url.trim().trim_end_matches('/'));
            let policy_current = r.policy_version >= TRASH_AUDIT_POLICY_VERSION;
            let has_pending_safe = r.entries.iter().any(|e| {
                e.verdict == TrashAuditVerdict::SafeDuplicate
                    && e.resolution == TrashAuditResolution::Pending
            });
            if same_server && policy_current && has_pending_safe {
                Some(r.clone())
            } else {
                None
            }
        })
    } else {
        None
    };

    let mut report = if let Some(rep) = existing_reusable {
        state
            .emit_event(
                "repair",
                JobState::Deleting,
                None,
                format!(
                    "[{}] 저장된 역검증 리포트의 '중복 확인됨' 대기 항목 {}건을 대상으로 최종 생존 재확인 후 영구 삭제를 진행합니다.",
                    mode_tag, rep.summary.pending_safe_duplicate
                ),
            )
            .await;
        rep
    } else {
        match scan_and_build_trash_audit_report(&state, &config, &immich_target, limit, mode_tag)
            .await?
        {
            Some(rep) => rep,
            None => return Ok(0),
        }
    };

    if dry_run {
        let s = &report.summary;
        state
            .finish_job(
                "repair",
                format!(
                    "[{}] 완료 — 사진 {}건 스캔 · 중복 확인 {}건 · 확인 필요 {}건 · 유사본 없음(단독) {}건 · 동영상 제외 {}건 (Smart Search {}건 / 폴백 {}건)",
                    mode_tag,
                    s.total_trashed_images,
                    s.safe_duplicate,
                    s.needs_review,
                    s.no_match,
                    s.skipped_videos,
                    s.smart_search_hits,
                    s.smart_search_fallback
                ),
            )
            .await;
        return Ok(s.safe_duplicate);
    }

    // Execute bulk permanent delete for Pending SafeDuplicate entries ONLY
    let pending_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter_map(|(idx, e)| {
            if e.verdict == TrashAuditVerdict::SafeDuplicate
                && e.resolution == TrashAuditResolution::Pending
                && e.matched.is_some()
            {
                Some(idx)
            } else {
                None
            }
        })
        .collect();

    if pending_indices.is_empty() {
        state
            .finish_job(
                "repair",
                format!(
                    "[{}] 일괄 영구 삭제할 '중복 확인됨' 대기 항목이 없습니다 (동영상 제외 {}건).",
                    mode_tag, report.summary.skipped_videos
                ),
            )
            .await;
        return Ok(0);
    }

    let total_targets = pending_indices.len() as u64;
    state
        .begin_phase("repair", JobState::Deleting, total_targets)
        .await;

    let mut deleted_now = 0u64;
    let mut skipped_reverify = 0u64;
    let mut failed_batches = 0u64;
    let report_path = config.trash_audit_report_path();

    for idx_chunk in pending_indices.chunks(DELETE_CHUNK_SIZE) {
        if state.is_stopping() {
            state
                .finish_job(
                    "repair",
                    format!(
                        "[{}] 영구 삭제 중 안전 일시정지되었습니다 (삭제 {}건, 생존 재확인 보류 {}건).",
                        mode_tag, deleted_now, skipped_reverify
                    ),
                )
                .await;
            return Ok(deleted_now);
        }

        // Re-verify BOTH trashed asset state (still in Trash) AND matched active asset liveness immediately before force-deleting
        let mut verified_indices: Vec<usize> = Vec::new();
        let mut verified_ids: Vec<String> = Vec::new();

        for &entry_idx in idx_chunk {
            if state.is_stopping() {
                break;
            }
            let trashed_id = report.entries[entry_idx].trashed.id.clone();
            let matched_id = match report.entries[entry_idx].matched.as_ref() {
                Some(m) => m.id.clone(),
                None => {
                    skipped_reverify += 1;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
            };

            // 1. Verify target asset is still in Trash (never force-delete an asset externally restored by the user)
            match immich_target.get_asset_detail(&trashed_id).await {
                Ok(Some(t_detail)) if t_detail.is_trashed => {}
                Ok(Some(_)) => {
                    skipped_reverify += 1;
                    report.entries[entry_idx].resolution = TrashAuditResolution::Restored;
                    report.entries[entry_idx].reason =
                        "삭제 직전 재조회 결과 휴지통 사진이 이미 사진첩으로 복원되어 영구 삭제를 건너뛰었습니다"
                            .to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                Ok(None) => {
                    skipped_reverify += 1;
                    report.entries[entry_idx].resolution = TrashAuditResolution::Deleted;
                    report.entries[entry_idx].reason =
                        "삭제 직전 재조회 결과 이미 Immich에서 영구 삭제된 항목입니다".to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                Err(_) => {
                    skipped_reverify += 1;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
            }

            // 2. Verify matched surviving asset is still active and online (exists && !is_trashed && !is_offline)
            match immich_target.get_asset_detail(&matched_id).await {
                Ok(Some(detail)) if !detail.is_trashed && !detail.is_offline => {
                    verified_indices.push(entry_idx);
                    verified_ids.push(trashed_id);
                }
                Ok(Some(detail)) if detail.is_offline => {
                    skipped_reverify += 1;
                    report.entries[entry_idx].verdict = TrashAuditVerdict::NeedsReview;
                    report.entries[entry_idx].reason =
                        "삭제 직전 재조회 결과 매칭 보관본이 오프라인(손상) 상태여서 자동 삭제를 보류했습니다"
                            .to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
                Ok(_) => {
                    skipped_reverify += 1;
                    report.entries[entry_idx].verdict = TrashAuditVerdict::NeedsReview;
                    report.entries[entry_idx].reason =
                        "삭제 직전 재조회 결과 매칭 보관본이 휴지통 이동 또는 삭제되어 자동 삭제를 보류했습니다"
                            .to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
                Err(_) => {
                    skipped_reverify += 1;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
            }
        }

        if state.is_stopping() {
            report.recompute_summary();
            if let Err(err) = save_report(&report_path, &report) {
                state
                    .emit_warn(
                        "repair",
                        JobState::Deleting,
                        None,
                        format!("[{}] 리포트 저장 경고: {}", mode_tag, err),
                    )
                    .await;
            }
            *state.trash_audit_report.write().await = Some(report.clone());
            state
                .finish_job(
                    "repair",
                    format!(
                        "[{}] 영구 삭제 중 안전 일시정지되었습니다 (삭제 {}건, 생존 재확인 보류 {}건).",
                        mode_tag, deleted_now, skipped_reverify
                    ),
                )
                .await;
            return Ok(deleted_now);
        }

        if !verified_ids.is_empty() {
            match immich_target.delete_assets(&verified_ids).await {
                Ok(()) => {
                    let count = verified_indices.len() as u64;
                    for entry_idx in verified_indices {
                        report.entries[entry_idx].resolution = TrashAuditResolution::Deleted;
                    }
                    deleted_now += count;
                    state.processed_files.fetch_add(count, Ordering::SeqCst);
                }
                Err(err) => {
                    failed_batches += 1;
                    state
                        .emit_error(
                            "repair",
                            JobState::Deleting,
                            None,
                            format!(
                                "[{}] 영구 삭제 배치 실패 ({}건): {}",
                                mode_tag,
                                verified_ids.len(),
                                err
                            ),
                        )
                        .await;
                    state
                        .processed_files
                        .fetch_add(verified_ids.len() as u64, Ordering::SeqCst);
                }
            }
        }

        report.recompute_summary();
        if let Err(err) = save_report(&report_path, &report) {
            state
                .emit_warn(
                    "repair",
                    JobState::Deleting,
                    None,
                    format!("[{}] 리포트 저장 경고: {}", mode_tag, err),
                )
                .await;
        }
        *state.trash_audit_report.write().await = Some(report.clone());

        state
            .emit_progress_throttled("repair", JobState::Deleting, None, || {
                format!(
                    "[{}] 안전 중복 영구 삭제 진행 중... (삭제 {}건 / 보류 {}건 / 대상 {}건)",
                    mode_tag, deleted_now, skipped_reverify, total_targets
                )
            })
            .await;
    }

    state
        .finish_job(
            "repair",
            format!(
                "[{}] 완료 — 중복 확인 항목 {}건 영구 삭제 (생존 재확인 보류 {}건, 배치 실패 {}건, 동영상 제외 {}건)",
                mode_tag,
                deleted_now,
                skipped_reverify,
                failed_batches,
                report.summary.skipped_videos
            ),
        )
        .await;

    Ok(deleted_now)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrashSingleAction {
    Restore,
    Delete,
}

#[derive(Debug, Clone, Serialize)]
pub struct TrashSingleActionResult {
    pub asset_id: String,
    pub action: TrashSingleAction,
    pub resolution: TrashAuditResolution,
    pub entry: Option<TrashAuditEntry>,
    pub summary: Option<TrashAuditSummary>,
}

pub async fn execute_single_trash_action(
    state: &Arc<AppState>,
    asset_id: &str,
    action: TrashSingleAction,
) -> Result<TrashSingleActionResult> {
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

    let id_vec = vec![asset_id.to_string()];
    let new_resolution = match action {
        TrashSingleAction::Restore => {
            immich_target.restore_trashed_assets(&id_vec).await?;
            TrashAuditResolution::Restored
        }
        TrashSingleAction::Delete => {
            immich_target.delete_assets(&id_vec).await?;
            TrashAuditResolution::Deleted
        }
    };

    let mut updated_entry: Option<TrashAuditEntry> = None;
    let mut updated_summary: Option<TrashAuditSummary> = None;
    let mut report_snapshot: Option<TrashAuditReport> = None;

    {
        let mut guard = state.trash_audit_report.write().await;
        if let Some(report) = guard.as_mut() {
            if let Some(entry) = report.entries.iter_mut().find(|e| e.trashed.id == asset_id) {
                entry.resolution = new_resolution;
                updated_entry = Some(entry.clone());
            }
            report.recompute_summary();
            updated_summary = Some(report.summary.clone());
            report_snapshot = Some(report.clone());
        }
    }

    if let Some(ref snapshot) = report_snapshot {
        if let Err(err) = save_report(&cfg.trash_audit_report_path(), snapshot) {
            state
                .emit_detached_log(
                    LogLevel::Warn,
                    "repair",
                    JobState::Idle,
                    Some(asset_id.to_string()),
                    format!("[휴지통 단건 처리] 리포트 디스크 저장 경고: {}", err),
                )
                .await;
        }
    }

    let action_label = match action {
        TrashSingleAction::Restore => "사진첩으로 복원",
        TrashSingleAction::Delete => "영구 삭제",
    };
    state
        .emit_detached_log(
            LogLevel::Info,
            "repair",
            JobState::Idle,
            Some(asset_id.to_string()),
            format!("[휴지통 단건 처리] {} 완료 ({})", action_label, asset_id),
        )
        .await;

    Ok(TrashSingleActionResult {
        asset_id: asset_id.to_string(),
        action,
        resolution: new_resolution,
        entry: updated_entry,
        summary: updated_summary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::visual::{
        SAFE_MAX_ASPECT_RATIO_DIFF, SAFE_MAX_CHROMA_MAE, SAFE_MAX_COLOR_MAE, SAFE_MAX_PATCH_MAE,
    };
    use image::{ImageFormat, Rgb, RgbImage};
    use std::io::Cursor;
    fn encode_rgb(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, fmt).unwrap();
        buf.into_inner()
    }

    fn make_colorful_pattern(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / w.max(1) as f32;
                let fy = y as f32 / h.max(1) as f32;
                // Distinct multi-region color & luminance structure
                let (r, g, b) = if fy < 0.35 {
                    // Blue sky gradient with bright sun circle on right
                    let dx = fx - 0.78;
                    let dy = fy - 0.18;
                    if dx * dx + dy * dy < 0.015 {
                        (255, 240, 120)
                    } else {
                        (
                            (40.0 + fx * 60.0) as u8,
                            (110.0 + fy * 140.0) as u8,
                            (210.0 + fx * 40.0) as u8,
                        )
                    }
                } else if fy < 0.7 {
                    // Red barn on left, green forest on right
                    if fx < 0.45 {
                        (
                            (190.0 + fx * 80.0) as u8,
                            (45.0 + fy * 30.0) as u8,
                            (40.0 + fx * 20.0) as u8,
                        )
                    } else {
                        (
                            (35.0 + fx * 40.0) as u8,
                            (145.0 + fy * 70.0) as u8,
                            (45.0 + fy * 30.0) as u8,
                        )
                    }
                } else {
                    // Warm sandy foreground with diagonal stripes
                    let stripe = if ((x / 12 + y / 12) % 2) == 0 { 25 } else { 0 };
                    (
                        (200u16 + stripe).min(255) as u8,
                        (165u16 + stripe).min(255) as u8,
                        (95u16 + stripe).min(255) as u8,
                    )
                };
                img.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        img
    }

    fn make_grayscale_copy(src: &RgbImage) -> RgbImage {
        let mut out = RgbImage::new(src.width(), src.height());
        for (x, y, px) in src.enumerate_pixels() {
            let luma = (0.299 * px[0] as f32 + 0.587 * px[1] as f32 + 0.114 * px[2] as f32) as u8;
            out.put_pixel(x, y, Rgb([luma, luma, luma]));
        }
        out
    }

    fn make_different_pattern(w: u32, h: u32) -> RgbImage {
        let mut img = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let checker = ((x / 16) + (y / 16)) % 2 == 0;
                let px = if checker {
                    Rgb([245, 20, 220])
                } else {
                    Rgb([15, 30, 40])
                };
                img.put_pixel(x, y, px);
            }
        }
        img
    }

    fn dummy_summary(id: &str, name: &str, w: i64, h: i64) -> TrashAuditAssetSummary {
        TrashAuditAssetSummary {
            id: id.to_string(),
            original_file_name: name.to_string(),
            width: Some(w),
            height: Some(h),
            file_size: Some(1_000_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            duplicate_id: None,
        }
    }

    #[test]
    fn test_identical_color_image_png_vs_jpeg_is_safe_duplicate() {
        let img = make_colorful_pattern(160, 120);
        let png_bytes = encode_rgb(&img, ImageFormat::Png);
        let jpg_bytes = encode_rgb(&img, ImageFormat::Jpeg);

        let sig_a = decode_image_signature(&png_bytes).unwrap();
        let sig_b = decode_image_signature(&jpg_bytes).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);

        assert!(sim.dhash_distance <= SAFE_MAX_DHASH_DISTANCE);
        assert!(sim.rgb_correlation >= SAFE_MIN_RGB_CORRELATION);
        assert!(sim.chroma_mae <= SAFE_MAX_CHROMA_MAE);
        assert!(sim.aspect_ratio_diff <= SAFE_MAX_ASPECT_RATIO_DIFF);

        let trashed = dummy_summary("t1", "IMG_001.jpg", 4032, 3024);
        let matched = dummy_summary("m1", "IMG_001.heic", 4032, 3024);
        let (verdict, _) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::SafeDuplicate);
    }

    fn shift_channels(src: &RgbImage, dr: i16, dg: i16, db: i16) -> RgbImage {
        let mut out = src.clone();
        for px in out.pixels_mut() {
            px[0] = (px[0] as i16 + dr).clamp(0, 255) as u8;
            px[1] = (px[1] as i16 + dg).clamp(0, 255) as u8;
            px[2] = (px[2] as i16 + db).clamp(0, 255) as u8;
        }
        out
    }

    #[test]
    fn test_reverse_audit_exposure_shift_needs_review_like_smart_merge() {
        // Same brightness guard as smart-merge `verify_visual_duplicate_pair` must apply to reverse audit.
        let base = make_colorful_pattern(160, 120);
        let brighter = shift_channels(&base, 12, 12, 12);
        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&brighter, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);

        let trashed = dummy_summary("t1", "IMG_001.jpg", 4032, 3024);
        let matched = dummy_summary("m1", "IMG_001.heic", 4032, 3024);
        let (verdict, reason) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview, "reason={}", reason);
        assert!(reason.contains("밝기·노출 차이"), "reason={}", reason);
        assert!(verify_visual_duplicate_pair(&sig_a, &sig_b).is_err());
    }

    #[test]
    fn test_reverse_audit_white_balance_shift_needs_review_like_smart_merge() {
        let base = make_colorful_pattern(160, 120);
        let warmer = shift_channels(&base, 10, 0, -10);
        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&warmer, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);

        let trashed = dummy_summary("t1", "IMG_001.jpg", 4032, 3024);
        let matched = dummy_summary("m1", "IMG_001.heic", 4032, 3024);
        let (verdict, reason) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview, "reason={}", reason);
        assert!(reason.contains("색상·채도 차이"), "reason={}", reason);
        assert!(verify_visual_duplicate_pair(&sig_a, &sig_b).is_err());
    }

    #[test]
    fn test_reverse_audit_exposure_or_chroma_with_burst_never_marks_burst_only() {
        let base = make_colorful_pattern(160, 120);
        let brighter = shift_channels(&base, 12, 12, 12);
        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&brighter, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);
        assert!(sim.color_mae > SAFE_MAX_COLOR_MAE);

        let trashed = dummy_summary("t1", "IMG_6369.HEIC", 4032, 3024);
        let matched = dummy_summary("m1", "IMG_6370.HEIC", 4032, 3024);
        let (verdict, reason, burst_only) = classify_candidate_match_detailed(
            &trashed,
            Some("2025-05-01T10:00:00Z"),
            true,
            &matched,
            Some("2025-05-01T10:00:00Z"),
            true,
            sim,
            false,
        );
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview, "reason={}", reason);
        assert!(reason.contains("밝기·노출 차이"), "reason={}", reason);
        assert!(reason.contains("연번 파일명"), "reason={}", reason);
        assert!(
            burst_only.is_none(),
            "color_mae failure alongside burst metadata must keep burst_only=None so 2nd-pass preview cannot auto-override"
        );
    }

    #[test]
    fn test_candidate_ranking_prefers_lower_color_mae_on_tie() {
        let sim_closer_luma = VisualSimilarity {
            dhash_distance: 0,
            rgb_correlation: 0.998,
            color_mae: 0.004,
            chroma_mae: 0.005,
            max_patch_chroma_mae: 0.01,
            max_patch_mae: 0.005,
            p98_luma_diff: 0.01,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let sim_shifted_luma = VisualSimilarity {
            color_mae: 0.025,
            ..sim_closer_luma
        };
        let meta_a = ActiveImageMeta {
            id: "a".to_string(),
            original_file_name: "IMG_1.heic".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: true,
            capture_epoch: None,
            duplicate_id: None,
            format_tier: 3,
        };
        let meta_b = ActiveImageMeta {
            id: "b".to_string(),
            ..meta_a.clone()
        };

        assert!(is_better_candidate_match_with_burst_rank(
            TrashAuditVerdict::SafeDuplicate,
            false,
            &sim_closer_luma,
            &meta_a,
            TrashAuditVerdict::SafeDuplicate,
            false,
            &sim_shifted_luma,
            &meta_b,
        ));
        assert!(!is_better_candidate_match_with_burst_rank(
            TrashAuditVerdict::SafeDuplicate,
            false,
            &sim_shifted_luma,
            &meta_b,
            TrashAuditVerdict::SafeDuplicate,
            false,
            &sim_closer_luma,
            &meta_a,
        ));
    }

    #[test]
    fn test_color_vs_grayscale_downgrades_to_needs_review() {
        let color = make_colorful_pattern(160, 120);
        let gray = make_grayscale_copy(&color);

        let sig_color = decode_image_signature(&encode_rgb(&color, ImageFormat::Png)).unwrap();
        let sig_gray = decode_image_signature(&encode_rgb(&gray, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_color, &sig_gray);

        assert!(
            sim.chroma_mae > SAFE_MAX_CHROMA_MAE,
            "expected chroma_mae > {}, got {}",
            SAFE_MAX_CHROMA_MAE,
            sim.chroma_mae
        );

        let trashed = dummy_summary("t1", "IMG_002.jpg", 4032, 3024);
        let matched = dummy_summary("m1", "IMG_002_bw.jpg", 4032, 3024);
        let (verdict, reason) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(
            reason.contains("색상·채도 차이"),
            "expected color/chroma reason, got: {}",
            reason
        );
    }

    #[test]
    fn test_resolution_downgrade_holds_in_needs_review() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig, &sig);

        let trashed_hires = dummy_summary("t1", "IMG_003.jpg", 4032, 3024);
        let matched_lowres = dummy_summary("m1", "IMG_003_small.jpg", 800, 600);
        let (verdict, reason) =
            classify_candidate_match(&trashed_hires, &matched_lowres, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(reason.contains("고해상도"));
    }

    #[test]
    fn test_raw_downgrade_holds_in_needs_review() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig, &sig);

        let trashed_raw = dummy_summary("t1", "IMG_004.dng", 4032, 3024);
        let matched_jpg = dummy_summary("m1", "IMG_004.jpg", 4032, 3024);
        let (verdict, reason) = classify_candidate_match(&trashed_raw, &matched_jpg, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(reason.contains("RAW"));
    }

    #[test]
    fn test_cropped_image_aspect_ratio_diff_holds_in_needs_review() {
        let full = make_colorful_pattern(200, 150); // 4:3 = 1.333
                                                    // Crop right 25% -> 150x150 (1:1 = 1.0, aspect ratio diff = 25%)
        let cropped = image::imageops::crop_imm(&full, 0, 0, 150, 150).to_image();

        let sig_a = decode_image_signature(&encode_rgb(&full, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&cropped, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);
        assert!(sim.aspect_ratio_diff > SAFE_MAX_ASPECT_RATIO_DIFF);

        // Even if similarity were artificially forced high, aspect_ratio_diff guard must block SafeDuplicate
        let forced_high_sim = VisualSimilarity {
            dhash_distance: 2,
            rgb_correlation: 0.99,
            color_mae: 0.01,
            chroma_mae: 0.01,
            max_patch_chroma_mae: 0.01,
            max_patch_mae: 0.01,
            p98_luma_diff: 0.02,
            aspect_ratio_diff: sim.aspect_ratio_diff,
            low_variance_warning: false,
        };
        let trashed = dummy_summary("t1", "IMG_005.jpg", 4000, 3000);
        let matched = dummy_summary("m1", "IMG_005_crop.jpg", 3000, 3000);
        let (verdict, reason) =
            classify_candidate_match(&trashed, &matched, forced_high_sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(reason.contains("크롭"));
    }

    #[test]
    fn test_solid_color_image_avoids_nan_and_classifies_needs_review() {
        let solid = RgbImage::from_pixel(64, 64, Rgb([128, 128, 128]));
        let bytes = encode_rgb(&solid, ImageFormat::Png);

        let sig_a = decode_image_signature(&bytes).unwrap();
        let sig_b = decode_image_signature(&bytes).unwrap();
        assert!(!sig_a.rgb_valid);

        let sim = compare_signatures(&sig_a, &sig_b);
        assert!(!sim.rgb_correlation.is_nan());
        assert_eq!(sim.rgb_correlation, 0.0);
        assert!(sim.low_variance_warning);

        let trashed = dummy_summary("t1", "solid.png", 64, 64);
        let matched = dummy_summary("m1", "solid_copy.png", 64, 64);
        let (verdict, _) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
    }

    #[test]
    fn test_different_pattern_classifies_no_match() {
        let img_a = make_colorful_pattern(160, 120);
        let img_b = make_different_pattern(160, 120);

        let sig_a = decode_image_signature(&encode_rgb(&img_a, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&img_b, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);

        let trashed = dummy_summary("t1", "photo_a.jpg", 160, 120);
        let matched = dummy_summary("m1", "photo_b.jpg", 160, 120);
        let (verdict, _) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NoMatch);
    }

    #[test]
    fn test_corrupted_thumbnail_bytes_returns_none() {
        assert!(decode_image_signature(b"not a valid image payload").is_none());
        assert!(decode_image_signature(b"").is_none());
    }

    #[test]
    fn test_candidate_ranking_prefers_safe_duplicate_over_lowres_needs_review() {
        let trashed = dummy_summary("t1", "IMG_010.jpg", 4032, 3024);
        let lowres_meta = ActiveImageMeta {
            id: "m-lowres".to_string(),
            original_file_name: "IMG_010_small.jpg".to_string(),
            width: Some(800),
            height: Some(600),
            file_size: Some(200_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duplicate_id: None,
            format_tier: 1,
        };
        let fullres_meta = ActiveImageMeta {
            id: "m-fullres".to_string(),
            original_file_name: "IMG_010.heic".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_500_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duplicate_id: None,
            format_tier: 3,
        };

        let lowres_sim = VisualSimilarity {
            dhash_distance: 0,
            rgb_correlation: 0.995,
            color_mae: 0.005,
            chroma_mae: 0.005,
            max_patch_chroma_mae: 0.005,
            max_patch_mae: 0.005,
            p98_luma_diff: 0.01,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let fullres_sim = VisualSimilarity {
            dhash_distance: 1,
            rgb_correlation: 0.990,
            color_mae: 0.008,
            chroma_mae: 0.008,
            max_patch_chroma_mae: 0.008,
            max_patch_mae: 0.008,
            p98_luma_diff: 0.02,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };

        let (v_low, _) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&lowres_meta),
            lowres_sim,
            false,
        );
        let (v_full, _) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&fullres_meta),
            fullres_sim,
            false,
        );
        assert_eq!(v_low, TrashAuditVerdict::NeedsReview);
        assert_eq!(v_full, TrashAuditVerdict::SafeDuplicate);
        assert!(is_better_candidate_match(
            v_full,
            &fullres_sim,
            &fullres_meta,
            v_low,
            &lowres_sim,
            &lowres_meta
        ));
    }

    #[test]
    fn test_duplicate_id_candidate_outranks_low_similarity_smart_search_no_match() {
        let trashed = dummy_summary("t1", "IMG_011.jpg", 4032, 3024);
        let dup_meta = ActiveImageMeta {
            id: "m-dup-id".to_string(),
            original_file_name: "IMG_011_dup.jpg".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: false,
            capture_epoch: None,
            duplicate_id: Some("dup-group-1".to_string()),
            format_tier: 1,
        };
        let smart_meta = ActiveImageMeta {
            id: "m-smart".to_string(),
            original_file_name: "IMG_999.jpg".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: false,
            capture_epoch: None,
            duplicate_id: None,
            format_tier: 1,
        };

        let dup_sim = VisualSimilarity {
            dhash_distance: 16,
            rgb_correlation: 0.75,
            color_mae: 0.08,
            chroma_mae: 0.08,
            max_patch_chroma_mae: 0.15,
            max_patch_mae: 0.15,
            p98_luma_diff: 0.25,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let unrelated_dup_sim = VisualSimilarity {
            dhash_distance: 18,
            rgb_correlation: 0.457,
            color_mae: 0.20,
            chroma_mae: 0.055,
            max_patch_chroma_mae: 0.25,
            max_patch_mae: 0.566,
            p98_luma_diff: 0.698,
            aspect_ratio_diff: 0.052,
            low_variance_warning: false,
        };
        let smart_sim = VisualSimilarity {
            dhash_distance: 20,
            rgb_correlation: 0.55,
            color_mae: 0.22,
            chroma_mae: 0.18,
            max_patch_chroma_mae: 0.22,
            max_patch_mae: 0.28,
            p98_luma_diff: 0.45,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };

        let (v_dup, reason_dup) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&dup_meta),
            dup_sim,
            true,
        );
        let (v_unrelated_dup, reason_unrelated) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&dup_meta),
            unrelated_dup_sim,
            true,
        );
        let (v_smart, _) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&smart_meta),
            smart_sim,
            false,
        );
        assert_eq!(v_dup, TrashAuditVerdict::NeedsReview);
        assert!(reason_dup.contains("duplicateId"));
        assert_eq!(
            v_unrelated_dup,
            TrashAuditVerdict::NoMatch,
            "visually unrelated duplicateId member must fall through to NoMatch, got {}",
            reason_unrelated
        );
        assert_eq!(v_smart, TrashAuditVerdict::NoMatch);
        assert!(is_better_candidate_match(
            v_dup,
            &dup_sim,
            &dup_meta,
            v_smart,
            &smart_sim,
            &smart_meta
        ));

        // Independent boundary checks for DUP_ID_REVIEW_MAX_DHASH_DISTANCE (16) and
        // DUP_ID_REVIEW_MIN_RGB_CORRELATION (0.70):
        // 1. dHash == 16 alone passes even with low correlation (0.60)
        let dhash_edge_pass = VisualSimilarity {
            dhash_distance: 16,
            rgb_correlation: 0.60,
            ..unrelated_dup_sim
        };
        assert_eq!(
            classify_candidate_match(
                &trashed,
                &TrashAuditAssetSummary::from_active_meta(&dup_meta),
                dhash_edge_pass,
                true,
            )
            .0,
            TrashAuditVerdict::NeedsReview
        );
        // 2. rgb_correlation == 0.70 alone passes even with dHash == 18
        let corr_edge_pass = VisualSimilarity {
            dhash_distance: 18,
            rgb_correlation: 0.70,
            ..unrelated_dup_sim
        };
        assert_eq!(
            classify_candidate_match(
                &trashed,
                &TrashAuditAssetSummary::from_active_meta(&dup_meta),
                corr_edge_pass,
                true,
            )
            .0,
            TrashAuditVerdict::NeedsReview
        );
        // 3. Just outside both bounds (dHash == 17, corr == 0.69) -> NoMatch
        let both_just_outside = VisualSimilarity {
            dhash_distance: 17,
            rgb_correlation: 0.69,
            ..unrelated_dup_sim
        };
        assert_eq!(
            classify_candidate_match(
                &trashed,
                &TrashAuditAssetSummary::from_active_meta(&dup_meta),
                both_just_outside,
                true,
            )
            .0,
            TrashAuditVerdict::NoMatch
        );
    }

    #[test]
    fn test_prioritize_duplicate_id_candidates_ranks_stem_and_time_first() {
        let mut active_index = ActiveImageIndex::new();
        let make_meta =
            |id: &str, name: &str, epoch: Option<i64>, w: i64, h: i64| ActiveImageMeta {
                id: id.to_string(),
                original_file_name: name.to_string(),
                width: Some(w),
                height: Some(h),
                file_size: Some(1_000_000),
                capture_time: None,
                exif_capture_time: None,
                has_camera_exif: false,
                capture_epoch: epoch,
                duplicate_id: Some("mega-dup".to_string()),
                format_tier: 1,
            };

        // Insert 8 unrelated earlier members into the same mega-group
        for i in 0..8 {
            active_index.insert(make_meta(
                &format!("noise-{}", i),
                &format!("SMS_capture_{}.png", i),
                Some(1_700_000_000 + (i as i64) * 3600),
                1080,
                2340,
            ));
        }
        // Insert a closer-time different-stem member and an exact-stem member near the end
        active_index.insert(make_meta(
            "close-time",
            "Screenshot_other.png",
            Some(1_710_000_005),
            1080,
            1920,
        ));
        active_index.insert(make_meta(
            "exact-stem",
            "KakaoTalk_20240301_120000.jpg",
            Some(1_710_000_000),
            1080,
            1920,
        ));

        let ids = active_index.by_duplicate_id.get("mega-dup").unwrap();
        let prioritized = prioritize_duplicate_id_candidates(
            ids,
            &active_index,
            "trashed-target",
            "kakaotalk_20240301_120000",
            Some(1_710_000_000),
            Some(1080.0 / 1920.0),
        );

        assert_eq!(prioritized.len(), 10);
        assert_eq!(prioritized[0].id, "exact-stem");
        assert_eq!(prioritized[1].id, "close-time");
        let initial_dup_slots = prioritized.len().min(MAX_DUPLICATE_ID_INITIAL_CANDIDATES);
        assert_eq!(initial_dup_slots, 3);
        assert!(MAX_CANDIDATES_PER_TRASHED - initial_dup_slots >= 5);

        // Extreme epochs (i64::MIN / i64::MAX) and NaN aspect ratio must never panic or outrank valid matches
        active_index.insert(make_meta(
            "extreme-epoch",
            "Extreme.png",
            Some(i64::MIN),
            1080,
            1920,
        ));
        let ids_extreme = active_index.by_duplicate_id.get("mega-dup").unwrap();
        let prioritized_extreme = prioritize_duplicate_id_candidates(
            ids_extreme,
            &active_index,
            "trashed-target",
            "kakaotalk_20240301_120000",
            Some(i64::MAX),
            Some(f64::NAN),
        );
        assert_eq!(prioritized_extreme.len(), 11);
        assert_eq!(prioritized_extreme[0].id, "exact-stem");
    }

    fn make_text_screenshot(w: u32, h: u32, variant_line_text: bool) -> RgbImage {
        // White page with dark header bar, sidebar, and crisp horizontal text blocks
        let mut img = RgbImage::from_pixel(w, h, Rgb([248, 248, 250]));
        for y in 0..(h / 8) {
            for x in 0..w {
                img.put_pixel(x, y, Rgb([36, 48, 72]));
            }
        }
        // Several static text-like glyph rows
        for row_idx in 0..5u32 {
            let y0 = h / 5 + row_idx * (h / 8);
            let y1 = (y0 + h / 24).min(h);
            for y in y0..y1 {
                for x in (w / 10)..(w * 9 / 10) {
                    let is_changed_row = row_idx == 2;
                    let glyph = if is_changed_row && variant_line_text {
                        // Different word spacing/character pattern on row 2
                        ((x / 5) % 3 == 0) && (x > w * 4 / 10)
                    } else if is_changed_row {
                        ((x / 4) % 2 == 0) && (x < w * 6 / 10)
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

    #[test]
    fn test_text_screenshot_reencoded_png_vs_jpeg_passes_local_patch_guard() {
        let shot = make_text_screenshot(256, 256, false);
        let png_bytes = encode_rgb(&shot, ImageFormat::Png);
        let jpg_bytes = encode_rgb(&shot, ImageFormat::Jpeg);

        let sig_a = decode_image_signature(&png_bytes).unwrap();
        let sig_b = decode_image_signature(&jpg_bytes).unwrap();
        let sim = verify_visual_duplicate_pair(&sig_a, &sig_b)
            .expect("same screenshot reencoded must pass");
        assert!(
            sim.max_patch_mae <= SAFE_MAX_PATCH_MAE,
            "expected max_patch_mae <= {}, got {}",
            SAFE_MAX_PATCH_MAE,
            sim.max_patch_mae
        );

        let trashed = dummy_summary("t-shot", "Screenshot_1.jpg", 1080, 1920);
        let matched = dummy_summary("m-shot", "Screenshot_1.png", 1080, 1920);
        let (verdict, _) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::SafeDuplicate);
    }

    #[test]
    fn test_text_screenshot_with_changed_line_caught_by_local_patch_guard() {
        let shot_a = make_text_screenshot(256, 256, false);
        let shot_b = make_text_screenshot(256, 256, true);

        let sig_a = decode_image_signature(&encode_rgb(&shot_a, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&shot_b, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);

        // Coarse global metrics look deceptively similar on same-layout screenshots,
        // while 128x128 local patch MAE catches the changed text line.
        assert!(
            sim.max_patch_mae > SAFE_MAX_PATCH_MAE,
            "expected max_patch_mae > {}, got {}",
            SAFE_MAX_PATCH_MAE,
            sim.max_patch_mae
        );
        assert!(verify_visual_duplicate_pair(&sig_a, &sig_b).is_err());

        let trashed = dummy_summary("t-shot-diff", "Screenshot_A.png", 1080, 1920);
        let matched = dummy_summary("m-shot-diff", "Screenshot_B.png", 1080, 1920);
        let (verdict, reason) = classify_candidate_match(&trashed, &matched, sim, false);
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(
            reason.contains("국소 영역 세부·텍스트 차이"),
            "expected local patch text-diff reason, got: {}",
            reason
        );
    }

    #[test]
    fn test_trash_audit_report_path_handles_bare_relative_db_path() {
        let cfg = AppConfig {
            db_path: "sync_state.db".to_string(),
            ..AppConfig::default()
        };
        let path = cfg.trash_audit_report_path();
        assert_eq!(path, std::path::PathBuf::from("./trash_audit_report.json"));
    }

    #[test]
    fn test_burst_metadata_guard_catches_bursts_without_false_positives_on_true_duplicates() {
        // 1. Sequential camera filenames -> caught
        let seq = detect_burst_metadata_mismatch(
            "IMG_6369.HEIC",
            Some("2025-05-01T10:00:00Z"),
            "IMG_6370.HEIC",
            Some("2025-05-01T10:00:00Z"),
        );
        assert!(seq.as_deref().unwrap_or("").contains("연번 파일명"));

        // 2. MYBOX sub-second burst timestamps -> caught even when EXIF seconds match
        let ms_burst = detect_burst_metadata_mismatch(
            "P20231007_130344367_2D413A51-CD25-40E0-A9A1-D5A00D62E40D.JPG",
            Some("2023-10-07T13:03:44Z"),
            "P20231007_130343984_3EA73F58-8BD3-4F50-9295-599D6037F663.JPG",
            Some("2023-10-07T13:03:44Z"),
        );
        assert!(ms_burst
            .as_deref()
            .unwrap_or("")
            .contains("파일명 촬영시각"));

        // 3. Fine capture-time delta (5 seconds) -> caught
        let time_burst = detect_burst_metadata_mismatch(
            "media_0.jpg",
            Some("2025-05-01T10:00:00Z"),
            "media_0.jpg",
            Some("2025-05-01T10:00:05Z"),
        );
        assert!(time_burst.as_deref().unwrap_or("").contains("5초 차이"));

        // 4. Same stem HEIC vs JPG, +1 duplicate suffix, (1) suffix -> NOT flagged
        assert!(detect_burst_metadata_mismatch(
            "IMG_6369.HEIC",
            Some("2025-05-01T10:00:00Z"),
            "IMG_6369.JPG",
            Some("2025-05-01T10:00:01Z"),
        )
        .is_none());
        assert!(detect_burst_metadata_mismatch(
            "IMG_6369+1.JPG",
            Some("2025-05-01T10:00:00Z"),
            "IMG_6369.HEIC",
            Some("2025-05-01T10:00:00Z"),
        )
        .is_none());
        assert!(detect_burst_metadata_mismatch(
            "IMG_6369 (1).jpg",
            Some("2025-05-01T10:00:00Z"),
            "IMG_6369.heic",
            Some("2025-05-01T10:00:00Z"),
        )
        .is_none());

        // 5. Cross-platform rename (iPhone vs MYBOX) with same shutter time or >1h timezone/EXIF-loss diff -> NOT flagged
        assert!(detect_burst_metadata_mismatch(
            "IMG_8786.JPG",
            Some("2023-10-07T13:03:43Z"),
            "P20231007_130343984_3EA73F58.JPG",
            Some("2023-10-07T13:03:44Z"),
        )
        .is_none());
        assert!(detect_burst_metadata_mismatch(
            "IMG_8786.JPG",
            Some("2023-10-07T13:03:43Z"),
            "IMG_8786.heic",
            Some("2023-10-07T22:03:43Z"), // 9h KST vs UTC timezone offset
        )
        .is_none());

        // 6. Midnight rollover MYBOX burst (400ms across midnight) -> caught
        let midnight = detect_burst_metadata_mismatch(
            "P20231007_235959800_AAAAAAAA.HEIC",
            None,
            "P20231008_000000200_BBBBBBBB.HEIC",
            None,
        );
        assert!(midnight.as_deref().unwrap_or("").contains("0.40초 차이"));

        // 7. Sub-second boundary rounding (1.2s apart) must NOT trip >= 2.0s threshold
        assert!(detect_burst_metadata_mismatch(
            "IMG_9000.heic",
            Some("2025-05-01T10:00:00.900Z"),
            "IMG_9000.jpg",
            Some("2025-05-01T10:00:02.100Z"),
        )
        .is_none());

        // 8. Single-letter DCF prefixes (Panasonic/Ricoh/Leica), Samsung minute rollover, Pixel ms bursts -> caught
        assert!(
            detect_burst_metadata_mismatch("P1010001.JPG", None, "P1010002.JPG", None)
                .as_deref()
                .unwrap_or("")
                .contains("연번 파일명")
        );
        assert!(detect_burst_metadata_mismatch(
            "20231007_130359.jpg",
            None,
            "20231007_130400.jpg",
            None
        )
        .as_deref()
        .unwrap_or("")
        .contains("1.00초 차이"));
        assert!(detect_burst_metadata_mismatch(
            "PXL_20231007_130343123.jpg",
            None,
            "PXL_20231007_130343456.jpg",
            None,
        )
        .as_deref()
        .unwrap_or("")
        .contains("0.33초 차이"));

        // 9. Cross-format 6-digit vs 9-digit same-second timestamp (0.984s) -> NOT flagged
        assert!(detect_burst_metadata_mismatch(
            "IMG_20231007_130343.jpg",
            None,
            "P20231007_130343984_3EA73F58.heic",
            None,
        )
        .is_none());

        // 10. Identical unique camera/timestamped stem with EXIF vs save-time delta (15s) -> NOT flagged
        assert!(detect_burst_metadata_mismatch_with_exif(
            "20190131_122747.jpg",
            Some("2019-01-31T12:27:32+10:00"),
            true,
            "20190131_122747.jpg",
            Some("2019-01-31T12:27:47+10:00"),
            true,
        )
        .is_none());

        // 11. Takeout `(1)` duplicate suffix without space on unique stem -> NOT flagged
        assert!(detect_burst_metadata_mismatch_with_exif(
            "Notes_180822_050441_069_1.jpg",
            Some("2018-08-22T05:04:41+09:00"),
            false,
            "Notes_180822_050441_069_1(1).jpg",
            Some("2018-08-22T05:05:11+09:00"),
            false,
        )
        .is_none());

        // 12. Asymmetric camera EXIF (camera original vs EXIF-stripped copy with synthesized upload time) -> time delta NOT flagged
        assert!(detect_burst_metadata_mismatch_with_exif(
            "photo_orig.jpg",
            Some("2019-01-31T12:27:32+10:00"),
            true,
            "photo_recompressed.jpg",
            Some("2019-01-31T12:27:47+10:00"),
            false,
        )
        .is_none());

        // 13. Sequential burst filenames remain strictly caught even if one copy lost camera EXIF
        assert!(detect_burst_metadata_mismatch_with_exif(
            "IMG_6369.HEIC",
            Some("2025-05-01T10:00:00Z"),
            true,
            "IMG_6370.JPG",
            Some("2025-05-01T10:00:05Z"),
            false,
        )
        .as_deref()
        .unwrap_or("")
        .contains("연번 파일명"));

        // 14. Year-named, date-only, and resolution-suffixed bulk series MUST keep EXIF time-delta protection
        for (a, b) in [
            ("Jeju 2024 (1).jpg", "Jeju 2024 (2).jpg"),
            ("2024-05-01 (1).jpg", "2024-05-01 (2).jpg"),
            ("20240501(1).jpg", "20240501(2).jpg"),
            ("trip_2024(1).jpg", "trip_2024(2).jpg"),
            ("kakaotalk_20240501(1).jpg", "kakaotalk_20240501(2).jpg"),
            ("export_4000x3000(1).jpg", "export_4000x3000(2).jpg"),
        ] {
            let res = detect_burst_metadata_mismatch_with_exif(
                a,
                Some("2024-05-01T10:00:00Z"),
                true,
                b,
                Some("2024-05-01T10:00:05Z"),
                true,
            );
            assert!(
                res.as_deref().unwrap_or("").contains("촬영시각 5초 차이"),
                "expected EXIF time-delta guard to protect bulk series ({} vs {}), got {:?}",
                a,
                b,
                res
            );
        }

        // 15. `classify_candidate_match_with_exif` honors asymmetric EXIF, missing EXIF timestamp, and same unique stem
        let perfect_sim = VisualSimilarity {
            dhash_distance: 0,
            rgb_correlation: 0.999,
            color_mae: 0.002,
            chroma_mae: 0.002,
            max_patch_chroma_mae: 0.004,
            max_patch_mae: 0.004,
            p98_luma_diff: 0.008,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let t_stripped = dummy_summary("t-s", "kakao_saved.jpg", 3024, 4032);
        let m_orig = dummy_summary("m-o", "orig_camera.jpg", 3024, 4032);
        let (v_asym, _) = classify_candidate_match_with_exif(
            &t_stripped,
            Some("2024-05-01T10:00:20Z"),
            false,
            &m_orig,
            Some("2024-05-01T10:00:00Z"),
            true,
            perfect_sim,
            false,
        );
        assert_eq!(v_asym, TrashAuditVerdict::SafeDuplicate);

        let (v_missing_exif, _) = classify_candidate_match_with_exif(
            &t_stripped,
            None,
            false,
            &m_orig,
            Some("2024-05-01T10:00:00Z"),
            false,
            perfect_sim,
            false,
        );
        assert_eq!(v_missing_exif, TrashAuditVerdict::SafeDuplicate);
    }

    #[test]
    fn test_burst_only_needs_review_outranks_non_burst_and_quality_regression_blocks_override() {
        let perfect_sim = VisualSimilarity {
            dhash_distance: 0,
            rgb_correlation: 0.9990,
            color_mae: 0.002,
            chroma_mae: 0.002,
            max_patch_chroma_mae: 0.004,
            max_patch_mae: 0.004,
            p98_luma_diff: 0.008,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let slightly_higher_sim = VisualSimilarity {
            rgb_correlation: 0.9995,
            ..perfect_sim
        };

        let lowres_meta = ActiveImageMeta {
            id: "m-lowres".to_string(),
            original_file_name: "IMG_5001.jpg".to_string(),
            width: Some(800),
            height: Some(600),
            file_size: Some(200_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duplicate_id: None,
            format_tier: 1,
        };
        let fullres_burst_meta = ActiveImageMeta {
            id: "m-full-burst".to_string(),
            original_file_name: "IMG_5001.jpg".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(2_500_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duplicate_id: None,
            format_tier: 1,
        };

        let trashed = dummy_summary("t-burst", "IMG_5002.jpg", 4032, 3024);
        let (v_low, _, burst_low) = classify_candidate_match_detailed(
            &trashed,
            Some("2025-05-01T10:00:03Z"),
            true,
            &TrashAuditAssetSummary::from_active_meta(&lowres_meta),
            Some("2025-05-01T10:00:00Z"),
            true,
            slightly_higher_sim,
            false,
        );
        assert_eq!(v_low, TrashAuditVerdict::NeedsReview);
        assert!(
            burst_low.is_none(),
            "resolution_downgrade combined with burst must NOT produce burst_only_reason"
        );

        let (v_full, _, burst_full) = classify_candidate_match_detailed(
            &trashed,
            Some("2025-05-01T10:00:03Z"),
            true,
            &TrashAuditAssetSummary::from_active_meta(&fullres_burst_meta),
            Some("2025-05-01T10:00:00Z"),
            true,
            perfect_sim,
            false,
        );
        assert_eq!(v_full, TrashAuditVerdict::NeedsReview);
        assert!(burst_full.is_some());

        // Burst-only NeedsReview candidate MUST outrank non-burst NeedsReview even with lower 250px rgb_correlation
        assert!(is_better_candidate_match_with_burst_rank(
            v_full,
            burst_full.is_some(),
            &perfect_sim,
            &fullres_burst_meta,
            v_low,
            burst_low.is_some(),
            &slightly_higher_sim,
            &lowres_meta,
        ));
    }

    #[test]
    fn test_legacy_trash_audit_report_deserializes_with_default_policy_version_and_p98() {
        let legacy_json = r#"{
            "generated_at": "2026-11-20T00:00:00Z",
            "immich_url": "http://localhost:2283",
            "summary": {
                "total_trashed_images": 1,
                "skipped_videos": 0,
                "safe_duplicate": 1,
                "needs_review": 0,
                "no_match": 0,
                "pending_safe_duplicate": 1,
                "deleted_count": 0,
                "restored_count": 0,
                "smart_search_hits": 0,
                "smart_search_fallback": 1
            },
            "entries": [{
                "trashed": { "id": "t1", "original_file_name": "IMG_1.jpg", "width": 1000, "height": 1000, "file_size": 1000, "capture_time": null, "duplicate_id": null },
                "matched": { "id": "m1", "original_file_name": "IMG_1.heic", "width": 1000, "height": 1000, "file_size": 1200, "capture_time": null, "duplicate_id": null },
                "verdict": "safe_duplicate",
                "resolution": "pending",
                "match_source": "duplicate_id",
                "dhash_distance": 5,
                "similarity_score": 0.965,
                "chroma_mae": 0.01,
                "aspect_ratio_diff": 0.0,
                "reason": "legacy"
            }]
        }"#;
        let parsed: TrashAuditReport = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(parsed.policy_version, 0);
        assert!(parsed.policy_version < TRASH_AUDIT_POLICY_VERSION);
        assert_eq!(parsed.entries[0].p98_luma_diff, None);
        assert_eq!(parsed.entries[0].max_patch_mae, None);

        let v2_json = legacy_json.replacen(
            "\"immich_url\": \"http://localhost:2283\",",
            "\"immich_url\": \"http://localhost:2283\",\n            \"policy_version\": 2,",
            1,
        );
        let parsed_v2: TrashAuditReport = serde_json::from_str(&v2_json).unwrap();
        assert_eq!(parsed_v2.policy_version, 2);
        assert!(parsed_v2.policy_version < TRASH_AUDIT_POLICY_VERSION);

        let v3_json = legacy_json.replacen(
            "\"immich_url\": \"http://localhost:2283\",",
            "\"immich_url\": \"http://localhost:2283\",\n            \"policy_version\": 3,",
            1,
        );
        let parsed_v3: TrashAuditReport = serde_json::from_str(&v3_json).unwrap();
        assert_eq!(parsed_v3.policy_version, 3);
        assert!(parsed_v3.policy_version < TRASH_AUDIT_POLICY_VERSION);
    }
}
