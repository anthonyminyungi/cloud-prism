use crate::config::AppConfig;
use crate::limiter::RateLimiter;
use crate::state::{AppState, JobState, LogLevel};
use crate::targets::immich::{
    asset_capture_epoch_secs, asset_capture_iso, asset_exif_capture_iso,
    decode_immich_checksum_to_hex, format_quality_tier, has_camera_exif, normalize_filename_stem,
    normalized_asset_media_kind, parse_immich_duration_secs, ImmichDuplicateAssetDto, ImmichTarget,
    SmartSearchOutcome,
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
    classify_content_domain, collect_secondary_visual_guard_violations,
    extract_trusted_capture_epoch_ms, is_same_unique_asset_stem_pair, parse_capture_iso_epoch_ms,
    verify_duplicate_pair_advanced, DuplicatePairContext, SecondaryVisualGuardViolation,
    SAFE_MAX_ASPECT_RATIO_DIFF, SAFE_MAX_DHASH_DISTANCE, SAFE_MIN_RGB_CORRELATION,
    VIDEO_MAX_DURATION_ABS_DIFF_SECS, VIDEO_MAX_DURATION_REL_DIFF, VIDEO_STRICT_ROUNDING_SECS,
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
const TRASH_AUDIT_HIRES_RETRY_DELAY_MS: u64 = 500;
const MAX_HIRES_CACHE_ENTRIES: usize = 256;
const VIDEO_DURATION_DOWNGRADE_ABS_SECS: f64 = 1.0;
const VIDEO_DURATION_DOWNGRADE_REL: f64 = 0.01;
const VIDEO_FILESIZE_DOWNGRADE_RATIO: f64 = 1.5;
const VIDEO_PREVIEW_MAX_COLOR_MAE: f32 = 0.08;
const VIDEO_PREVIEW_MAX_PATCH_MAE: f32 = 0.12;
const VIDEO_PREVIEW_MAX_P98_LUMA_DIFF: f32 = 0.20;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_DUR_DIFF_SECS: f64 = 0.15;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_CAPTURE_DELTA_SECS: u64 = 1;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_DHASH: u32 = 6;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MIN_RGB_CORR: f32 = 0.95;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_CHROMA_MAE: f32 = 0.03;
const VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_COLOR_MAE: f32 = VIDEO_PREVIEW_MAX_COLOR_MAE;

pub const TRASH_AUDIT_POLICY_VERSION: u32 = 7;

fn default_media_kind_image() -> String {
    "IMAGE".to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrashAuditVerdict {
    SafeDuplicate,
    RestoreRecommended,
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
    Checksum,
    DuplicateId,
    SmartSearch,
    FilenameStem,
    CaptureTime,
}

impl CandidateSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            CandidateSource::Checksum => "checksum",
            CandidateSource::DuplicateId => "duplicate_id",
            CandidateSource::SmartSearch => "smart_search",
            CandidateSource::FilenameStem => "filename_stem",
            CandidateSource::CaptureTime => "capture_time",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TrashAuditAssetSummary {
    pub id: String,
    pub original_file_name: String,
    #[serde(default = "default_media_kind_image")]
    pub media_kind: String,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub file_size: Option<i64>,
    pub capture_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_photo_video_id: Option<String>,
    pub duplicate_id: Option<String>,
}

impl TrashAuditAssetSummary {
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
            live_photo_video_id: asset
                .live_photo_video_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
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
            media_kind: meta.media_kind.clone(),
            width: meta.width,
            height: meta.height,
            file_size: meta.file_size,
            capture_time: meta.capture_time.clone(),
            duration_secs: meta.duration_secs,
            live_photo_video_id: None,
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
    #[serde(default)]
    pub total_trashed_videos: u64,
    /// Counts skipped non-IMAGE / non-VIDEO items (e.g., AUDIO/other); field name kept for JSON compatibility.
    pub skipped_videos: u64,
    pub safe_duplicate: u64,
    #[serde(default)]
    pub restore_recommended: u64,
    pub needs_review: u64,
    pub no_match: u64,
    pub pending_safe_duplicate: u64,
    #[serde(default)]
    pub pending_restore_recommended: u64,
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
        let mut total_trashed_images = 0u64;
        let mut total_trashed_videos = 0u64;
        let mut safe_duplicate = 0u64;
        let mut restore_recommended = 0u64;
        let mut needs_review = 0u64;
        let mut no_match = 0u64;
        let mut pending_safe_duplicate = 0u64;
        let mut pending_restore_recommended = 0u64;
        let mut deleted_count = 0u64;
        let mut restored_count = 0u64;

        for entry in &self.entries {
            if entry.trashed.media_kind == "VIDEO" {
                total_trashed_videos += 1;
            } else {
                total_trashed_images += 1;
            }
            match entry.verdict {
                TrashAuditVerdict::SafeDuplicate => {
                    safe_duplicate += 1;
                    if entry.resolution == TrashAuditResolution::Pending {
                        pending_safe_duplicate += 1;
                    }
                }
                TrashAuditVerdict::RestoreRecommended => {
                    restore_recommended += 1;
                    if entry.resolution == TrashAuditResolution::Pending {
                        pending_restore_recommended += 1;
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

        self.summary.total_trashed_images = total_trashed_images;
        self.summary.total_trashed_videos = total_trashed_videos;
        self.summary.safe_duplicate = safe_duplicate;
        self.summary.restore_recommended = restore_recommended;
        self.summary.needs_review = needs_review;
        self.summary.no_match = no_match;
        self.summary.pending_safe_duplicate = pending_safe_duplicate;
        self.summary.pending_restore_recommended = pending_restore_recommended;
        self.summary.deleted_count = deleted_count;
        self.summary.restored_count = restored_count;
    }
}

#[derive(Debug, Clone)]
pub struct ActiveImageMeta {
    pub id: String,
    pub original_file_name: String,
    pub media_kind: String,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub file_size: Option<i64>,
    pub capture_time: Option<String>,
    pub exif_capture_time: Option<String>,
    pub has_camera_exif: bool,
    pub capture_epoch: Option<i64>,
    pub duration_secs: Option<f64>,
    pub checksum_hex: Option<String>,
    pub duplicate_id: Option<String>,
    pub format_tier: u8,
}

impl ActiveImageMeta {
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
            exif_capture_time: asset_exif_capture_iso(asset),
            has_camera_exif: has_camera_exif(asset),
            capture_epoch: asset_capture_epoch_secs(asset),
            duration_secs: parse_immich_duration_secs(asset.duration.as_deref()),
            checksum_hex: decode_immich_checksum_to_hex(asset.checksum.as_deref()),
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
        }
        let pure_quality_regression =
            (raw_downgrade || resolution_downgrade) && non_burst_downgrades == (raw_downgrade as usize + resolution_downgrade as usize) && burst_reason_opt.is_none();
        if pure_quality_regression {
            return (
                TrashAuditVerdict::RestoreRecommended,
                format!(
                    "원본 화질 역전 감지 — 휴지통 사진이 보관본보다 상위 원본으로 복원 권장 ({:.1}%): {}",
                    display_sim_pct,
                    downgrade_reasons.join(" · ")
                ),
                None,
            );
        }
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
    by_checksum: HashMap<String, Vec<String>>,
    by_duplicate_id: HashMap<String, Vec<String>>,
    by_stem: HashMap<String, Vec<String>>,
    by_time_bucket: HashMap<i64, Vec<String>>,
    offline_ids: HashSet<String>,
}

impl ActiveImageIndex {
    fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            by_checksum: HashMap::new(),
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
        if let Some(ref checksum) = meta.checksum_hex {
            self.by_checksum
                .entry(checksum.clone())
                .or_default()
                .push(id.clone());
        }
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

/// First-pass signature tuple: `(signature, used_high_res_preview, preview_unavailable)`.
type FirstPassSig = (Option<ImageSignature>, bool, bool);

#[derive(Debug, Clone)]
enum HiresSig {
    Ready(ImageSignature),
    Unavailable,
    Error(String),
}

fn should_prefer_preview_for_asset_meta(
    media_kind: &str,
    file_name: &str,
    width: Option<i64>,
    height: Option<i64>,
) -> bool {
    if media_kind != "IMAGE" {
        return false;
    }
    let ext = Path::new(file_name.trim())
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    if ext == "png" {
        return true;
    }
    if let (Some(w), Some(h)) = (width, height) {
        if w > 0 && h > 0 {
            let ar = (w as f64) / (h as f64);
            if !(0.65..=1.54).contains(&ar) {
                return true;
            }
        }
    }
    false
}

async fn fetch_first_pass_signature(
    immich_target: &ImmichTarget,
    asset_id: &str,
    prefer_preview: bool,
) -> FirstPassSig {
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

async fn get_or_fetch_first_pass_signature(
    immich_target: &ImmichTarget,
    asset_id: &str,
    prefer_preview: bool,
    cache: &RwLock<HashMap<String, FirstPassSig>>,
) -> FirstPassSig {
    {
        let guard = cache.read().await;
        if let Some(cached) = guard.get(asset_id) {
            if !prefer_preview || cached.1 || cached.2 {
                return cached.clone();
            }
        }
    }

    let entry = fetch_first_pass_signature(immich_target, asset_id, prefer_preview).await;
    cache
        .write()
        .await
        .insert(asset_id.to_string(), entry.clone());
    entry
}

/// Fetches and decodes one asset's high-res preview (`size=preview`), reusing 1st-pass results
/// when already decoded at high resolution or known unavailable, and retrying once after 500ms
/// on transient network/server/decode errors. Never writes to any cache (used directly for
/// one-shot `trashed.id` assets).
async fn fetch_hires_signature_with_retry(
    immich_target: &ImmichTarget,
    asset_id: &str,
    first_pass: &FirstPassSig,
) -> HiresSig {
    if first_pass.1 {
        if let Some(ref sig) = first_pass.0 {
            return HiresSig::Ready(sig.clone());
        }
    }
    if first_pass.2 {
        return HiresSig::Unavailable;
    }

    let mut last = HiresSig::Error(String::new());
    for attempt in 0..2 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(
                TRASH_AUDIT_HIRES_RETRY_DELAY_MS,
            ))
            .await;
        }
        last = match immich_target.fetch_preview_bytes(asset_id).await {
            Ok(None) => {
                last = HiresSig::Unavailable;
                break;
            }
            Ok(Some((bytes, _))) => {
                match tokio::task::spawn_blocking(move || decode_high_res_image_signature(&bytes))
                    .await
                {
                    Ok(Some(sig)) => {
                        last = HiresSig::Ready(sig);
                        break;
                    }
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

/// Cached high-res preview lookup for surviving active assets only.
/// Never caches `HiresSig::Error` so a transient blip cannot poison later trashed items, and
/// caps memory growth at `MAX_HIRES_CACHE_ENTRIES`.
async fn get_or_fetch_active_hires_signature(
    immich_target: &ImmichTarget,
    asset_id: &str,
    first_pass: &FirstPassSig,
    hires_cache: &RwLock<HashMap<String, HiresSig>>,
) -> HiresSig {
    if first_pass.1 {
        if let Some(ref sig) = first_pass.0 {
            return HiresSig::Ready(sig.clone());
        }
    }
    if first_pass.2 {
        return HiresSig::Unavailable;
    }
    {
        let guard = hires_cache.read().await;
        if let Some(cached) = guard.get(asset_id) {
            return cached.clone();
        }
    }

    let result = fetch_hires_signature_with_retry(immich_target, asset_id, first_pass).await;
    if matches!(result, HiresSig::Ready(_) | HiresSig::Unavailable) {
        let mut guard = hires_cache.write().await;
        if guard.len() >= MAX_HIRES_CACHE_ENTRIES {
            guard.clear();
        }
        guard.insert(asset_id.to_string(), result.clone());
    }
    result
}

/// Builds `DuplicatePairContext` in exact Smart-Merge Policy v9 semantics with
/// `winner` = surviving active asset and `loser` = trashed asset (preserving crop directionality).
fn build_trash_pair_context(
    winner_meta: &ActiveImageMeta,
    winner_sig: &ImageSignature,
    loser: &ImmichDuplicateAssetDto,
    loser_sig: &ImageSignature,
) -> DuplicatePairContext {
    let same_unique_stem =
        is_same_unique_asset_stem_pair(&winner_meta.original_file_name, &loser.original_file_name);
    let exif_ms_a = winner_meta
        .exif_capture_time
        .as_deref()
        .and_then(parse_capture_iso_epoch_ms);
    let exif_ms_b = asset_exif_capture_iso(loser).and_then(|s| parse_capture_iso_epoch_ms(&s));
    let dims_a = match (winner_meta.width, winner_meta.height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some((w, h)),
        _ => None,
    };
    let dims_b = loser.exif_info.as_ref().and_then(|e| {
        let (w, h) = (e.exif_image_width?, e.exif_image_height?);
        (w > 0 && h > 0).then_some((w, h))
    });
    let same_subsec_exif_and_dims = match (exif_ms_a, exif_ms_b, dims_a, dims_b) {
        (Some(ms_a), Some(ms_b), Some(da), Some(db)) => {
            ms_a % 1000 != 0 && ms_a == ms_b && da == db
        }
        _ => false,
    };
    let same_sec_exif_and_dims = match (exif_ms_a, exif_ms_b, dims_a, dims_b) {
        (Some(ms_a), Some(ms_b), Some(da), Some(db)) => (ms_a - ms_b).abs() <= 1_000 && da == db,
        _ => false,
    };
    let cap_ms_a = extract_trusted_capture_epoch_ms(
        &winner_meta.original_file_name,
        winner_meta.exif_capture_time.as_deref(),
    );
    let cap_ms_b = extract_trusted_capture_epoch_ms(
        &loser.original_file_name,
        asset_exif_capture_iso(loser).as_deref(),
    );
    let same_sec_capture_and_near_dims = match (cap_ms_a, cap_ms_b, dims_a, dims_b) {
        (Some(ms_a), Some(ms_b), Some((wa, ha)), Some((wb, hb))) => {
            (ms_a - ms_b).abs() <= 1_000
                && (wa, ha) != (wb, hb)
                && wa.abs_diff(wb) <= 2
                && ha.abs_diff(hb) <= 2
        }
        _ => false,
    };
    let domain_a = classify_content_domain(
        &winner_meta.original_file_name,
        winner_meta.has_camera_exif,
        winner_sig,
    );
    let domain_b =
        classify_content_domain(&loser.original_file_name, has_camera_exif(loser), loser_sig);
    DuplicatePairContext {
        same_unique_stem,
        same_subsec_exif_and_dims,
        same_sec_exif_and_dims,
        same_sec_capture_and_near_dims,
        domain_a,
        domain_b,
    }
}

/// Classifies an image candidate pair using Smart-Merge Policy v9's `verify_duplicate_pair_advanced`
/// while preserving reverse-audit's `check_quality_regression` guard and existing fallback messages.
#[allow(clippy::too_many_arguments)]
fn classify_image_candidate_with_signatures(
    trashed: &TrashAuditAssetSummary,
    trashed_exif_capture: Option<&str>,
    trashed_has_camera_exif: bool,
    trashed_sig: &ImageSignature,
    matched: &TrashAuditAssetSummary,
    matched_exif_capture: Option<&str>,
    matched_has_camera_exif: bool,
    matched_sig: &ImageSignature,
    ctx: DuplicatePairContext,
    has_duplicate_id_candidate: bool,
) -> (
    VisualSimilarity,
    TrashAuditVerdict,
    String,
    Option<String>,
    Option<&'static str>,
) {
    match verify_duplicate_pair_advanced(matched_sig, trashed_sig, ctx) {
        Ok((sim, match_tag)) => {
            let (resolution_downgrade, raw_downgrade) = check_quality_regression(trashed, matched);
            let display_sim_pct = (sim.rgb_correlation.clamp(0.0, 1.0)) * 100.0;
            let mut downgrade_reasons: Vec<String> = Vec::new();
            if raw_downgrade {
                downgrade_reasons
                    .push("화질 역전 우려(휴지통이 RAW 원본, 보관본은 일반 포맷)".to_string());
            }
            if resolution_downgrade {
                downgrade_reasons
                    .push("화질 역전 우려(휴지통 사진이 보관본보다 고해상도)".to_string());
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

            if downgrade_reasons.is_empty() {
                let reason = match match_tag {
                    Some(tag) => format!(
                        "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 ({}, 유사도 {:.1}%, dHash {}/64)",
                        tag, display_sim_pct, sim.dhash_distance
                    ),
                    None => format!(
                        "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 (유사도 {:.1}%, dHash {}/64)",
                        display_sim_pct, sim.dhash_distance
                    ),
                };
                (
                    sim,
                    TrashAuditVerdict::SafeDuplicate,
                    reason,
                    None,
                    match_tag,
                )
            } else if (raw_downgrade || resolution_downgrade) && burst_reason_opt.is_none() {
                let reason = match match_tag {
                    Some(tag) => format!(
                        "원본 화질 역전 감지 — 휴지통 사진이 보관본보다 상위 원본으로 복원 권장 ({}, {:.1}%): {}",
                        tag,
                        display_sim_pct,
                        downgrade_reasons.join(" · ")
                    ),
                    None => format!(
                        "원본 화질 역전 감지 — 휴지통 사진이 보관본보다 상위 원본으로 복원 권장 ({:.1}%): {}",
                        display_sim_pct,
                        downgrade_reasons.join(" · ")
                    ),
                };
                (
                    sim,
                    TrashAuditVerdict::RestoreRecommended,
                    reason,
                    None,
                    match_tag,
                )
            } else {
                let burst_only = if non_burst_downgrades == 0 {
                    burst_reason_opt
                } else {
                    None
                };
                let reason = match match_tag {
                    Some(tag) => format!(
                        "시각 유사도 통과({}, {:.1}%)했으나 보호 가드로 보류: {}",
                        tag,
                        display_sim_pct,
                        downgrade_reasons.join(" · ")
                    ),
                    None => format!(
                        "시각 유사도 통과({:.1}%)했으나 보호 가드로 보류: {}",
                        display_sim_pct,
                        downgrade_reasons.join(" · ")
                    ),
                };
                (
                    sim,
                    TrashAuditVerdict::NeedsReview,
                    reason,
                    burst_only,
                    match_tag,
                )
            }
        }
        Err((sim, _)) => {
            let (verdict, reason, burst_only) = classify_candidate_match_detailed(
                trashed,
                trashed_exif_capture,
                trashed_has_camera_exif,
                matched,
                matched_exif_capture,
                matched_has_camera_exif,
                sim,
                has_duplicate_id_candidate,
            );
            (sim, verdict, reason, burst_only, None)
        }
    }
}

/// Checks video-specific quality/truncation regressions where the trashed asset might be a
/// better or longer original than the surviving active copy.
pub fn check_video_quality_regression(
    trashed: &TrashAuditAssetSummary,
    matched: &TrashAuditAssetSummary,
    same_checksum: bool,
) -> Vec<String> {
    if same_checksum {
        return Vec::new();
    }
    let mut reasons = Vec::new();
    let (resolution_downgrade, _) = check_quality_regression(trashed, matched);
    if resolution_downgrade {
        reasons.push("화질 역전 우려(휴지통 영상이 보관본보다 고해상도)".to_string());
    }
    if let (Some(td), Some(md)) = (trashed.duration_secs, matched.duration_secs) {
        if td.is_finite()
            && md.is_finite()
            && td > md + VIDEO_DURATION_DOWNGRADE_ABS_SECS
            && ((td - md) / td.max(1e-6)) > VIDEO_DURATION_DOWNGRADE_REL
        {
            reasons.push(format!(
                "재생시간 역전 우려(휴지통 영상이 보관본보다 길어 잘림본 의심: {:.1}초 ↔ {:.1}초)",
                td, md
            ));
        }
    }
    if let (Some(ts), Some(ms)) = (trashed.file_size, matched.file_size) {
        if ts > 0 && ms > 0 && (ts as f64) > (ms as f64) * VIDEO_FILESIZE_DOWNGRADE_RATIO {
            let ratio = (ts as f64) / (ms as f64);
            reasons.push(format!(
                "용량·비트레이트 역전 우려(휴지통 영상이 보관본보다 {:.1}배 큼)",
                ratio
            ));
        }
    }
    reasons
}

/// Classifies a video candidate match using Smart-Merge's `verify_visual_duplicate_video_pair`,
/// SHA-1 checksum exact-match fast path, Live Photo reference protection, stricter irreversible-
/// delete duration bounds, corroboration gating, video quality/duration/file-size regression
/// guards, and sequential-capture holds (including EXIF-missing capture epoch fallback; no burst
/// override for videos).
/// Returns `(verdict, reason, sim_opt, skip_hires_checksum_exact)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LivePhotoVideoRef {
    None,
    /// Referenced by an active (timeline/archive/stacked) Live Photo OR a trashed Live Photo
    /// classified as `RestoreRecommended` (both still + companion will be restored together).
    ActiveOrRestoreRecommended,
    /// Referenced by a trashed Live Photo classified as `NeedsReview` or `NoMatch`.
    /// Protected from auto-deletion (`SafeDuplicate`), but held in `NeedsReview` so bulk restore
    /// does NOT resurrect intentionally deleted or ambiguous `.MOV` clips as orphaned videos.
    TrashedHold,
}

#[allow(clippy::too_many_arguments)]
fn classify_video_candidate_match(
    trashed: &TrashAuditAssetSummary,
    trashed_exif_capture: Option<&str>,
    trashed_has_camera_exif: bool,
    trashed_capture_epoch: Option<i64>,
    trashed_sig: Option<&ImageSignature>,
    matched: &TrashAuditAssetSummary,
    matched_exif_capture: Option<&str>,
    matched_has_camera_exif: bool,
    matched_capture_epoch: Option<i64>,
    matched_sig: Option<&ImageSignature>,
    source: CandidateSource,
    same_checksum: bool,
    has_same_stem: bool,
    live_photo_ref: LivePhotoVideoRef,
    has_duplicate_id_candidate: bool,
) -> (TrashAuditVerdict, String, Option<VisualSimilarity>, bool) {
    let sim_opt_if_both = match (matched_sig, trashed_sig) {
        (Some(m), Some(t)) => Some(compare_signatures(m, t)),
        _ => None,
    };

    match live_photo_ref {
        LivePhotoVideoRef::ActiveOrRestoreRecommended => {
            let detail = if same_checksum {
                "SHA-1 체크섬 일치 후보 존재"
            } else {
                "삭제 금지 · 복원 권장"
            };
            return (
                TrashAuditVerdict::RestoreRecommended,
                format!(
                    "활성 또는 복원 권장 라이브포토(Live Photo)에서 참조 중인 연결 영상(livePhotoVideoId) — {}",
                    detail
                ),
                sim_opt_if_both,
                false,
            );
        }
        LivePhotoVideoRef::TrashedHold => {
            let detail = if same_checksum {
                "SHA-1 체크섬 일치 후보 존재"
            } else {
                "사진 복원 여부와 함께 판단 필요"
            };
            return (
                TrashAuditVerdict::NeedsReview,
                format!(
                    "휴지통의 확인 필요·단독 삭제 라이브포토에서 참조 중인 연결 영상(livePhotoVideoId) — 자동 삭제 보호 보류 ({})",
                    detail
                ),
                sim_opt_if_both,
                false,
            );
        }
        LivePhotoVideoRef::None => {}
    }

    if same_checksum {
        return (
            TrashAuditVerdict::SafeDuplicate,
            "동영상 SHA-1 체크섬 완전 일치 — 활성 사진첩에 바이트 단위 동일 원본 생존 확인"
                .to_string(),
            sim_opt_if_both,
            true,
        );
    }

    match verify_visual_duplicate_video_pair(
        matched_sig,
        trashed_sig,
        matched.duration_secs,
        trashed.duration_secs,
    ) {
        Ok(sim) => {
            let mut regression_reasons = check_video_quality_regression(trashed, matched, false);
            let mut ambiguity_reasons: Vec<String> = Vec::new();

            // Stricter irreversible-delete duration gate closes short-clip truncation (2.0s vs 1.1s),
            // long-clip truncation (3600s vs 3565s), and distinct short-take (2.0s vs 3.9s) holes.
            if let (Some(td), Some(md)) = (trashed.duration_secs, matched.duration_secs) {
                let abs_diff = (td - md).abs();
                let rel_diff = abs_diff / td.max(md).max(1e-6);
                let strict_ok = abs_diff <= VIDEO_STRICT_ROUNDING_SECS
                    || (abs_diff <= VIDEO_MAX_DURATION_ABS_DIFF_SECS
                        && rel_diff <= VIDEO_MAX_DURATION_REL_DIFF
                        && rel_diff <= VIDEO_DURATION_DOWNGRADE_REL);
                if !strict_ok {
                    if td > md {
                        let already_reported = regression_reasons
                            .iter()
                            .any(|r| r.contains("재생시간 역전"));
                        if !already_reported {
                            regression_reasons.push(format!(
                                "재생시간 역전 우려(휴지통 영상이 보관본보다 길어 잘림본 의심: {:.1}초 ↔ {:.1}초)",
                                td, md
                            ));
                        }
                    } else {
                        ambiguity_reasons.push(format!(
                            "영상 재생시간 차이 ({:.1}초 ↔ {:.1}초)",
                            td, md
                        ));
                    }
                }
            }

            // Require stronger corroboration than a single keyframe for non-checksum SafeDuplicate.
            let has_strong_corroboration = matches!(
                source,
                CandidateSource::DuplicateId | CandidateSource::FilenameStem
            ) || has_duplicate_id_candidate
                || has_same_stem;
            if !has_strong_corroboration {
                ambiguity_reasons.push(
                    "체크섬·중복ID·파일명 일치 없는 단일 키프레임 유사 후보 — 수동 확인 필요"
                        .to_string(),
                );
            }

            let burst_reason_opt = detect_burst_metadata_mismatch_with_exif(
                &trashed.original_file_name,
                trashed_exif_capture,
                trashed_has_camera_exif,
                &matched.original_file_name,
                matched_exif_capture,
                matched_has_camera_exif,
            );
            let mut has_time_delta_reason = false;
            if let Some(burst_reason) = burst_reason_opt {
                if burst_reason.contains("촬영시각") {
                    has_time_delta_reason = true;
                }
                ambiguity_reasons.push(burst_reason);
            }

            // Fallback capture-epoch delta guard for MP4/MOV clips missing comparable camera EXIF.
            if !has_same_stem && !has_time_delta_reason {
                if let (Some(te), Some(me)) = (trashed_capture_epoch, matched_capture_epoch) {
                    let delta = te.abs_diff(me);
                    if (2..=600).contains(&delta) {
                        ambiguity_reasons.push(format!(
                            "동영상 촬영시각 {}초 차이(연속 촬영 의심)",
                            delta
                        ));
                    }
                }
            }

            let display_sim_pct = (sim.rgb_correlation.clamp(0.0, 1.0)) * 100.0;
            if regression_reasons.is_empty() && ambiguity_reasons.is_empty() {
                (
                    TrashAuditVerdict::SafeDuplicate,
                    format!(
                        "활성 사진첩에 동등 이상 화질·재생시간의 동일 동영상 보관본 생존 확인 (유사도 {:.1}%, dHash {}/64)",
                        display_sim_pct, sim.dhash_distance
                    ),
                    Some(sim),
                    false,
                )
            } else if !regression_reasons.is_empty() && ambiguity_reasons.is_empty() {
                (
                    TrashAuditVerdict::RestoreRecommended,
                    format!(
                        "원본 화질·용량 역전 감지 — 휴지통 영상이 보관본보다 상위 원본으로 복원 권장 ({:.1}%): {}",
                        display_sim_pct,
                        regression_reasons.join(" · ")
                    ),
                    Some(sim),
                    false,
                )
            } else {
                let mut all_reasons = regression_reasons;
                all_reasons.extend(ambiguity_reasons);
                (
                    TrashAuditVerdict::NeedsReview,
                    format!(
                        "동영상 기본 검증 통과({:.1}%)했으나 보호 가드로 보류: {}",
                        display_sim_pct,
                        all_reasons.join(" · ")
                    ),
                    Some(sim),
                    false,
                )
            }
        }
        Err((sim_opt, fail_reason)) => {
            let Some(sim) = sim_opt else {
                return (TrashAuditVerdict::NeedsReview, fail_reason, None, false);
            };
            let missing_duration =
                trashed.duration_secs.is_none() || matched.duration_secs.is_none();
            if missing_duration {
                return (
                    TrashAuditVerdict::NeedsReview,
                    fail_reason,
                    Some(sim),
                    false,
                );
            }
            let in_review_band = sim.dhash_distance <= REVIEW_MAX_DHASH_DISTANCE
                || sim.rgb_correlation >= REVIEW_MIN_RGB_CORRELATION;
            let in_dup_review_band = has_duplicate_id_candidate
                && (sim.dhash_distance <= DUP_ID_REVIEW_MAX_DHASH_DISTANCE
                    || sim.rgb_correlation >= DUP_ID_REVIEW_MIN_RGB_CORRELATION);
            if in_review_band || in_dup_review_band {
                let mut extras = check_video_quality_regression(trashed, matched, false);
                if !extras.is_empty() {
                    extras.insert(0, fail_reason);
                    (
                        TrashAuditVerdict::NeedsReview,
                        format!("동영상 보호 가드 감지 — 수동 확인 필요: {}", extras.join(" · ")),
                        Some(sim),
                        false,
                    )
                } else {
                    (
                        TrashAuditVerdict::NeedsReview,
                        format!("동영상 보호 가드 감지 — 수동 확인 필요: {}", fail_reason),
                        Some(sim),
                        false,
                    )
                }
            } else {
                let display_sim_pct = (sim.rgb_correlation.clamp(0.0, 1.0)) * 100.0;
                (
                    TrashAuditVerdict::NoMatch,
                    format!(
                        "보관함에 시각·재생시간이 일치하는 동영상이 없습니다 (최고 유사도 {:.1}%, dHash {}/64 — 직접 삭제한 단독 동영상일 수 있음)",
                        display_sim_pct, sim.dhash_distance
                    ),
                    Some(sim),
                    false,
                )
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn is_better_video_candidate_match(
    cand_verdict: TrashAuditVerdict,
    cand_same_checksum: bool,
    cand_sim: Option<&VisualSimilarity>,
    cand_meta: &ActiveImageMeta,
    best_verdict: TrashAuditVerdict,
    best_same_checksum: bool,
    best_sim: Option<&VisualSimilarity>,
    best_meta: &ActiveImageMeta,
) -> bool {
    let vr_c = verdict_rank_with_burst(cand_verdict, false);
    let vr_b = verdict_rank_with_burst(best_verdict, false);
    if vr_c != vr_b {
        return vr_c > vr_b;
    }
    if cand_same_checksum != best_same_checksum {
        return cand_same_checksum;
    }
    match (cand_sim, best_sim) {
        (Some(cs), Some(bs)) => {
            if (cs.rgb_correlation - bs.rgb_correlation).abs() > 1e-5 {
                return cs.rgb_correlation > bs.rgb_correlation;
            }
            if cs.dhash_distance != bs.dhash_distance {
                return cs.dhash_distance < bs.dhash_distance;
            }
            if (cs.chroma_mae - bs.chroma_mae).abs() > 1e-5 {
                return cs.chroma_mae < bs.chroma_mae;
            }
        }
        (Some(_), None) => return true,
        (None, Some(_)) => return false,
        (None, None) => {}
    }
    let cand_px = TrashAuditAssetSummary::from_active_meta(cand_meta).pixel_count();
    let best_px = TrashAuditAssetSummary::from_active_meta(best_meta).pixel_count();
    if cand_px != best_px {
        return cand_px > best_px;
    }
    cand_meta.file_size.unwrap_or(0) > best_meta.file_size.unwrap_or(0)
}

fn verdict_rank_with_burst(verdict: TrashAuditVerdict, burst_only: bool) -> u8 {
    match verdict {
        TrashAuditVerdict::SafeDuplicate => 4,
        TrashAuditVerdict::NeedsReview if burst_only => 3,
        TrashAuditVerdict::RestoreRecommended => 2,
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
    sig_cache: &RwLock<HashMap<String, FirstPassSig>>,
    hires_cache: &RwLock<HashMap<String, HiresSig>>,
    smart_hits: &AtomicU64,
    smart_fallback: &AtomicU64,
) -> TrashAuditEntry {
    let trashed_summary = TrashAuditAssetSummary::from_dto(trashed);
    let trashed_epoch = asset_capture_epoch_secs(trashed);
    let trashed_stem = normalize_filename_stem(&trashed.original_file_name);
    let trashed_aspect_ratio =
        asset_aspect_ratio_opt(trashed_summary.width, trashed_summary.height);
    let trashed_checksum_hex = decode_immich_checksum_to_hex(trashed.checksum.as_deref());

    let mut candidates: Vec<(ActiveImageMeta, CandidateSource)> = Vec::new();
    let mut seen_cand_ids: HashSet<String> = HashSet::new();
    seen_cand_ids.insert(trashed.id.clone());
    let mut overflow_dup_candidates: Vec<&ActiveImageMeta> = Vec::new();
    let mut overflow_smart_candidates: Vec<ActiveImageMeta> = Vec::new();

    // 0. SHA-1 checksum exact match (never starved by mega duplicate groups)
    if let Some(ref checksum) = trashed_checksum_hex {
        if let Some(ids) = active_index.by_checksum.get(checksum) {
            for cid in ids {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if let Some(meta) = active_index.by_id.get(cid) {
                    if seen_cand_ids.insert(meta.id.clone()) {
                        candidates.push((meta.clone(), CandidateSource::Checksum));
                    }
                }
            }
        }
    }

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
        .search_smart_by_asset_id_for_type(&trashed.id, "IMAGE", SMART_SEARCH_TOP_K)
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

    let trashed_prefers_preview = should_prefer_preview_for_asset_meta(
        &trashed_summary.media_kind,
        &trashed_summary.original_file_name,
        trashed_summary.width,
        trashed_summary.height,
    );
    let any_pair_prefers_preview = trashed_prefers_preview
        || candidates.iter().any(|(m, _)| {
            should_prefer_preview_for_asset_meta(
                &m.media_kind,
                &m.original_file_name,
                m.width,
                m.height,
            )
        });
    let trashed_first =
        fetch_first_pass_signature(immich_target, &trashed.id, any_pair_prefers_preview).await;

    let Some(ref t_sig) = trashed_first.0 else {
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

    struct BestImageCandidate {
        meta: ActiveImageMeta,
        first_pass: FirstPassSig,
        source: CandidateSource,
        sim: VisualSimilarity,
        verdict: TrashAuditVerdict,
        reason: String,
        burst_only_reason: Option<String>,
        first_match_tag: Option<&'static str>,
    }

    let mut best: Option<BestImageCandidate> = None;
    for (cand_meta, source) in &candidates {
        let cand_prefers_preview = should_prefer_preview_for_asset_meta(
            &cand_meta.media_kind,
            &cand_meta.original_file_name,
            cand_meta.width,
            cand_meta.height,
        );
        let cand_first = get_or_fetch_first_pass_signature(
            immich_target,
            &cand_meta.id,
            trashed_prefers_preview || cand_prefers_preview,
            sig_cache,
        )
        .await;
        if let Some(ref c_sig) = cand_first.0 {
            let ctx = build_trash_pair_context(cand_meta, c_sig, trashed, t_sig);
            let cand_summary = TrashAuditAssetSummary::from_active_meta(cand_meta);
            let is_dup_id_cand = *source == CandidateSource::DuplicateId
                || (trashed_summary.duplicate_id.is_some()
                    && trashed_summary.duplicate_id == cand_meta.duplicate_id);
            let (sim, cand_verdict, cand_reason, cand_burst_only, cand_match_tag) =
                classify_image_candidate_with_signatures(
                    &trashed_summary,
                    trashed_exif_capture.as_deref(),
                    trashed_has_cam_exif,
                    t_sig,
                    &cand_summary,
                    cand_meta.exif_capture_time.as_deref(),
                    cand_meta.has_camera_exif,
                    c_sig,
                    ctx,
                    is_dup_id_cand,
                );
            let replace = match &best {
                None => true,
                Some(b) => is_better_candidate_match_with_burst_rank(
                    cand_verdict,
                    cand_burst_only.is_some(),
                    &sim,
                    cand_meta,
                    b.verdict,
                    b.burst_only_reason.is_some(),
                    &b.sim,
                    &b.meta,
                ),
            };
            if replace {
                best = Some(BestImageCandidate {
                    meta: cand_meta.clone(),
                    first_pass: cand_first,
                    source: *source,
                    sim,
                    verdict: cand_verdict,
                    reason: cand_reason,
                    burst_only_reason: cand_burst_only,
                    first_match_tag: cand_match_tag,
                });
            }
        }
    }

    let Some(BestImageCandidate {
        meta: best_meta,
        first_pass: best_first,
        source: best_source,
        sim: best_sim,
        mut verdict,
        mut reason,
        burst_only_reason,
        first_match_tag,
    }) = best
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

    // 2nd-pass high-resolution preview verification (with 1x transient retry, matching Smart Merge v7)
    // for SafeDuplicate candidates AND burst-metadata-only holds (ultra-strict override, fail-closed).
    if verdict == TrashAuditVerdict::SafeDuplicate {
        let (hi_t, hi_m) = if trashed_first.1 && best_first.1 {
            (
                HiresSig::Ready(trashed_first.0.clone().unwrap()),
                HiresSig::Ready(best_first.0.clone().unwrap()),
            )
        } else if trashed_first.2 || best_first.2 {
            (HiresSig::Unavailable, HiresSig::Unavailable)
        } else {
            tokio::join!(
                fetch_hires_signature_with_retry(immich_target, &trashed.id, &trashed_first),
                get_or_fetch_active_hires_signature(
                    immich_target,
                    &best_meta.id,
                    &best_first,
                    hires_cache
                ),
            )
        };
        match (hi_m, hi_t) {
            (HiresSig::Ready(hi_matched), HiresSig::Ready(hi_trashed)) => {
                let ctx_hi = build_trash_pair_context(&best_meta, &hi_matched, trashed, &hi_trashed);
                match verify_duplicate_pair_advanced(&hi_matched, &hi_trashed, ctx_hi) {
                    Ok((hi_sim, hi_tag)) => {
                        final_sim = hi_sim;
                        let effective_tag = hi_tag.or(first_match_tag);
                        reason = match effective_tag {
                            Some(tag) => format!(
                                "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 · 고해상도 프리뷰 정밀 검증 통과 ({}, 유사도 {:.1}%, dHash {}/64)",
                                tag,
                                hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                hi_sim.dhash_distance
                            ),
                            None => format!(
                                "활성 사진첩에 동등 이상 화질의 동일 보관본 생존 확인 · 고해상도 프리뷰 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                hi_sim.dhash_distance
                            ),
                        };
                    }
                    Err((hi_sim, hi_reason)) => {
                        final_sim = hi_sim;
                        verdict = TrashAuditVerdict::NeedsReview;
                        reason = format!(
                            "1차 썸네일 통과 후 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                            hi_reason
                        );
                    }
                }
            }
            (HiresSig::Error(err_msg), _) | (_, HiresSig::Error(err_msg)) => {
                verdict = TrashAuditVerdict::NeedsReview;
                reason = format!(
                    "고해상도 프리뷰 정밀 검증 불가 — 안전을 위해 수동 확인으로 보류: {}",
                    err_msg
                );
            }
            (HiresSig::Unavailable, _) | (_, HiresSig::Unavailable) => {}
        }
    } else if let Some(b_reason) = burst_only_reason {
        let (hi_t, hi_m) = if trashed_first.1 && best_first.1 {
            (
                HiresSig::Ready(trashed_first.0.clone().unwrap()),
                HiresSig::Ready(best_first.0.clone().unwrap()),
            )
        } else if trashed_first.2 || best_first.2 {
            (HiresSig::Unavailable, HiresSig::Unavailable)
        } else {
            tokio::join!(
                fetch_hires_signature_with_retry(immich_target, &trashed.id, &trashed_first),
                get_or_fetch_active_hires_signature(
                    immich_target,
                    &best_meta.id,
                    &best_first,
                    hires_cache
                ),
            )
        };
        match (hi_m, hi_t) {
            (HiresSig::Ready(hi_matched), HiresSig::Ready(hi_trashed)) => {
                let ctx_hi = build_trash_pair_context(&best_meta, &hi_matched, trashed, &hi_trashed);
                match verify_duplicate_pair_advanced(&hi_matched, &hi_trashed, ctx_hi) {
                    Ok((hi_sim, _)) => {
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
                    Err((hi_sim, hi_reason)) => {
                        final_sim = hi_sim;
                        reason = format!(
                            "{} · 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                            b_reason, hi_reason
                        );
                    }
                }
            }
            (HiresSig::Error(err_msg), _) | (_, HiresSig::Error(err_msg)) => {
                // Fail-closed: surface transient preview failure alongside the burst guard reason.
                reason = format!("{} · {}", b_reason, err_msg);
            }
            (HiresSig::Unavailable, _) | (_, HiresSig::Unavailable) => {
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

/// Returns true when a video pair's 2nd-pass high-res preview failed ONLY the pixel-aligned
/// local patch / p98 thresholds (1-2 frame keyframe extraction drift between original and
/// re-encoded copy), while strong identity & quality-non-regression evidence holds:
/// - Identical unique normalized filename stem (`is_same_unique_asset_stem_pair`)
/// - Capture timestamps within 1 second (`|dt| <= 1s`, both present)
/// - Duration difference within AAC priming drift (`<= 0.15s`, both present)
/// - Trashed file size does NOT exceed active surviving file size (`ts <= ms`, both present)
/// - Strong global structural & color agreement (`dHash <= 6`, `rgb_correlation >= 0.95`,
///   `chroma_mae <= 0.03`, `color_mae <= 0.08`, `!low_variance_warning`)
fn is_video_preview_keyframe_drift_safe(
    trashed: &TrashAuditAssetSummary,
    trashed_epoch: Option<i64>,
    matched: &TrashAuditAssetSummary,
    matched_epoch: Option<i64>,
    hi_sim: &VisualSimilarity,
) -> bool {
    if hi_sim.low_variance_warning {
        return false;
    }
    if !is_same_unique_asset_stem_pair(&trashed.original_file_name, &matched.original_file_name) {
        return false;
    }
    let time_ok = matches!(
        (trashed_epoch, matched_epoch),
        (Some(te), Some(me)) if te.abs_diff(me) <= VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_CAPTURE_DELTA_SECS
    );
    if !time_ok {
        return false;
    }
    let dur_ok = matches!(
        (trashed.duration_secs, matched.duration_secs),
        (Some(td), Some(md))
            if td.is_finite()
                && md.is_finite()
                && td > 0.0
                && md > 0.0
                && (td - md).abs() <= VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_DUR_DIFF_SECS
    );
    if !dur_ok {
        return false;
    }
    let size_ok = matches!(
        (trashed.file_size, matched.file_size),
        (Some(ts), Some(ms)) if ts > 0 && ms > 0 && ts <= ms
    );
    if !size_ok {
        return false;
    }
    hi_sim.aspect_ratio_diff <= SAFE_MAX_ASPECT_RATIO_DIFF
        && hi_sim.dhash_distance <= VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_DHASH
        && hi_sim.rgb_correlation >= VIDEO_PREVIEW_KEYFRAME_DRIFT_MIN_RGB_CORR
        && hi_sim.chroma_mae <= VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_CHROMA_MAE
        && hi_sim.color_mae <= VIDEO_PREVIEW_KEYFRAME_DRIFT_MAX_COLOR_MAE
}

fn duration_sort_key_ms(trashed_duration: Option<f64>, cand_duration: Option<f64>) -> u64 {
    match (trashed_duration, cand_duration) {
        (Some(td), Some(cd)) if td.is_finite() && cd.is_finite() => {
            ((td - cd).abs() * 1000.0).round() as u64
        }
        _ => u64::MAX,
    }
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_single_trashed_video(
    immich_target: &ImmichTarget,
    trashed: &ImmichDuplicateAssetDto,
    active_video_index: &ActiveImageIndex,
    restore_recommended_live_video_ids: &HashSet<String>,
    trashed_hold_live_video_ids: &HashSet<String>,
    sig_cache: &RwLock<HashMap<String, FirstPassSig>>,
    hires_cache: &RwLock<HashMap<String, HiresSig>>,
    smart_hits: &AtomicU64,
    smart_fallback: &AtomicU64,
) -> TrashAuditEntry {
    let trashed_summary = TrashAuditAssetSummary::from_dto(trashed);
    let trashed_epoch = asset_capture_epoch_secs(trashed);
    let trashed_stem = normalize_filename_stem(&trashed.original_file_name);
    let trashed_aspect_ratio =
        asset_aspect_ratio_opt(trashed_summary.width, trashed_summary.height);
    let trashed_checksum_hex = decode_immich_checksum_to_hex(trashed.checksum.as_deref());
    let trashed_duration = trashed_summary.duration_secs;
    let live_photo_ref = if restore_recommended_live_video_ids.contains(trashed.id.trim()) {
        LivePhotoVideoRef::ActiveOrRestoreRecommended
    } else if trashed_hold_live_video_ids.contains(trashed.id.trim()) {
        LivePhotoVideoRef::TrashedHold
    } else {
        LivePhotoVideoRef::None
    };

    let mut candidates: Vec<(ActiveImageMeta, CandidateSource)> = Vec::new();
    let mut seen_cand_ids: HashSet<String> = HashSet::new();
    seen_cand_ids.insert(trashed.id.clone());
    let mut overflow_dup_candidates: Vec<&ActiveImageMeta> = Vec::new();
    let mut overflow_smart_candidates: Vec<ActiveImageMeta> = Vec::new();

    // 0. SHA-1 checksum exact match
    if let Some(ref checksum) = trashed_checksum_hex {
        if let Some(ids) = active_video_index.by_checksum.get(checksum) {
            for cid in ids {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if let Some(meta) = active_video_index.by_id.get(cid) {
                    if seen_cand_ids.insert(meta.id.clone()) {
                        candidates.push((meta.clone(), CandidateSource::Checksum));
                    }
                }
            }
        }
    }

    // 1. Immich duplicateId match (favoring matching stem, closer duration, closer time, matching AR)
    if let Some(ref dup_id) = trashed_summary.duplicate_id {
        if let Some(ids) = active_video_index.by_duplicate_id.get(dup_id) {
            let mut prioritized: Vec<&ActiveImageMeta> = ids
                .iter()
                .filter(|cid| cid.as_str() != trashed.id.as_str())
                .filter_map(|cid| active_video_index.by_id.get(cid))
                .collect();
            prioritized.sort_by_cached_key(|m| {
                let stem_rank = if trashed_stem.len() >= 4
                    && normalize_filename_stem(&m.original_file_name) == trashed_stem
                {
                    0u8
                } else {
                    1u8
                };
                let dur_ms = duration_sort_key_ms(trashed_duration, m.duration_secs);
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
                (stem_rank, dur_ms, time_diff, ar_diff_milli, m.id.clone())
            });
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

    // 2. Immich Smart Search reverse lookup (type = "VIDEO")
    match immich_target
        .search_smart_by_asset_id_for_type(&trashed.id, "VIDEO", SMART_SEARCH_TOP_K)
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
                    || active_video_index.offline_ids.contains(item_id)
                    || normalized_asset_media_kind(&item) != "VIDEO"
                {
                    continue;
                }
                valid_hits += 1;
                let meta = active_video_index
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

    // 3. Filename stem + capture timestamp fallback (sorted by closest duration)
    if candidates.len() < MAX_CANDIDATES_PER_TRASHED && trashed_stem.len() >= 4 {
        if let Some(ids) = active_video_index.by_stem.get(&trashed_stem) {
            let mut stem_metas: Vec<&ActiveImageMeta> = ids
                .iter()
                .filter_map(|cid| active_video_index.by_id.get(cid))
                .filter(|meta| {
                    let time_close = matches!(
                        (trashed_epoch, meta.capture_epoch),
                        (Some(a), Some(b)) if (a - b).abs() <= 86_400
                    );
                    time_close || trashed_stem.len() >= 16
                })
                .collect();
            stem_metas.sort_by_key(|m| {
                (
                    duration_sort_key_ms(trashed_duration, m.duration_secs),
                    m.id.clone(),
                )
            });
            for meta in stem_metas {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if seen_cand_ids.insert(meta.id.clone()) {
                    candidates.push((meta.clone(), CandidateSource::FilenameStem));
                }
            }
        }
    }

    // 4. Same capture timestamp fallback (<= 5 seconds) with compatible duration
    if candidates.len() < MAX_CANDIDATES_PER_TRASHED {
        if let Some(epoch) = trashed_epoch {
            let bucket = epoch.div_euclid(10);
            for b in (bucket - 1)..=(bucket + 1) {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if let Some(ids) = active_video_index.by_time_bucket.get(&b) {
                    for cid in ids {
                        if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                            break;
                        }
                        if let Some(meta) = active_video_index.by_id.get(cid) {
                            let time_ok = meta
                                .capture_epoch
                                .map(|c_epoch| (epoch - c_epoch).abs() <= 5)
                                .unwrap_or(false);
                            let dur_ok = match (trashed_duration, meta.duration_secs) {
                                (Some(td), Some(cd)) => {
                                    let abs_diff = (td - cd).abs();
                                    let rel_diff = abs_diff / td.max(cd).max(1e-6);
                                    abs_diff <= 5.0 || rel_diff <= 0.15
                                }
                                _ => true,
                            };
                            if time_ok && dur_ok && seen_cand_ids.insert(cid.clone()) {
                                candidates.push((meta.clone(), CandidateSource::CaptureTime));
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

    if candidates.is_empty() {
        match live_photo_ref {
            LivePhotoVideoRef::ActiveOrRestoreRecommended => {
                return TrashAuditEntry {
                    trashed: trashed_summary,
                    matched: None,
                    verdict: TrashAuditVerdict::RestoreRecommended,
                    resolution: TrashAuditResolution::Pending,
                    match_source: None,
                    dhash_distance: None,
                    similarity_score: None,
                    chroma_mae: None,
                    max_patch_mae: None,
                    p98_luma_diff: None,
                    aspect_ratio_diff: None,
                    reason: "활성 또는 복원 권장 라이브포토(Live Photo)에서 참조 중인 연결 영상(livePhotoVideoId) — 삭제 금지 · 복원 권장"
                        .to_string(),
                };
            }
            LivePhotoVideoRef::TrashedHold => {
                return TrashAuditEntry {
                    trashed: trashed_summary,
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
                    reason: "휴지통의 확인 필요·단독 삭제 라이브포토에서 참조 중인 연결 영상(livePhotoVideoId) — 자동 삭제 보호 보류 (사진 복원 여부와 함께 판단 필요)"
                        .to_string(),
                };
            }
            LivePhotoVideoRef::None => {}
        }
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
            reason: "보관함에 유사한 활성 동영상이 없습니다 (직접 삭제한 단독 동영상일 수 있음)"
                .to_string(),
        };
    }

    // Fast path: non-Live-Photo SHA-1 checksum exact match skips thumbnail downloads completely.
    if live_photo_ref == LivePhotoVideoRef::None {
        if let Some((ck_meta, ck_source)) = candidates
            .iter()
            .find(|(_, src)| *src == CandidateSource::Checksum)
        {
            return TrashAuditEntry {
                trashed: trashed_summary,
                matched: Some(TrashAuditAssetSummary::from_active_meta(ck_meta)),
                verdict: TrashAuditVerdict::SafeDuplicate,
                resolution: TrashAuditResolution::Pending,
                match_source: Some(ck_source.as_str().to_string()),
                dhash_distance: None,
                similarity_score: None,
                chroma_mae: None,
                max_patch_mae: None,
                p98_luma_diff: None,
                aspect_ratio_diff: None,
                reason: "동영상 SHA-1 체크섬 완전 일치 — 활성 사진첩에 바이트 단위 동일 원본 생존 확인"
                    .to_string(),
            };
        }
    }

    let trashed_first = fetch_first_pass_signature(immich_target, &trashed.id, false).await;
    let trashed_exif_capture = asset_exif_capture_iso(trashed);
    let trashed_has_cam_exif = has_camera_exif(trashed);

    struct BestVideoCandidate {
        meta: ActiveImageMeta,
        first_pass: FirstPassSig,
        source: CandidateSource,
        sim_opt: Option<VisualSimilarity>,
        verdict: TrashAuditVerdict,
        reason: String,
        same_checksum: bool,
        skip_hires: bool,
    }

    let mut best: Option<BestVideoCandidate> = None;

    for (cand_meta, source) in &candidates {
        let same_checksum = matches!(
            (&trashed_checksum_hex, &cand_meta.checksum_hex),
            (Some(t), Some(c)) if t == c
        );
        let has_same_stem = trashed_stem.len() >= 4
            && normalize_filename_stem(&cand_meta.original_file_name) == trashed_stem;
        let cand_first =
            get_or_fetch_first_pass_signature(immich_target, &cand_meta.id, false, sig_cache).await;
        let cand_summary = TrashAuditAssetSummary::from_active_meta(cand_meta);
        let is_dup_id_cand = *source == CandidateSource::DuplicateId
            || (trashed_summary.duplicate_id.is_some()
                && trashed_summary.duplicate_id == cand_meta.duplicate_id);
        let (cand_verdict, cand_reason, cand_sim_opt, skip_hires) = classify_video_candidate_match(
            &trashed_summary,
            trashed_exif_capture.as_deref(),
            trashed_has_cam_exif,
            trashed_epoch,
            trashed_first.0.as_ref(),
            &cand_summary,
            cand_meta.exif_capture_time.as_deref(),
            cand_meta.has_camera_exif,
            cand_meta.capture_epoch,
            cand_first.0.as_ref(),
            *source,
            same_checksum,
            has_same_stem,
            live_photo_ref,
            is_dup_id_cand,
        );
        let replace = match &best {
            None => true,
            Some(b) => is_better_video_candidate_match(
                cand_verdict,
                same_checksum,
                cand_sim_opt.as_ref(),
                cand_meta,
                b.verdict,
                b.same_checksum,
                b.sim_opt.as_ref(),
                &b.meta,
            ),
        };
        if replace {
            best = Some(BestVideoCandidate {
                meta: cand_meta.clone(),
                first_pass: cand_first,
                source: *source,
                sim_opt: cand_sim_opt,
                verdict: cand_verdict,
                reason: cand_reason,
                same_checksum,
                skip_hires,
            });
        }
    }

    let BestVideoCandidate {
        meta: best_meta,
        first_pass: best_first,
        source: best_source,
        sim_opt: mut final_sim_opt,
        mut verdict,
        mut reason,
        same_checksum: _best_same_ck,
        skip_hires,
    } = best.unwrap();

    let matched_summary = TrashAuditAssetSummary::from_active_meta(&best_meta);

    // 2nd-pass high-res preview verification for non-checksum SafeDuplicate videos (1x transient retry)
    if verdict == TrashAuditVerdict::SafeDuplicate && !skip_hires {
        let (hi_t, hi_m) = tokio::join!(
            fetch_hires_signature_with_retry(immich_target, &trashed.id, &trashed_first),
            get_or_fetch_active_hires_signature(
                immich_target,
                &best_meta.id,
                &best_first,
                hires_cache
            ),
        );
        match (hi_m, hi_t) {
            (HiresSig::Ready(hi_matched), HiresSig::Ready(hi_trashed)) => {
                match verify_visual_duplicate_video_pair(
                    Some(&hi_matched),
                    Some(&hi_trashed),
                    matched_summary.duration_secs,
                    trashed_summary.duration_secs,
                ) {
                    Ok(hi_sim) => {
                        let mut hi_hard_reasons = Vec::new();
                        let mut hi_drift_reasons = Vec::new();
                        if hi_sim.color_mae > VIDEO_PREVIEW_MAX_COLOR_MAE {
                            hi_hard_reasons.push(format!("밝기·노출 차이 {:.3}", hi_sim.color_mae));
                        }
                        if hi_sim.max_patch_mae > VIDEO_PREVIEW_MAX_PATCH_MAE {
                            hi_drift_reasons.push(format!(
                                "국소 세부 차이 {:.1}%",
                                hi_sim.max_patch_mae * 100.0
                            ));
                        }
                        if hi_sim.p98_luma_diff > VIDEO_PREVIEW_MAX_P98_LUMA_DIFF {
                            hi_drift_reasons.push(format!(
                                "상위2% 변화 {:.1}%",
                                hi_sim.p98_luma_diff * 100.0
                            ));
                        }
                        final_sim_opt = Some(hi_sim);
                        if hi_hard_reasons.is_empty() && hi_drift_reasons.is_empty() {
                            reason = format!(
                                "활성 사진첩에 동등 이상 화질·재생시간의 동일 동영상 보관본 생존 확인 · 고해상도 프리뷰 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                hi_sim.dhash_distance
                            );
                        } else if hi_hard_reasons.is_empty()
                            && is_video_preview_keyframe_drift_safe(
                                &trashed_summary,
                                trashed_epoch,
                                &matched_summary,
                                best_meta.capture_epoch,
                                &hi_sim,
                            )
                        {
                            reason = format!(
                                "활성 사진첩에 동등 이상 화질·재생시간의 동일 동영상 보관본 생존 확인 · 동일 파일명/촬영시각/재생시간 키프레임 오차 허용 통과 (유사도 {:.1}%, dHash {}/64)",
                                hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                hi_sim.dhash_distance
                            );
                        } else {
                            let mut all_reasons = hi_hard_reasons;
                            all_reasons.extend(hi_drift_reasons);
                            verdict = TrashAuditVerdict::NeedsReview;
                            reason = format!(
                                "1차 썸네일 통과 후 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                                all_reasons.join(" · ")
                            );
                        }
                    }
                    Err((hi_sim_opt, hi_reason)) => {
                        if hi_sim_opt.is_some() {
                            final_sim_opt = hi_sim_opt;
                        }
                        verdict = TrashAuditVerdict::NeedsReview;
                        reason = format!(
                            "1차 썸네일 통과 후 고해상도 프리뷰 정밀 비교에서 미세 차이 감지 — 수동 확인 필요: {}",
                            hi_reason
                        );
                    }
                }
            }
            (HiresSig::Error(err_msg), _) | (_, HiresSig::Error(err_msg)) => {
                verdict = TrashAuditVerdict::NeedsReview;
                reason = format!(
                    "고해상도 프리뷰 정밀 검증 불가 — 안전을 위해 수동 확인으로 보류: {}",
                    err_msg
                );
            }
            (HiresSig::Unavailable, _) | (_, HiresSig::Unavailable) => {}
        }
    }

    TrashAuditEntry {
        trashed: trashed_summary,
        matched: Some(matched_summary),
        verdict,
        resolution: TrashAuditResolution::Pending,
        match_source: Some(best_source.as_str().to_string()),
        dhash_distance: final_sim_opt.map(|s| s.dhash_distance),
        similarity_score: final_sim_opt.map(|s| s.rgb_correlation.clamp(0.0, 1.0)),
        chroma_mae: final_sim_opt.map(|s| s.chroma_mae),
        max_patch_mae: final_sim_opt.map(|s| s.max_patch_mae),
        p98_luma_diff: final_sim_opt.map(|s| s.p98_luma_diff),
        aspect_ratio_diff: final_sim_opt.map(|s| s.aspect_ratio_diff),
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

    // 1a. Collect trashed IMAGE & VIDEO assets across timeline & archive
    let mut seen_trashed_ids: HashSet<String> = HashSet::new();
    let mut trashed_assets: Vec<ImmichDuplicateAssetDto> = Vec::new();
    let mut skipped_other: u64 = 0;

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
                let kind = normalized_asset_media_kind(&asset);
                if kind == "IMAGE" || kind == "VIDEO" {
                    trashed_assets.push(asset);
                } else {
                    skipped_other += 1;
                }
            }
            match next_page {
                Some(np) => page = np,
                None => break,
            }
        }
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        trashed_assets.truncate(n as usize);
    }

    if trashed_assets.is_empty() {
        let empty_report = TrashAuditReport {
            generated_at: Utc::now().to_rfc3339(),
            immich_url: config.immich_url.clone(),
            policy_version: TRASH_AUDIT_POLICY_VERSION,
            summary: TrashAuditSummary {
                skipped_videos: skipped_other,
                ..Default::default()
            },
            entries: Vec::new(),
        };
        let report_path = config.trash_audit_report_path();
        save_report(&report_path, &empty_report)?;
        *state.trash_audit_report.write().await = Some(empty_report.clone());
        return Ok(Some(empty_report));
    }

    let trashed_image_count = trashed_assets
        .iter()
        .filter(|a| normalized_asset_media_kind(a) == "IMAGE")
        .count();
    let trashed_video_count = trashed_assets.len() - trashed_image_count;
    let has_trashed_videos = trashed_video_count > 0;

    state
        .emit_event(
            "repair",
            JobState::Scanning,
            None,
            format!(
                "[{}] 휴지통 사진 {}건 · 동영상 {}건 확인 (기타 {}건 제외). 활성 라이브러리 인덱스를 구축합니다...",
                mode_tag, trashed_image_count, trashed_video_count, skipped_other
            ),
        )
        .await;

    // 1b. Collect active images across timeline + archive AND record referenced livePhotoVideoIds
    let mut active_image_index = ActiveImageIndex::new();
    let mut restore_recommended_live_video_ids: HashSet<String> = HashSet::new();
    let mut trashed_hold_live_video_ids: HashSet<String> = HashSet::new();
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
                if let Some(vid_id) = asset
                    .live_photo_video_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    restore_recommended_live_video_ids.insert(vid_id.to_string());
                }
                if asset.is_offline {
                    active_image_index.record_offline(clean_id.to_string());
                    continue;
                }
                if normalized_asset_media_kind(&asset) != "IMAGE" {
                    continue;
                }
                active_image_index.insert(ActiveImageMeta::from_dto(&asset));
            }
            state
                .emit_progress_throttled("repair", JobState::Scanning, None, || {
                    format!(
                        "[{}] 활성 사진첩 인덱스 구축 중... ({}장 인덱싱)",
                        mode_tag,
                        active_image_index.by_id.len()
                    )
                })
                .await;
            match next_page {
                Some(np) => page = np,
                None => break,
            }
        }
    }

    // 1c. Collect active videos across timeline + archive ONLY when trashed videos exist
    let mut active_video_index = ActiveImageIndex::new();
    if has_trashed_videos {
        for vis in [None, Some("archive")] {
            let mut page: u32 = 1;
            loop {
                if state.is_stopping() {
                    state
                        .finish_job(
                            "repair",
                            format!(
                                "[{}] 활성 동영상 인덱스 구축 중 안전 일시정지되었습니다.",
                                mode_tag
                            ),
                        )
                        .await;
                    return Ok(None);
                }
                let (items, next_page) = immich_target
                    .search_active_videos_page(page, SEARCH_PAGE_SIZE, vis)
                    .await?;
                for asset in items {
                    let clean_id = asset.id.trim();
                    if asset.is_trashed || clean_id.is_empty() {
                        continue;
                    }
                    if asset.is_offline {
                        active_video_index.record_offline(clean_id.to_string());
                        continue;
                    }
                    if normalized_asset_media_kind(&asset) != "VIDEO" {
                        continue;
                    }
                    active_video_index.insert(ActiveImageMeta::from_dto(&asset));
                }
                state
                    .emit_progress_throttled("repair", JobState::Scanning, None, || {
                        format!(
                            "[{}] 활성 동영상 인덱스 구축 중... ({}건 인덱싱)",
                            mode_tag,
                            active_video_index.by_id.len()
                        )
                    })
                    .await;
                match next_page {
                    Some(np) => page = np,
                    None => break,
                }
            }
        }
    }

    let total_trashed = trashed_assets.len() as u64;
    state
        .begin_phase("repair", JobState::Syncing, total_trashed)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[{}] 활성 사진 {}장 · 동영상 {}건 인덱싱 완료 — 휴지통 {}건(사진 {} · 동영상 {}) 시각·화질·재생시간 역검증을 시작합니다...",
                mode_tag,
                active_image_index.by_id.len(),
                active_video_index.by_id.len(),
                total_trashed,
                trashed_image_count,
                trashed_video_count
            ),
        )
        .await;

    let active_image_index = Arc::new(active_image_index);
    let active_video_index = Arc::new(active_video_index);
    let sig_cache: Arc<RwLock<HashMap<String, FirstPassSig>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let hires_cache: Arc<RwLock<HashMap<String, HiresSig>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let smart_hits = Arc::new(AtomicU64::new(0));
    let smart_fallback = Arc::new(AtomicU64::new(0));

    let (trashed_images, trashed_videos): (Vec<_>, Vec<_>) = trashed_assets
        .into_iter()
        .partition(|a| normalized_asset_media_kind(a) != "VIDEO");

    let mut entries: Vec<TrashAuditEntry> =
        Vec::with_capacity(trashed_images.len() + trashed_videos.len());

    // Pass 1: Evaluate trashed images first so any non-SafeDuplicate trashed Live Photo still
    // protects its companion `.MOV` from being auto-deleted as a SafeDuplicate video.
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
                let img_index = Arc::clone(&active_image_index);
                let cache = Arc::clone(&sig_cache);
                let hi_cache = Arc::clone(&hires_cache);
                let hits = Arc::clone(&smart_hits);
                let fb = Arc::clone(&smart_fallback);
                async move {
                    evaluate_single_trashed_image(
                        &target,
                        &trashed_asset,
                        &img_index,
                        &cache,
                        &hi_cache,
                        &hits,
                        &fb,
                    )
                    .await
                }
            })
            .buffer_unordered(VERIFY_CONCURRENCY)
            .collect()
            .await;

        for entry in &chunk_entries {
            if let Some(ref vid_id) = entry.trashed.live_photo_video_id {
                match entry.verdict {
                    TrashAuditVerdict::RestoreRecommended => {
                        restore_recommended_live_video_ids.insert(vid_id.clone());
                    }
                    TrashAuditVerdict::NeedsReview | TrashAuditVerdict::NoMatch => {
                        trashed_hold_live_video_ids.insert(vid_id.clone());
                    }
                    TrashAuditVerdict::SafeDuplicate => {}
                }
            }
        }

        let last_name = chunk_entries
            .last()
            .map(|e| e.trashed.original_file_name.clone());
        let chunk_len = chunk_entries.len() as u64;
        entries.extend(chunk_entries);
        let done = state.processed_files.fetch_add(chunk_len, Ordering::SeqCst) + chunk_len;

        state
            .emit_progress_throttled("repair", JobState::Syncing, last_name, || {
                format!(
                    "[{}] 휴지통 항목 역검증 진행 중... ({}/{}건)",
                    mode_tag, done, total_trashed
                )
            })
            .await;
    }

    // Pass 2: Evaluate trashed videos with the split Live Photo reference sets.
    let restore_recommended_live_video_ids = Arc::new(restore_recommended_live_video_ids);
    let trashed_hold_live_video_ids = Arc::new(trashed_hold_live_video_ids);
    for chunk in trashed_videos.chunks(VERIFY_CHUNK_SIZE) {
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
                let vid_index = Arc::clone(&active_video_index);
                let rr_live_ids = Arc::clone(&restore_recommended_live_video_ids);
                let hold_live_ids = Arc::clone(&trashed_hold_live_video_ids);
                let cache = Arc::clone(&sig_cache);
                let hi_cache = Arc::clone(&hires_cache);
                let hits = Arc::clone(&smart_hits);
                let fb = Arc::clone(&smart_fallback);
                async move {
                    evaluate_single_trashed_video(
                        &target,
                        &trashed_asset,
                        &vid_index,
                        &rr_live_ids,
                        &hold_live_ids,
                        &cache,
                        &hi_cache,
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
                    "[{}] 휴지통 항목 역검증 진행 중... ({}/{}건)",
                    mode_tag, done, total_trashed
                )
            })
            .await;
    }

    entries.sort_by(|a, b| {
        let rank = |v: TrashAuditVerdict| match v {
            TrashAuditVerdict::RestoreRecommended => 0u8,
            TrashAuditVerdict::NeedsReview => 1u8,
            TrashAuditVerdict::NoMatch => 2u8,
            TrashAuditVerdict::SafeDuplicate => 3u8,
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
            skipped_videos: skipped_other,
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
                    "[{}] 완료 — 사진 {}건 · 동영상 {}건 스캔 · 중복 확인 {}건 · 복원 권장 {}건 · 확인 필요 {}건 · 유사본 없음(단독) {}건 · 기타 제외 {}건 (Smart Search {}건 / 폴백 {}건)",
                    mode_tag,
                    s.total_trashed_images,
                    s.total_trashed_videos,
                    s.safe_duplicate,
                    s.restore_recommended,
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

    // Execute bulk permanent delete for Pending SafeDuplicate entries ONLY.
    // Process images before videos so externally restored Live Photo stills protect companion videos.
    let mut pending_indices: Vec<usize> = report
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
    pending_indices.sort_by_key(|&idx| (report.entries[idx].trashed.media_kind == "VIDEO", idx));

    if pending_indices.is_empty() {
        state
            .finish_job(
                "repair",
                format!(
                    "[{}] 일괄 영구 삭제할 '중복 확인됨' 대기 항목이 없습니다 (기타 제외 {}건).",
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
    let mut restored_live_video_ids: HashSet<String> = HashSet::new();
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
            if report.entries[entry_idx].trashed.media_kind == "VIDEO"
                && restored_live_video_ids.contains(&trashed_id)
            {
                skipped_reverify += 1;
                report.entries[entry_idx].verdict = TrashAuditVerdict::RestoreRecommended;
                report.entries[entry_idx].reason =
                    "삭제 직전 복원된 라이브포토에서 참조 중인 연결 영상(livePhotoVideoId) — 삭제 금지 · 복원 권장"
                        .to_string();
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }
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
                Ok(Some(t_detail)) => {
                    if let Some(vid_id) = t_detail
                        .live_photo_video_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        restored_live_video_ids.insert(vid_id.to_string());
                    }
                    if let Some(ref vid_id) = report.entries[entry_idx].trashed.live_photo_video_id
                    {
                        restored_live_video_ids.insert(vid_id.clone());
                    }
                    skipped_reverify += 1;
                    report.entries[entry_idx].resolution = TrashAuditResolution::Restored;
                    report.entries[entry_idx].reason =
                        "삭제 직전 재조회 결과 휴지통 항목이 이미 사진첩으로 복원되어 영구 삭제를 건너뛰었습니다"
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
                "[{}] 완료 — 중복 확인 항목 {}건 영구 삭제 (생존 재확인 보류 {}건, 배치 실패 {}건, 기타 제외 {}건)",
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

/// Non-destructively restores pending `RestoreRecommended` items (Live Photo companion videos and
/// pure quality/RAW/bitrate/truncation regressions) after verifying each item is still in Trash.
pub async fn run_restore_recommended_trash_with_limit(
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
        "휴지통 복원 권장 Dry-Run"
    } else {
        "휴지통 복원 권장 일괄 복원"
    };

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    let immich_target = Arc::new(ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter,
    ));

    let existing_reusable = if !dry_run && limit.is_none() {
        let guard = state.trash_audit_report.read().await;
        guard.as_ref().and_then(|r| {
            let same_server = r
                .immich_url
                .trim()
                .trim_end_matches('/')
                .eq_ignore_ascii_case(config.immich_url.trim().trim_end_matches('/'));
            let policy_current = r.policy_version >= TRASH_AUDIT_POLICY_VERSION;
            let has_pending_restore = r.entries.iter().any(|e| {
                e.verdict == TrashAuditVerdict::RestoreRecommended
                    && e.resolution == TrashAuditResolution::Pending
            });
            if same_server && policy_current && has_pending_restore {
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
                JobState::Syncing,
                None,
                format!(
                    "[{}] 저장된 역검증 리포트의 '복원 권장' 대기 항목 {}건을 대상으로 상태 재확인 후 일괄 복원을 진행합니다.",
                    mode_tag, rep.summary.pending_restore_recommended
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

    let pending_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter_map(|(idx, e)| {
            if e.verdict == TrashAuditVerdict::RestoreRecommended
                && e.resolution == TrashAuditResolution::Pending
            {
                Some(idx)
            } else {
                None
            }
        })
        .collect();

    if dry_run {
        let count = pending_indices.len() as u64;
        state
            .finish_job(
                "repair",
                format!(
                    "[{}] 완료 — 복원 권장 대기 항목 {}건 확인 (실제 복원 없음).",
                    mode_tag, count
                ),
            )
            .await;
        return Ok(count);
    }

    if pending_indices.is_empty() {
        state
            .finish_job(
                "repair",
                format!(
                    "[{}] 일괄 복원할 '복원 권장' 대기 항목이 없습니다.",
                    mode_tag
                ),
            )
            .await;
        return Ok(0);
    }

    let total_targets = pending_indices.len() as u64;
    state
        .begin_phase("repair", JobState::Syncing, total_targets)
        .await;

    let mut restored_now = 0u64;
    let mut skipped_reverify = 0u64;
    let mut failed_batches = 0u64;
    let report_path = config.trash_audit_report_path();

    for idx_chunk in pending_indices.chunks(DELETE_CHUNK_SIZE) {
        if state.is_stopping() {
            state
                .finish_job(
                    "repair",
                    format!(
                        "[{}] 일괄 복원 중 안전 일시정지되었습니다 (복원 {}건, 상태 변경 보류 {}건).",
                        mode_tag, restored_now, skipped_reverify
                    ),
                )
                .await;
            return Ok(restored_now);
        }

        let mut verified_indices: Vec<usize> = Vec::new();
        let mut verified_ids: Vec<String> = Vec::new();
        let mut chunk_restored_live_vids: Vec<String> = Vec::new();

        for &entry_idx in idx_chunk {
            if state.is_stopping() {
                break;
            }
            let trashed_id = report.entries[entry_idx].trashed.id.clone();
            match immich_target.get_asset_detail(&trashed_id).await {
                Ok(Some(detail)) if detail.is_trashed => {
                    verified_indices.push(entry_idx);
                    verified_ids.push(trashed_id);
                }
                Ok(Some(detail)) => {
                    if let Some(vid_id) = detail
                        .live_photo_video_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        chunk_restored_live_vids.push(vid_id.to_string());
                    }
                    if let Some(ref vid_id) = report.entries[entry_idx].trashed.live_photo_video_id
                    {
                        chunk_restored_live_vids.push(vid_id.clone());
                    }
                    skipped_reverify += 1;
                    report.entries[entry_idx].resolution = TrashAuditResolution::Restored;
                    report.entries[entry_idx].reason =
                        "복원 직전 재조회 결과 이미 사진첩으로 복원된 항목입니다".to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
                Ok(None) => {
                    skipped_reverify += 1;
                    report.entries[entry_idx].resolution = TrashAuditResolution::Deleted;
                    report.entries[entry_idx].reason =
                        "복원 직전 재조회 결과 이미 Immich에서 영구 삭제된 항목입니다".to_string();
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
                Err(_) => {
                    skipped_reverify += 1;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                }
            }
        }

        let upgrade_companions = |entries: &mut [TrashAuditEntry], vid_ids: &[String]| {
            for vid_id in vid_ids {
                for companion in entries.iter_mut() {
                    if companion.trashed.id == *vid_id
                        && companion.verdict != TrashAuditVerdict::RestoreRecommended
                        && companion.resolution == TrashAuditResolution::Pending
                    {
                        companion.verdict = TrashAuditVerdict::RestoreRecommended;
                        companion.reason =
                            "복원된 라이브포토에서 참조 중인 연결 영상(livePhotoVideoId) — 삭제 금지 · 복원 권장"
                                .to_string();
                    }
                }
            }
        };

        if state.is_stopping() {
            upgrade_companions(&mut report.entries, &chunk_restored_live_vids);
            report.recompute_summary();
            if let Err(err) = save_report(&report_path, &report) {
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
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
                        "[{}] 일괄 복원 중 안전 일시정지되었습니다 (복원 {}건, 상태 변경 보류 {}건).",
                        mode_tag, restored_now, skipped_reverify
                    ),
                )
                .await;
            return Ok(restored_now);
        }

        if !verified_ids.is_empty() {
            match immich_target.restore_trashed_assets(&verified_ids).await {
                Ok(()) => {
                    let count = verified_indices.len() as u64;
                    for entry_idx in verified_indices {
                        report.entries[entry_idx].resolution = TrashAuditResolution::Restored;
                        if let Some(ref vid_id) =
                            report.entries[entry_idx].trashed.live_photo_video_id
                        {
                            chunk_restored_live_vids.push(vid_id.clone());
                        }
                    }
                    restored_now += count;
                    state.processed_files.fetch_add(count, Ordering::SeqCst);
                }
                Err(err) => {
                    failed_batches += 1;
                    state
                        .emit_error(
                            "repair",
                            JobState::Syncing,
                            None,
                            format!(
                                "[{}] 일괄 복원 배치 실패 ({}건): {}",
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

        upgrade_companions(&mut report.entries, &chunk_restored_live_vids);

        report.recompute_summary();
        if let Err(err) = save_report(&report_path, &report) {
            state
                .emit_warn(
                    "repair",
                    JobState::Syncing,
                    None,
                    format!("[{}] 리포트 저장 경고: {}", mode_tag, err),
                )
                .await;
        }
        *state.trash_audit_report.write().await = Some(report.clone());

        state
            .emit_progress_throttled("repair", JobState::Syncing, None, || {
                format!(
                    "[{}] 복원 권장 항목 일괄 복원 진행 중... (복원 {}건 / 보류 {}건 / 대상 {}건)",
                    mode_tag, restored_now, skipped_reverify, total_targets
                )
            })
            .await;
    }

    state
        .finish_job(
            "repair",
            format!(
                "[{}] 완료 — 복원 권장 항목 {}건 사진첩으로 복원 (상태 변경 보류 {}건, 배치 실패 {}건)",
                mode_tag, restored_now, skipped_reverify, failed_batches
            ),
        )
        .await;

    Ok(restored_now)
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
            let mut restored_live_vid: Option<String> = None;
            if let Some(entry) = report.entries.iter_mut().find(|e| e.trashed.id == asset_id) {
                entry.resolution = new_resolution;
                if new_resolution == TrashAuditResolution::Restored {
                    restored_live_vid = entry.trashed.live_photo_video_id.clone();
                }
                updated_entry = Some(entry.clone());
            }
            if let Some(vid_id) = restored_live_vid {
                for companion in report.entries.iter_mut() {
                    if companion.trashed.id == vid_id
                        && companion.verdict != TrashAuditVerdict::RestoreRecommended
                        && companion.resolution == TrashAuditResolution::Pending
                    {
                        companion.verdict = TrashAuditVerdict::RestoreRecommended;
                        companion.reason =
                            "복원된 라이브포토에서 참조 중인 연결 영상(livePhotoVideoId) — 삭제 금지 · 복원 권장"
                                .to_string();
                    }
                }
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
    use crate::visual::{SAFE_MAX_CHROMA_MAE, SAFE_MAX_COLOR_MAE, SAFE_MAX_PATCH_MAE};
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
            media_kind: "IMAGE".to_string(),
            width: Some(w),
            height: Some(h),
            file_size: Some(1_000_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            duration_secs: None,
            live_photo_video_id: None,
            duplicate_id: None,
        }
    }

    fn dummy_video_summary(
        id: &str,
        name: &str,
        w: i64,
        h: i64,
        file_size: i64,
        duration_secs: Option<f64>,
    ) -> TrashAuditAssetSummary {
        TrashAuditAssetSummary {
            id: id.to_string(),
            original_file_name: name.to_string(),
            media_kind: "VIDEO".to_string(),
            width: Some(w),
            height: Some(h),
            file_size: Some(file_size),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            duration_secs,
            live_photo_video_id: None,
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
            media_kind: "IMAGE".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: true,
            capture_epoch: None,
            duration_secs: None,
            checksum_hex: None,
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
        assert_eq!(verdict, TrashAuditVerdict::RestoreRecommended);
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
        assert_eq!(verdict, TrashAuditVerdict::RestoreRecommended);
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
            media_kind: "IMAGE".to_string(),
            width: Some(800),
            height: Some(600),
            file_size: Some(200_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duration_secs: None,
            checksum_hex: None,
            duplicate_id: None,
            format_tier: 1,
        };
        let fullres_meta = ActiveImageMeta {
            id: "m-fullres".to_string(),
            original_file_name: "IMG_010.heic".to_string(),
            media_kind: "IMAGE".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_500_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duration_secs: None,
            checksum_hex: None,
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
        assert_eq!(v_low, TrashAuditVerdict::RestoreRecommended);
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
            media_kind: "IMAGE".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: false,
            capture_epoch: None,
            duration_secs: None,
            checksum_hex: None,
            duplicate_id: Some("dup-group-1".to_string()),
            format_tier: 1,
        };
        let smart_meta = ActiveImageMeta {
            id: "m-smart".to_string(),
            original_file_name: "IMG_999.jpg".to_string(),
            media_kind: "IMAGE".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(1_000_000),
            capture_time: None,
            exif_capture_time: None,
            has_camera_exif: false,
            capture_epoch: None,
            duration_secs: None,
            checksum_hex: None,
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
                media_kind: "IMAGE".to_string(),
                width: Some(w),
                height: Some(h),
                file_size: Some(1_000_000),
                capture_time: None,
                exif_capture_time: None,
                has_camera_exif: false,
                capture_epoch: epoch,
                duration_secs: None,
                checksum_hex: None,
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
            media_kind: "IMAGE".to_string(),
            width: Some(800),
            height: Some(600),
            file_size: Some(200_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duration_secs: None,
            checksum_hex: None,
            duplicate_id: None,
            format_tier: 1,
        };
        let fullres_burst_meta = ActiveImageMeta {
            id: "m-full-burst".to_string(),
            original_file_name: "IMG_5001.jpg".to_string(),
            media_kind: "IMAGE".to_string(),
            width: Some(4032),
            height: Some(3024),
            file_size: Some(2_500_000),
            capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            exif_capture_time: Some("2025-05-01T10:00:00Z".to_string()),
            has_camera_exif: true,
            capture_epoch: Some(1_746_093_600),
            duration_secs: None,
            checksum_hex: None,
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

        // Burst-only NeedsReview MUST also outrank RestoreRecommended so the 2nd-pass preview
        // check runs on the full-res burst candidate before falling back to a low-res copy.
        assert!(is_better_candidate_match_with_burst_rank(
            TrashAuditVerdict::NeedsReview,
            true,
            &perfect_sim,
            &fullres_burst_meta,
            TrashAuditVerdict::RestoreRecommended,
            false,
            &slightly_higher_sim,
            &lowres_meta,
        ));
        assert!(!is_better_candidate_match_with_burst_rank(
            TrashAuditVerdict::RestoreRecommended,
            false,
            &slightly_higher_sim,
            &lowres_meta,
            TrashAuditVerdict::NeedsReview,
            true,
            &perfect_sim,
            &fullres_burst_meta,
        ));

        // RestoreRecommended MUST outrank non-burst NeedsReview.
        assert!(is_better_candidate_match_with_burst_rank(
            TrashAuditVerdict::RestoreRecommended,
            false,
            &perfect_sim,
            &fullres_burst_meta,
            TrashAuditVerdict::NeedsReview,
            false,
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

        let v4_json = legacy_json.replacen(
            "\"immich_url\": \"http://localhost:2283\",",
            "\"immich_url\": \"http://localhost:2283\",\n            \"policy_version\": 4,",
            1,
        );
        let parsed_v4: TrashAuditReport = serde_json::from_str(&v4_json).unwrap();
        assert_eq!(parsed_v4.policy_version, 4);
        assert!(parsed_v4.policy_version < TRASH_AUDIT_POLICY_VERSION);
        assert_eq!(parsed_v4.summary.total_trashed_videos, 0);
        assert_eq!(parsed_v4.summary.restore_recommended, 0);
        assert_eq!(parsed_v4.summary.pending_restore_recommended, 0);
        assert_eq!(parsed_v4.entries[0].trashed.media_kind, "IMAGE");
        assert_eq!(parsed_v4.entries[0].trashed.duration_secs, None);

        let v5_json = legacy_json.replacen(
            "\"immich_url\": \"http://localhost:2283\",",
            "\"immich_url\": \"http://localhost:2283\",\n            \"policy_version\": 5,",
            1,
        );
        let parsed_v5: TrashAuditReport = serde_json::from_str(&v5_json).unwrap();
        assert_eq!(parsed_v5.policy_version, 5);
        assert!(parsed_v5.policy_version < TRASH_AUDIT_POLICY_VERSION);
        assert_eq!(parsed_v5.summary.restore_recommended, 0);
        assert_eq!(parsed_v5.summary.pending_restore_recommended, 0);

        let v6_json = legacy_json.replacen(
            "\"immich_url\": \"http://localhost:2283\",",
            "\"immich_url\": \"http://localhost:2283\",\n            \"policy_version\": 6,",
            1,
        );
        let parsed_v6: TrashAuditReport = serde_json::from_str(&v6_json).unwrap();
        assert_eq!(parsed_v6.policy_version, 6);
        assert!(parsed_v6.policy_version < TRASH_AUDIT_POLICY_VERSION);
    }

    #[test]
    fn test_video_checksum_exact_match_is_safe_duplicate() {
        let trashed = dummy_video_summary("tv1", "CLIP_001.MOV", 1920, 1080, 10_000_000, Some(15.0));
        let matched = dummy_video_summary("mv1", "CLIP_001.mp4", 1920, 1080, 10_000_000, Some(15.0));

        // Checksum exact match passes even when thumbnails are unavailable.
        let (verdict, reason, sim, skip_hires) = classify_video_candidate_match(
            &trashed,
            None,
            true,
            None,
            None,
            &matched,
            None,
            true,
            None,
            None,
            CandidateSource::Checksum,
            true,
            true,
            LivePhotoVideoRef::None,
            false,
        );
        assert_eq!(verdict, TrashAuditVerdict::SafeDuplicate);
        assert!(reason.contains("SHA-1 체크섬 완전 일치"));
        assert!(sim.is_none());
        assert!(skip_hires);
    }

    #[test]
    fn test_video_live_photo_referenced_blocks_safe_duplicate_even_on_checksum_match() {
        let trashed = dummy_video_summary("tv-lp", "IMG_1234.MOV", 1440, 1920, 3_000_000, Some(3.0));
        let matched = dummy_video_summary("mv-lp", "IMG_1234.MOV", 1440, 1920, 3_000_000, Some(3.0));

        let (verdict, reason, _, skip_hires) = classify_video_candidate_match(
            &trashed,
            None,
            true,
            None,
            None,
            &matched,
            None,
            true,
            None,
            None,
            CandidateSource::Checksum,
            true,
            true,
            LivePhotoVideoRef::ActiveOrRestoreRecommended,
            false,
        );
        assert_eq!(verdict, TrashAuditVerdict::RestoreRecommended);
        assert!(reason.contains("라이브포토"));
        assert!(!skip_hires);

        // Trashed NeedsReview/NoMatch Live Photo companion MUST stay in NeedsReview (protected from
        // auto-delete, yet NOT bulk-restored as an orphaned video).
        let (hold_verdict, hold_reason, _, hold_skip_hires) = classify_video_candidate_match(
            &trashed,
            None,
            true,
            None,
            None,
            &matched,
            None,
            true,
            None,
            None,
            CandidateSource::Checksum,
            true,
            true,
            LivePhotoVideoRef::TrashedHold,
            false,
        );
        assert_eq!(hold_verdict, TrashAuditVerdict::NeedsReview);
        assert!(hold_reason.contains("라이브포토"));
        assert!(hold_reason.contains("자동 삭제 보호 보류"));
        assert!(!hold_skip_hires);
    }

    #[test]
    fn test_video_quality_duration_and_filesize_regression_downgrade_to_needs_review() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();

        // 1. Resolution downgrade (trashed 4K > matched 1080p)
        let trashed_4k = dummy_video_summary("tv-4k", "VID_1.mp4", 3840, 2160, 50_000_000, Some(20.0));
        let matched_hd = dummy_video_summary("mv-hd", "VID_1.mp4", 1920, 1080, 50_000_000, Some(20.0));
        let (v_res, r_res, _, _) = classify_video_candidate_match(
            &trashed_4k,
            None,
            true,
            None,
            Some(&sig),
            &matched_hd,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_res, TrashAuditVerdict::RestoreRecommended);
        assert!(r_res.contains("고해상도"));

        // 2. Duration downgrade (trashed 30.0s > matched 28.5s -> exceeds +1.0s & +1%)
        let trashed_long = dummy_video_summary("tv-long", "VID_2.mp4", 1920, 1080, 20_000_000, Some(30.0));
        let matched_short = dummy_video_summary("mv-short", "VID_2.mp4", 1920, 1080, 20_000_000, Some(28.5));
        let (v_dur, r_dur, _, _) = classify_video_candidate_match(
            &trashed_long,
            None,
            true,
            None,
            Some(&sig),
            &matched_short,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_dur, TrashAuditVerdict::RestoreRecommended);
        assert!(r_dur.contains("재생시간 역전"));

        // 3. Filesize/bitrate downgrade (trashed 40MB > matched 20MB * 1.5)
        let trashed_big = dummy_video_summary("tv-big", "VID_3.mp4", 1920, 1080, 40_000_000, Some(20.0));
        let matched_small = dummy_video_summary("mv-small", "VID_3.mp4", 1920, 1080, 20_000_000, Some(20.0));
        let (v_sz, r_sz, _, _) = classify_video_candidate_match(
            &trashed_big,
            None,
            true,
            None,
            Some(&sig),
            &matched_small,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_sz, TrashAuditVerdict::RestoreRecommended);
        assert!(r_sz.contains("용량·비트레이트 역전"));
    }

    #[test]
    fn test_video_duration_mismatch_and_missing_duration_fail_closed() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();

        // Missing duration -> Fail-Closed NeedsReview
        let trashed_nodur = dummy_video_summary("tv-nd", "VID_4.mp4", 1920, 1080, 10_000_000, None);
        let matched_dur = dummy_video_summary("mv-d", "VID_4.mp4", 1920, 1080, 10_000_000, Some(15.0));
        let (v_nd, r_nd, _, _) = classify_video_candidate_match(
            &trashed_nodur,
            None,
            true,
            None,
            Some(&sig),
            &matched_dur,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_nd, TrashAuditVerdict::NeedsReview);
        assert!(r_nd.contains("재생시간 정보 누락"));

        // Large duration mismatch with identical thumbnail -> NeedsReview (review band)
        let trashed_120s = dummy_video_summary("tv-120", "VID_5.mp4", 1920, 1080, 10_000_000, Some(120.0));
        let matched_10s = dummy_video_summary("mv-10", "VID_5.mp4", 1920, 1080, 10_000_000, Some(10.0));
        let (v_mm, r_mm, _, _) = classify_video_candidate_match(
            &trashed_120s,
            None,
            true,
            None,
            Some(&sig),
            &matched_10s,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_mm, TrashAuditVerdict::NeedsReview);
        assert!(r_mm.contains("재생시간 차이"));

        // Different thumbnail & different duration -> NoMatch
        let diff_img = make_different_pattern(160, 120);
        let diff_sig = decode_image_signature(&encode_rgb(&diff_img, ImageFormat::Png)).unwrap();
        let (v_nm, _, _, _) = classify_video_candidate_match(
            &trashed_120s,
            None,
            true,
            None,
            Some(&diff_sig),
            &matched_10s,
            None,
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            true,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(v_nm, TrashAuditVerdict::NoMatch);
    }

    #[test]
    fn test_video_burst_sequential_filenames_hold_in_needs_review() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();

        let trashed = dummy_video_summary("tv-seq", "IMG_6002.MOV", 1920, 1080, 10_000_000, Some(8.0));
        let matched = dummy_video_summary("mv-seq", "IMG_6001.MOV", 1920, 1080, 10_000_000, Some(8.0));
        let (verdict, reason, _, skip_hires) = classify_video_candidate_match(
            &trashed,
            Some("2025-05-01T10:00:00Z"),
            true,
            None,
            Some(&sig),
            &matched,
            Some("2025-05-01T10:00:00Z"),
            true,
            None,
            Some(&sig),
            CandidateSource::DuplicateId,
            false,
            false,
            LivePhotoVideoRef::None,
            true,
        );
        assert_eq!(verdict, TrashAuditVerdict::NeedsReview);
        assert!(reason.contains("연번 파일명"));
        assert!(!skip_hires);
    }

    #[test]
    fn test_should_prefer_preview_for_asset_meta_cases() {
        assert!(should_prefer_preview_for_asset_meta(
            "IMAGE",
            "shot.png",
            Some(1000),
            Some(1000)
        ));
        assert!(should_prefer_preview_for_asset_meta(
            "IMAGE",
            "tall.jpg",
            Some(1080),
            Some(2340)
        ));
        assert!(should_prefer_preview_for_asset_meta(
            "IMAGE",
            "wide.jpg",
            Some(2560),
            Some(1080)
        ));
        assert!(!should_prefer_preview_for_asset_meta(
            "IMAGE",
            "normal.jpg",
            Some(4032),
            Some(3024)
        ));
        assert!(!should_prefer_preview_for_asset_meta(
            "VIDEO",
            "clip.png",
            Some(1080),
            Some(2340)
        ));
    }

    #[test]
    fn test_video_strict_duration_truncation_and_short_take_guards() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();

        // 1. Short-clip truncation (2.0s vs 1.1s -> 45% missing) -> RestoreRecommended
        let t_2s = dummy_video_summary("tv-2s", "VID_A.mp4", 1920, 1080, 2_000_000, Some(2.0));
        let m_1s = dummy_video_summary("mv-1s", "VID_A.mp4", 1920, 1080, 2_000_000, Some(1.1));
        let (v1, r1, _, _) = classify_video_candidate_match(
            &t_2s, None, true, None, Some(&sig), &m_1s, None, true, None, Some(&sig),
            CandidateSource::DuplicateId, false, true, LivePhotoVideoRef::None, true,
        );
        assert_eq!(v1, TrashAuditVerdict::RestoreRecommended, "reason={}", r1);
        assert!(r1.contains("재생시간 역전"), "reason={}", r1);

        // 2. Long-clip truncation (3600s vs 3565s -> 35s missing) -> RestoreRecommended
        let t_hr = dummy_video_summary("tv-hr", "VID_B.mp4", 1920, 1080, 2_000_000_000, Some(3600.0));
        let m_hr = dummy_video_summary("mv-hr", "VID_B.mp4", 1920, 1080, 2_000_000_000, Some(3565.0));
        let (v2, r2, _, _) = classify_video_candidate_match(
            &t_hr, None, true, None, Some(&sig), &m_hr, None, true, None, Some(&sig),
            CandidateSource::DuplicateId, false, true, LivePhotoVideoRef::None, true,
        );
        assert_eq!(v2, TrashAuditVerdict::RestoreRecommended, "reason={}", r2);
        assert!(r2.contains("재생시간 역전"), "reason={}", r2);

        // 3. Distinct short take (2.0s vs 3.9s) -> NeedsReview
        let m_39 = dummy_video_summary("mv-39", "VID_A.mp4", 1920, 1080, 2_000_000, Some(3.9));
        let (v3, r3, _, _) = classify_video_candidate_match(
            &t_2s, None, true, None, Some(&sig), &m_39, None, true, None, Some(&sig),
            CandidateSource::DuplicateId, false, true, LivePhotoVideoRef::None, true,
        );
        assert_eq!(v3, TrashAuditVerdict::NeedsReview, "reason={}", r3);
        assert!(r3.contains("재생시간 차이"), "reason={}", r3);

        // 4. Container rounding delta (1.0s vs 1.08s) -> SafeDuplicate
        let t_100 = dummy_video_summary("tv-100", "VID_C.mp4", 1920, 1080, 1_500_000, Some(1.0));
        let m_108 = dummy_video_summary("mv-108", "VID_C.mp4", 1920, 1080, 1_500_000, Some(1.08));
        let (v4, r4, _, _) = classify_video_candidate_match(
            &t_100, None, true, None, Some(&sig), &m_108, None, true, None, Some(&sig),
            CandidateSource::DuplicateId, false, true, LivePhotoVideoRef::None, true,
        );
        assert_eq!(v4, TrashAuditVerdict::SafeDuplicate, "reason={}", r4);
    }

    #[test]
    fn test_video_non_checksum_requires_corroboration_and_exif_missing_time_guard() {
        let img = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&img, ImageFormat::Png)).unwrap();

        let trashed = dummy_video_summary("tv-cap", "clip_a.mp4", 1920, 1080, 10_000_000, Some(10.0));
        let matched = dummy_video_summary("mv-cap", "clip_b.mp4", 1920, 1080, 10_000_000, Some(10.0));

        // CaptureTime-only without duplicateId or stem match -> NeedsReview
        let (v_cap, r_cap, _, _) = classify_video_candidate_match(
            &trashed, None, false, Some(1_700_000_000), Some(&sig),
            &matched, None, false, Some(1_700_000_000), Some(&sig),
            CandidateSource::CaptureTime, false, false, LivePhotoVideoRef::None, false,
        );
        assert_eq!(v_cap, TrashAuditVerdict::NeedsReview, "reason={}", r_cap);
        assert!(r_cap.contains("단일 키프레임"), "reason={}", r_cap);

        // SmartSearch-only without duplicateId or stem match -> NeedsReview
        let (v_smart, r_smart, _, _) = classify_video_candidate_match(
            &trashed, None, false, Some(1_700_000_000), Some(&sig),
            &matched, None, false, Some(1_700_000_000), Some(&sig),
            CandidateSource::SmartSearch, false, false, LivePhotoVideoRef::None, false,
        );
        assert_eq!(v_smart, TrashAuditVerdict::NeedsReview, "reason={}", r_smart);
        assert!(r_smart.contains("단일 키프레임"), "reason={}", r_smart);

        // EXIF-missing 5s capture_epoch delta on non-same-stem DuplicateId -> NeedsReview
        let (v_time, r_time, _, _) = classify_video_candidate_match(
            &trashed, None, false, Some(1_700_000_005), Some(&sig),
            &matched, None, false, Some(1_700_000_000), Some(&sig),
            CandidateSource::DuplicateId, false, false, LivePhotoVideoRef::None, true,
        );
        assert_eq!(v_time, TrashAuditVerdict::NeedsReview, "reason={}", r_time);
        assert!(r_time.contains("촬영시각 5초 차이"), "reason={}", r_time);
    }

    #[test]
    fn test_image_trash_audit_parity_rotated_and_cropped_natural_photo_and_reverse_crop_block() {
        let base = make_colorful_pattern(240, 180);
        let rotated_90 = image::imageops::rotate90(&base);
        // 1:1 center crop of natural photo (same fixture geometry as visual.rs crop test)
        let cropped = image::imageops::crop_imm(&base, 30, 0, 180, 180).to_image();

        let sig_base = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_rot = decode_image_signature(&encode_rgb(&rotated_90, ImageFormat::Png)).unwrap();
        let sig_crop = decode_image_signature(&encode_rgb(&cropped, ImageFormat::Png)).unwrap();

        let natural_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: crate::visual::ContentDomain::NaturalPhoto,
            domain_b: crate::visual::ContentDomain::NaturalPhoto,
        };

        // 1. Trashed rotated natural photo vs active unrotated natural photo -> SafeDuplicate
        let t_rot = dummy_summary("t-rot", "IMG_8801.jpg", 3024, 4032);
        let m_base = dummy_summary("m-base", "IMG_8801.heic", 4032, 3024);
        let (_, v_rot, r_rot, _, tag_rot) = classify_image_candidate_with_signatures(
            &t_rot,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_rot,
            &m_base,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_base,
            natural_ctx,
            false,
        );
        assert_eq!(v_rot, TrashAuditVerdict::SafeDuplicate, "reason={}", r_rot);
        assert_eq!(tag_rot, Some("회전 사본"));

        // 2. Trashed cropped natural photo vs active full natural photo -> SafeDuplicate
        let t_crop = dummy_summary("t-crop", "IMG_8802_crop.jpg", 3024, 3024);
        let m_full = dummy_summary("m-full", "IMG_8802.heic", 4032, 3024);
        let (_, v_crop, r_crop, _, tag_crop) = classify_image_candidate_with_signatures(
            &t_crop,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_crop,
            &m_full,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_base,
            natural_ctx,
            false,
        );
        assert_eq!(v_crop, TrashAuditVerdict::SafeDuplicate, "reason={}", r_crop);
        assert_eq!(tag_crop, Some("크롭·테두리 잘림 사본"));

        // 3. Reverse crop (trashed uncropped full photo vs active cropped photo) -> NEVER SafeDuplicate!
        let (_, v_rev, r_rev, _, _) = classify_image_candidate_with_signatures(
            &m_full,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_base,
            &t_crop,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_crop,
            natural_ctx,
            false,
        );
        assert_ne!(
            v_rev,
            TrashAuditVerdict::SafeDuplicate,
            "reverse crop must never be auto-deleted: {}",
            r_rev
        );
    }

    #[test]
    fn test_image_trash_audit_parity_same_stem_color_profile_and_low_variance() {
        // 1. Same unique stem slight Display P3 <-> sRGB color-profile shift -> SafeDuplicate
        let base = make_colorful_pattern(160, 120);
        let shifted = shift_channels(&base, 10, 0, -10);
        let sig_base = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_shift = decode_image_signature(&encode_rgb(&shifted, ImageFormat::Png)).unwrap();
        let same_stem_ctx = DuplicatePairContext {
            same_unique_stem: true,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: crate::visual::ContentDomain::NaturalPhoto,
            domain_b: crate::visual::ContentDomain::NaturalPhoto,
        };
        let t_cp = dummy_summary("t-cp", "IMG_7701.jpg", 4032, 3024);
        let m_cp = dummy_summary("m-cp", "IMG_7701.heic", 4032, 3024);
        let (_, v_cp, r_cp, _, tag_cp) = classify_image_candidate_with_signatures(
            &t_cp,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_shift,
            &m_cp,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_base,
            same_stem_ctx,
            false,
        );
        assert_eq!(v_cp, TrashAuditVerdict::SafeDuplicate, "reason={}", r_cp);
        assert_eq!(tag_cp, Some("색공간 변환 사본"));

        // 2. Identical low-variance/solid frames with same unique stem -> SafeDuplicate (parity with Smart Merge v7)
        let solid = RgbImage::from_pixel(64, 64, Rgb([12, 12, 12]));
        let sig_solid = decode_image_signature(&encode_rgb(&solid, ImageFormat::Png)).unwrap();
        let t_sol = dummy_summary("t-sol", "IMG_7702.jpg", 4032, 3024);
        let m_sol = dummy_summary("m-sol", "IMG_7702.heic", 4032, 3024);
        let (_, v_sol, r_sol, _, tag_sol) = classify_image_candidate_with_signatures(
            &t_sol,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_solid,
            &m_sol,
            Some("2025-05-01T10:00:00Z"),
            true,
            &sig_solid,
            same_stem_ctx,
            false,
        );
        assert_eq!(v_sol, TrashAuditVerdict::SafeDuplicate, "reason={}", r_sol);
        assert_eq!(tag_sol, Some("동일 파일명 저대비 사본"));
    }

    #[test]
    fn test_mixed_regression_with_ambiguity_stays_in_needs_review() {
        let base = make_colorful_pattern(160, 120);
        let sig = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig, &sig);

        // 1. Image with BOTH resolution_downgrade AND sequential burst metadata -> NeedsReview (not RestoreRecommended)
        let t_img = dummy_summary("t-mix-i", "IMG_9002.jpg", 4032, 3024);
        let m_img = dummy_summary("m-mix-i", "IMG_9001.jpg", 800, 600);
        let (v_img, r_img, _) = classify_candidate_match_detailed(
            &t_img,
            Some("2025-05-01T10:00:00Z"),
            true,
            &m_img,
            Some("2025-05-01T10:00:00Z"),
            true,
            sim,
            false,
        );
        assert_eq!(v_img, TrashAuditVerdict::NeedsReview, "reason={}", r_img);
        assert!(r_img.contains("고해상도"));
        assert!(r_img.contains("연번 파일명"));

        // 2. Image with BOTH resolution_downgrade AND chroma_mae violation -> NeedsReview
        let gray = make_grayscale_copy(&base);
        let sig_gray = decode_image_signature(&encode_rgb(&gray, ImageFormat::Png)).unwrap();
        let sim_gray = compare_signatures(&sig, &sig_gray);
        let t_img_c = dummy_summary("t-mix-c", "IMG_9003.jpg", 4032, 3024);
        let m_img_c = dummy_summary("m-mix-c", "IMG_9003_bw.jpg", 800, 600);
        let (v_img_c, r_img_c, _) = classify_candidate_match_detailed(
            &t_img_c,
            Some("2025-05-01T10:00:00Z"),
            true,
            &m_img_c,
            Some("2025-05-01T10:00:00Z"),
            true,
            sim_gray,
            false,
        );
        assert_eq!(v_img_c, TrashAuditVerdict::NeedsReview, "reason={}", r_img_c);

        // 3. Video with BOTH filesize regression AND CaptureTime-only (no corroboration) -> NeedsReview
        let t_vid = dummy_video_summary("tv-mix", "clip_a.mp4", 1920, 1080, 40_000_000, Some(20.0));
        let m_vid = dummy_video_summary("mv-mix", "clip_b.mp4", 1920, 1080, 15_000_000, Some(20.0));
        let (v_vid, r_vid, _, _) = classify_video_candidate_match(
            &t_vid,
            None,
            false,
            Some(1_700_000_000),
            Some(&sig),
            &m_vid,
            None,
            false,
            Some(1_700_000_000),
            Some(&sig),
            CandidateSource::CaptureTime,
            false,
            false,
            LivePhotoVideoRef::None,
            false,
        );
        assert_eq!(v_vid, TrashAuditVerdict::NeedsReview, "reason={}", r_vid);
        assert!(r_vid.contains("용량·비트레이트 역전"));
        assert!(r_vid.contains("단일 키프레임"));
    }

    #[test]
    fn test_video_preview_keyframe_drift_safe_boundaries() {
        let base_sim = VisualSimilarity {
            dhash_distance: 4,
            rgb_correlation: 0.976,
            color_mae: 0.02,
            chroma_mae: 0.011,
            max_patch_chroma_mae: 0.02,
            max_patch_mae: 0.37,
            p98_luma_diff: 0.41,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let t_ok = dummy_video_summary("t1", "IMG_5913(1).MOV", 1920, 1080, 59_000_000, Some(77.113));
        let m_ok = dummy_video_summary("m1", "IMG_5913.MOV", 1920, 1080, 118_000_000, Some(77.047));
        let ep = Some(1_700_000_000i64);

        // 1. Valid AAC-padded same-stem/same-time smaller or equal-size copy passes even with high patch/p98 drift
        assert!(is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, Some(1_700_000_001), &base_sim));
        let mut t_eq = t_ok.clone();
        t_eq.file_size = m_ok.file_size;
        assert!(is_video_preview_keyframe_drift_safe(&t_eq, ep, &m_ok, ep, &base_sim));

        // 2. Larger trashed file size -> false
        let t_bigger = dummy_video_summary("t2", "IMG_5913.MOV", 1920, 1080, 120_000_000, Some(77.113));
        assert!(!is_video_preview_keyframe_drift_safe(&t_bigger, ep, &m_ok, ep, &base_sim));

        // 3. Different filename stem or date-only identical stem -> false
        let t_diff = dummy_video_summary("t3", "V20220101_073039000_UUID.mp4", 1920, 1080, 50_000_000, Some(77.113));
        assert!(!is_video_preview_keyframe_drift_safe(&t_diff, ep, &m_ok, ep, &base_sim));
        let t_date = dummy_video_summary("t3d", "20240601.MOV", 1920, 1080, 50_000_000, Some(77.113));
        let m_date = dummy_video_summary("m3d", "20240601.MOV", 1920, 1080, 100_000_000, Some(77.113));
        assert!(!is_video_preview_keyframe_drift_safe(&t_date, ep, &m_date, ep, &base_sim));

        // 4. Capture time delta > 1s or missing epoch -> false
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, Some(1_700_000_002), &base_sim));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, None, &m_ok, ep, &base_sim));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, None, &base_sim));

        // 5. Duration diff > 0.15s or non-finite -> false
        let t_dur = dummy_video_summary("t5", "IMG_5913.MOV", 1920, 1080, 59_000_000, Some(77.25));
        assert!(!is_video_preview_keyframe_drift_safe(&t_dur, ep, &m_ok, ep, &base_sim));
        let mut t_nan_dur = t_ok.clone();
        t_nan_dur.duration_secs = Some(f64::NAN);
        assert!(!is_video_preview_keyframe_drift_safe(&t_nan_dur, ep, &m_ok, ep, &base_sim));

        // 6. Visual threshold / aspect-ratio / low-variance failures -> false
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { aspect_ratio_diff: 0.2, ..base_sim }));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { dhash_distance: 7, ..base_sim }));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { rgb_correlation: 0.94, ..base_sim }));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { chroma_mae: 0.04, ..base_sim }));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { color_mae: 0.09, ..base_sim }));
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_ok, ep, &VisualSimilarity { low_variance_warning: true, ..base_sim }));

        // 7. Missing or zero file size / missing duration on either side -> false
        let mut t_no_sz = t_ok.clone();
        t_no_sz.file_size = None;
        assert!(!is_video_preview_keyframe_drift_safe(&t_no_sz, ep, &m_ok, ep, &base_sim));
        let mut m_no_sz = m_ok.clone();
        m_no_sz.file_size = None;
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_no_sz, ep, &base_sim));
        let mut t_zero_sz = t_ok.clone();
        t_zero_sz.file_size = Some(0);
        assert!(!is_video_preview_keyframe_drift_safe(&t_zero_sz, ep, &m_ok, ep, &base_sim));
        let mut t_no_dur = t_ok.clone();
        t_no_dur.duration_secs = None;
        assert!(!is_video_preview_keyframe_drift_safe(&t_no_dur, ep, &m_ok, ep, &base_sim));
        let mut m_no_dur = m_ok.clone();
        m_no_dur.duration_secs = None;
        assert!(!is_video_preview_keyframe_drift_safe(&t_ok, ep, &m_no_dur, ep, &base_sim));
    }
}
