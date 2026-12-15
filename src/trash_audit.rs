use crate::config::AppConfig;
use crate::limiter::RateLimiter;
use crate::state::{AppState, JobState, LogLevel};
use crate::targets::immich::{
    asset_capture_epoch_secs, asset_capture_iso, asset_exif_capture_iso, format_quality_tier,
    has_camera_exif, normalize_filename_stem, normalized_asset_media_kind,
    ImmichDuplicateAssetDto, ImmichTarget, SmartSearchOutcome,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use futures::stream::{self, StreamExt};
use image::imageops::FilterType;
use image::GenericImageView;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

const SEARCH_PAGE_SIZE: u32 = 500;
const SMART_SEARCH_TOP_K: u32 = 5;
const MAX_CANDIDATES_PER_TRASHED: usize = 5;
const VERIFY_CHUNK_SIZE: usize = 16;
const VERIFY_CONCURRENCY: usize = 4;
const DELETE_CHUNK_SIZE: usize = 100;

const SAFE_MAX_DHASH_DISTANCE: u32 = 3;
const DHASH_MIN_ACTIVE_BITS: u32 = 8;
const SAFE_MIN_RGB_CORRELATION: f32 = 0.985;
const SAFE_MAX_CHROMA_MAE: f32 = 0.08;
const SAFE_MAX_PATCH_CHROMA_MAE: f32 = 0.14;
const SAFE_MAX_ASPECT_RATIO_DIFF: f64 = 0.05;
const SAFE_MAX_PATCH_MAE: f32 = 0.035;
const SAFE_MAX_P98_LUMA_DIFF: f32 = 0.09;

// Ultra-strict high-res preview thresholds required to override a burst metadata warning
// (e.g. re-saved messenger copies with sequential/timestamped filenames or EXIF time drift).
// Fail-closed: only applies when 2nd-pass high-res `size=preview` verification actually succeeds.
const BURST_OVERRIDE_MAX_DHASH_DISTANCE: u32 = 1;
const BURST_OVERRIDE_MIN_RGB_CORRELATION: f32 = 0.996;
const BURST_OVERRIDE_MAX_COLOR_MAE: f32 = 0.035;
const BURST_OVERRIDE_MAX_CHROMA_MAE: f32 = 0.02;
const BURST_OVERRIDE_MAX_PATCH_CHROMA_MAE: f32 = 0.05;
const BURST_OVERRIDE_MAX_ASPECT_RATIO_DIFF: f64 = 0.01;
// Intentionally matches SAFE_MAX_PATCH_MAE (3.5%) so sharp-edge JPEG recompression ringing passes
// while still providing defense-in-depth for standalone callers.
const BURST_OVERRIDE_MAX_PATCH_MAE: f32 = 0.035;
const BURST_OVERRIDE_MAX_P98_LUMA_DIFF: f32 = 0.04;
const REVIEW_MAX_DHASH_DISTANCE: u32 = 14;
const REVIEW_MIN_RGB_CORRELATION: f32 = 0.85;
const RESOLUTION_DOWNGRADE_RATIO: f64 = 1.15;
const MIN_RGB_STD_DEV: f64 = 0.015;

pub const TRASH_AUDIT_POLICY_VERSION: u32 = 2;

const BURST_MIN_CAPTURE_DIFF_MS: i64 = 2_000;
const BURST_MAX_CAPTURE_DIFF_MS: i64 = 600_000;
const BURST_MAX_FILENAME_SEQ_DELTA: u64 = 20;
const BURST_MIN_MS_TIMESTAMP_DIFF: i64 = 100;
const BURST_MIN_SAME_PREFIX_SEC_DIFF_MS: i64 = 1_000;
const BURST_MAX_MS_TIMESTAMP_DIFF: i64 = 600_000;
const PLAUSIBLE_MIN_EPOCH_MS: i64 = 315_532_800_000; // 1980-01-01T00:00:00Z

const BURST_STACK_MAX_CAPTURE_DIFF_MS: i64 = 15_000;
const BURST_STACK_MIN_EXIF_DIFF_MS: i64 = 100;
const BURST_STACK_MAX_ASPECT_RATIO_DIFF: f64 = 0.03;
const BURST_STACK_MIN_RGB_CORRELATION: f32 = 0.78;
const BURST_STACK_MAX_DHASH_DISTANCE: u32 = 18;
const BURST_STACK_MAX_CHROMA_MAE: f32 = 0.12;
const BURST_STACK_MAX_COLOR_MAE: f32 = 0.15;

const VIDEO_SAFE_MAX_DHASH_DISTANCE: u32 = 10;
const VIDEO_SAFE_MIN_RGB_CORRELATION: f32 = 0.90;
const VIDEO_SAFE_MAX_CHROMA_MAE: f32 = 0.10;
const VIDEO_MAX_DURATION_ABS_DIFF_SECS: f64 = 2.0;
const VIDEO_MAX_DURATION_REL_DIFF: f64 = 0.05;

const PATCH_LUMA_SIZE: usize = 128;
const PATCH_BLOCK_SIZE: usize = 8; // 128x128 (16x16), 64x256 (8x32), 256x64 (32x8); 2x on high-res preview
const TALL_ASPECT_THRESHOLD: f64 = 0.65;
const WIDE_ASPECT_THRESHOLD: f64 = 1.54;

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

#[derive(Debug, Clone)]
pub struct ImageSignature {
    pub dhash: u64,
    pub dhash_edge_mask: u64,
    pub rgb_norm: Vec<f32>,
    pub rgb_valid: bool,
    pub rgb_raw: Vec<f32>,
    pub luma_128: Vec<u8>,
    pub patch_w: usize,
    pub patch_h: usize,
    pub luma_128_mean: f32,
    pub aspect_ratio: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VisualSimilarity {
    pub dhash_distance: u32,
    pub rgb_correlation: f32,
    pub color_mae: f32,
    pub chroma_mae: f32,
    pub max_patch_chroma_mae: f32,
    pub max_patch_mae: f32,
    pub p98_luma_diff: f32,
    pub aspect_ratio_diff: f64,
    pub low_variance_warning: bool,
}

fn select_patch_dimensions(aspect_ratio: f64, high_res: bool) -> (usize, usize) {
    let scale = if high_res { 2 } else { 1 };
    if aspect_ratio < TALL_ASPECT_THRESHOLD {
        // Tall portrait (e.g. 9:16 / 9:20 phone screenshots): 2x vertical text resolution
        (64 * scale, 256 * scale)
    } else if aspect_ratio > WIDE_ASPECT_THRESHOLD {
        // Wide landscape (e.g. 16:9 / 21:9): 2x horizontal resolution
        (256 * scale, 64 * scale)
    } else {
        (PATCH_LUMA_SIZE * scale, PATCH_LUMA_SIZE * scale)
    }
}

pub fn decode_image_signature(bytes: &[u8]) -> Option<ImageSignature> {
    decode_image_signature_scaled(bytes, false)
}

/// Decodes a 2x-resolution grayscale patch signature (`256x256` / `128x512` / `512x128`, ~64 KB)
/// intended for transient 2nd-pass verification against Immich `size=preview` images.
pub fn decode_high_res_image_signature(bytes: &[u8]) -> Option<ImageSignature> {
    decode_image_signature_scaled(bytes, true)
}

fn decode_image_signature_scaled(bytes: &[u8], high_res: bool) -> Option<ImageSignature> {
    let img = image::load_from_memory(bytes).ok()?;
    let (w, h) = img.dimensions();
    if w == 0 || h == 0 {
        return None;
    }
    let aspect_ratio = (w as f64) / (h as f64);

    // 1. 64-bit dHash from 9x8 grayscale thumbnail + edge mask (ignores <= 2-luma flat-region JPEG noise)
    let gray = img.resize_exact(9, 8, FilterType::Triangle).to_luma8();
    let mut dhash: u64 = 0;
    let mut dhash_edge_mask: u64 = 0;
    for y in 0..8u32 {
        for x in 0..8u32 {
            let bit = 1u64 << (y * 8 + x);
            let left = gray.get_pixel(x, y)[0];
            let right = gray.get_pixel(x + 1, y)[0];
            if left < right {
                dhash |= bit;
            }
            if left.abs_diff(right) > 2 {
                dhash_edge_mask |= bit;
            }
        }
    }

    // 2. 16x16x3 = 768-dim RGB vector (raw + zero-mean unit-norm)
    let rgb = img.resize_exact(16, 16, FilterType::Triangle).to_rgb8();
    let mut rgb_raw = Vec::with_capacity(16 * 16 * 3);
    let mut sum = 0.0f64;
    for px in rgb.pixels() {
        let r = (px[0] as f32) / 255.0;
        let g = (px[1] as f32) / 255.0;
        let b = (px[2] as f32) / 255.0;
        rgb_raw.push(r);
        rgb_raw.push(g);
        rgb_raw.push(b);
        sum += (r as f64) + (g as f64) + (b as f64);
    }

    let mean = (sum / (rgb_raw.len() as f64)) as f32;
    let mut centered = Vec::with_capacity(rgb_raw.len());
    let mut sq_sum = 0.0f64;
    for &v in &rgb_raw {
        let c = v - mean;
        centered.push(c);
        sq_sum += (c as f64) * (c as f64);
    }

    let norm = sq_sum.sqrt();
    let std_dev = (sq_sum / (rgb_raw.len().max(1) as f64)).sqrt();
    let (rgb_valid, rgb_norm) =
        if norm < 1e-6 || !norm.is_finite() || !std_dev.is_finite() || std_dev < MIN_RGB_STD_DEV {
            (false, vec![0.0f32; rgb_raw.len()])
        } else {
            let inv = (1.0 / norm) as f32;
            (true, centered.into_iter().map(|c| c * inv).collect())
        };

    // 3. Aspect-adaptive grayscale buffer (16 KB standard, 64 KB high-res preview) for 8x8 patch & p98 diffing
    let (patch_w, patch_h) = select_patch_dimensions(aspect_ratio, high_res);
    let luma_img = img
        .resize_exact(patch_w as u32, patch_h as u32, FilterType::Triangle)
        .to_luma8();
    let luma_128 = luma_img.into_raw();
    let luma_sum: u64 = luma_128.iter().map(|&v| v as u64).sum();
    let luma_128_mean = (luma_sum as f64 / (luma_128.len().max(1) as f64 * 255.0)) as f32;

    Some(ImageSignature {
        dhash,
        dhash_edge_mask,
        rgb_norm,
        rgb_valid,
        rgb_raw,
        luma_128,
        patch_w,
        patch_h,
        luma_128_mean,
        aspect_ratio,
    })
}

/// Evaluates strict 0-shift `8x8` block max MAE and 98th-percentile per-pixel luma difference.
/// Zero shift tolerance is intentionally enforced so slight landscape pans and subtle burst pose
/// changes are caught rather than absorbed.
fn eval_luma_patch_metrics(
    a: &[u8],
    b: &[u8],
    w: usize,
    h: usize,
    delta_mean: f32,
) -> (f32, f32) {
    let grid_x = w / PATCH_BLOCK_SIZE;
    let grid_y = h / PATCH_BLOCK_SIZE;
    let mut max_mae = 0.0f32;
    let mut hist = [0u32; 256];
    let mut total_px = 0usize;

    for by in 0..grid_y {
        for bx in 0..grid_x {
            let mut sum_abs = 0.0f32;
            let mut count = 0u32;
            for py in 0..PATCH_BLOCK_SIZE {
                let row = (by * PATCH_BLOCK_SIZE + py) * w;
                let col_base = bx * PATCH_BLOCK_SIZE;
                for px in 0..PATCH_BLOCK_SIZE {
                    let idx = row + col_base + px;
                    let va = a[idx] as f32;
                    let vb = b[idx] as f32;
                    let diff = ((va - vb) - delta_mean).abs();
                    sum_abs += diff;
                    count += 1;
                    let bin = (diff.round() as i32).clamp(0, 255) as usize;
                    hist[bin] += 1;
                    total_px += 1;
                }
            }
            if count > 0 {
                let mae = (sum_abs / (count as f32 * 255.0)).clamp(0.0, 1.0);
                if mae > max_mae {
                    max_mae = mae;
                }
            }
        }
    }

    let p98_luma_diff = if total_px == 0 {
        0.0
    } else {
        let target = total_px.saturating_mul(98).div_ceil(100);
        let mut acc = 0usize;
        let mut p98_bin = 0usize;
        for (bin, &cnt) in hist.iter().enumerate() {
            acc += cnt as usize;
            if acc >= target {
                p98_bin = bin;
                break;
            }
        }
        (p98_bin as f32 / 255.0).clamp(0.0, 1.0)
    };

    (max_mae, p98_luma_diff)
}

fn box_downsample_luma(src: &[u8], src_w: usize, src_h: usize, dst_w: usize, dst_h: usize) -> Vec<u8> {
    if src_w == dst_w && src_h == dst_h {
        return src.to_vec();
    }
    let mut out = vec![0u8; dst_w * dst_h];
    for y in 0..dst_h {
        let y0 = (y * src_h) / dst_h;
        let y1 = (((y + 1) * src_h) / dst_h).max(y0 + 1).min(src_h);
        for x in 0..dst_w {
            let x0 = (x * src_w) / dst_w;
            let x1 = (((x + 1) * src_w) / dst_w).max(x0 + 1).min(src_w);
            let mut sum = 0u32;
            let mut count = 0u32;
            for sy in y0..y1 {
                let row = sy * src_w;
                for sx in x0..x1 {
                    sum += src[row + sx] as u32;
                    count += 1;
                }
            }
            out[y * dst_w + x] = ((sum + count / 2) / count.max(1)).min(255) as u8;
        }
    }
    out
}

fn compute_patch_metrics(a: &ImageSignature, b: &ImageSignature) -> (f32, f32) {
    let len_a = a.patch_w.saturating_mul(a.patch_h);
    let len_b = b.patch_w.saturating_mul(b.patch_h);
    if len_a == 0
        || len_b == 0
        || a.luma_128.len() != len_a
        || b.luma_128.len() != len_b
        || a.patch_w < PATCH_BLOCK_SIZE
        || a.patch_h < PATCH_BLOCK_SIZE
        || b.patch_w < PATCH_BLOCK_SIZE
        || b.patch_h < PATCH_BLOCK_SIZE
    {
        return (0.0, 0.0);
    }

    let delta_mean = (a.luma_128_mean - b.luma_128_mean) * 255.0;

    if a.patch_w == b.patch_w && a.patch_h == b.patch_h {
        return eval_luma_patch_metrics(
            &a.luma_128,
            &b.luma_128,
            a.patch_w,
            a.patch_h,
            delta_mean,
        );
    }

    // Symmetric box-averaged fallback onto the shared (min_w, min_h) grid (e.g. 64x128 at 0.65 boundary)
    // so compare_signatures(a, b) == compare_signatures(b, a).
    let common_w = a.patch_w.min(b.patch_w);
    let common_h = a.patch_h.min(b.patch_h);
    let down_a = box_downsample_luma(&a.luma_128, a.patch_w, a.patch_h, common_w, common_h);
    let down_b = box_downsample_luma(&b.luma_128, b.patch_w, b.patch_h, common_w, common_h);
    eval_luma_patch_metrics(&down_a, &down_b, common_w, common_h, delta_mean)
}

pub fn compare_signatures(a: &ImageSignature, b: &ImageSignature) -> VisualSimilarity {
    let active_dhash_mask = a.dhash_edge_mask | b.dhash_edge_mask;
    let dhash_distance = if active_dhash_mask.count_ones() >= DHASH_MIN_ACTIVE_BITS {
        ((a.dhash ^ b.dhash) & active_dhash_mask).count_ones()
    } else {
        (a.dhash ^ b.dhash).count_ones()
    };
    let low_variance_warning = !a.rgb_valid || !b.rgb_valid;

    let rgb_correlation = if a.rgb_valid && b.rgb_valid && a.rgb_norm.len() == b.rgb_norm.len() {
        let dot: f64 = a
            .rgb_norm
            .iter()
            .zip(b.rgb_norm.iter())
            .map(|(&x, &y)| (x as f64) * (y as f64))
            .sum();
        if dot.is_finite() {
            (dot as f32).clamp(-1.0, 1.0)
        } else {
            0.0
        }
    } else {
        0.0
    };

    let mut color_abs_sum = 0.0f64;
    let mut chroma_abs_sum = 0.0f64;
    let pixel_count = (a.rgb_raw.len().min(b.rgb_raw.len())) / 3;
    for i in 0..pixel_count {
        let base = i * 3;
        let (ra, ga, ba) = (a.rgb_raw[base], a.rgb_raw[base + 1], a.rgb_raw[base + 2]);
        let (rb, gb, bb) = (b.rgb_raw[base], b.rgb_raw[base + 1], b.rgb_raw[base + 2]);
        color_abs_sum += ((ra - rb).abs() + (ga - gb).abs() + (ba - bb).abs()) as f64;

        let rg_diff = ((ra - ga) - (rb - gb)).abs();
        let gb_diff = ((ga - ba) - (gb - bb)).abs();
        let br_diff = ((ba - ra) - (bb - rb)).abs();
        chroma_abs_sum += (rg_diff + gb_diff + br_diff) as f64;
    }

    let denom = (pixel_count * 3).max(1) as f64;
    let color_mae = ((color_abs_sum / denom) as f32).clamp(0.0, 1.0);
    let chroma_mae = ((chroma_abs_sum / denom) as f32).clamp(0.0, 1.0);

    // Localized 4x4 chroma patch diff on existing 16x16 RGB (detects localized highlighter/badge color edits)
    let mut max_patch_chroma_mae = 0.0f32;
    if pixel_count == 16 * 16 {
        let block_denom = (4 * 4 * 3) as f64;
        for by in 0..4usize {
            for bx in 0..4usize {
                let mut block_sum = 0.0f64;
                for dy in 0..4usize {
                    for dx in 0..4usize {
                        let idx = ((by * 4 + dy) * 16 + (bx * 4 + dx)) * 3;
                        let (ra, ga, ba) = (a.rgb_raw[idx], a.rgb_raw[idx + 1], a.rgb_raw[idx + 2]);
                        let (rb, gb, bb) = (b.rgb_raw[idx], b.rgb_raw[idx + 1], b.rgb_raw[idx + 2]);
                        let rg_diff = ((ra - ga) - (rb - gb)).abs();
                        let gb_diff = ((ga - ba) - (gb - bb)).abs();
                        let br_diff = ((ba - ra) - (bb - rb)).abs();
                        block_sum += (rg_diff + gb_diff + br_diff) as f64;
                    }
                }
                let patch_mae = ((block_sum / block_denom) as f32).clamp(0.0, 1.0);
                if patch_mae > max_patch_chroma_mae {
                    max_patch_chroma_mae = patch_mae;
                }
            }
        }
    }

    let (max_patch_mae, p98_luma_diff) = compute_patch_metrics(a, b);

    let max_ar = a.aspect_ratio.max(b.aspect_ratio).max(1e-9);
    let aspect_ratio_diff = ((a.aspect_ratio - b.aspect_ratio).abs() / max_ar).clamp(0.0, 1.0);

    VisualSimilarity {
        dhash_distance,
        rgb_correlation,
        color_mae,
        chroma_mae,
        max_patch_chroma_mae,
        max_patch_mae,
        p98_luma_diff,
        aspect_ratio_diff,
        low_variance_warning,
    }
}

fn parse_capture_iso_epoch_ms(iso: &str) -> Option<i64> {
    let trimmed = iso.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        let ms = dt.timestamp_millis();
        return (ms >= PLAUSIBLE_MIN_EPOCH_MS).then_some(ms);
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, fmt) {
            let ms = naive.and_utc().timestamp_millis();
            return (ms >= PLAUSIBLE_MIN_EPOCH_MS).then_some(ms);
        }
    }
    None
}

/// Extracts `(prefix, epoch_ms, has_millis)` from camera/export timestamped filenames such as:
///
/// - MYBOX/iOS: `p20231007_130344367_2d413a51-...`
/// - Pixel/Android: `pxl_20231007_130343123`, `img_20231007_130343123`, `img_20180531_200017_442`
/// - Samsung: `20231007_130359`, `img_20231007_130359`
///
/// Uses `chrono::NaiveDate` validation so midnight and minute rollovers are handled accurately.
fn parse_filename_capture_timestamp_ms(stem: &str) -> Option<(&str, i64, bool)> {
    let bytes = stem.as_bytes();
    if bytes.len() < 15 {
        return None;
    }
    for start in 0..=bytes.len().saturating_sub(15) {
        // Require a clean token boundary before YYYYMMDD: start of stem, `_`/`-`, or MYBOX leading `p`
        let valid_boundary = start == 0
            || bytes[start - 1] == b'_'
            || bytes[start - 1] == b'-'
            || (start == 1 && bytes[0] == b'p');
        if !valid_boundary {
            continue;
        }
        if !bytes[start..start + 8].iter().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if bytes.get(start + 8) != Some(&b'_') {
            continue;
        }
        let time_start = start + 9;
        let mut time_end = time_start;
        while time_end < bytes.len() && bytes[time_end].is_ascii_digit() {
            time_end += 1;
        }
        let time_len = time_end - time_start;
        if time_len != 6 && time_len != 9 {
            continue;
        }
        if let Some(&next_b) = bytes.get(time_end) {
            if next_b != b'_' && next_b != b'-' {
                continue;
            }
        }
        let date = chrono::NaiveDate::parse_from_str(&stem[start..start + 8], "%Y%m%d").ok()?;
        let hh: u32 = stem[time_start..time_start + 2].parse().ok()?;
        let mm: u32 = stem[time_start + 2..time_start + 4].parse().ok()?;
        let ss: u32 = stem[time_start + 4..time_start + 6].parse().ok()?;
        let (ms, has_ms) = if time_len == 9 {
            (stem[time_start + 6..time_start + 9].parse::<u32>().ok()?, true)
        } else {
            (0u32, false)
        };
        let dt = date.and_hms_milli_opt(hh, mm, ss, ms)?;
        let epoch_ms = dt.and_utc().timestamp_millis();
        if epoch_ms < PLAUSIBLE_MIN_EPOCH_MS {
            continue;
        }
        return Some((&stem[..start], epoch_ms, has_ms));
    }
    None
}

fn split_trailing_counter(stem: &str) -> Option<(&str, u64, usize)> {
    let bytes = stem.as_bytes();
    let mut i = bytes.len();
    while i > 0 && bytes[i - 1].is_ascii_digit() {
        i -= 1;
    }
    let digit_len = bytes.len() - i;
    let valid_prefix = i >= 2 || (i == 1 && bytes[0].is_ascii_alphabetic() && digit_len >= 4);
    if !valid_prefix || !(2..=12).contains(&digit_len) {
        return None;
    }
    let num: u64 = stem[i..].parse().ok()?;
    Some((&stem[..i], num, digit_len))
}

fn is_known_camera_counter_prefix(prefix: &str) -> bool {
    matches!(
        prefix,
        "img"
            | "img_"
            | "img-"
            | "dsc"
            | "dsc_"
            | "dsc-"
            | "dscf"
            | "dscn"
            | "dscp"
            | "cimg"
            | "sam_"
            | "mvi_"
            | "p"
            | "p_"
            | "dji_"
            | "gopr"
            | "gp"
            | "mvimg_"
            | "pxl_"
            | "dcim_"
    )
}

/// Returns `true` when a normalized filename stem carries genuine per-capture identity
/// (date+time timestamp, >=12 total digits / >=10-digit epoch, camera counter >=4 digits
/// excluding year-only / date-only / resolution stems, or UUID-like hex) so two distinct
/// consecutive shots would not share the exact same stem.
/// Generic, year-named, and date-only stems (`media_0`, `jeju 2024`, `2024-05-01`, `20240501`)
/// return `false` so EXIF capture-time delta protection stays active on bulk-renamed series.
fn is_unique_asset_stem(stem: &str) -> bool {
    if stem.is_empty() {
        return false;
    }
    if parse_filename_capture_timestamp_ms(stem).is_some() {
        return true;
    }

    let mut max_digit_run = 0usize;
    let mut cur_digit_run = 0usize;
    let mut total_digits = 0usize;
    let mut hex_chars = 0usize;
    let mut all_hex_or_sep = true;

    for b in stem.bytes() {
        if b.is_ascii_digit() {
            total_digits += 1;
            cur_digit_run += 1;
            if cur_digit_run > max_digit_run {
                max_digit_run = cur_digit_run;
            }
            hex_chars += 1;
        } else {
            cur_digit_run = 0;
            if b.is_ascii_hexdigit() {
                hex_chars += 1;
            } else if b != b'-' && b != b'_' {
                all_hex_or_sep = false;
            }
        }
    }

    if total_digits >= 12 || max_digit_run >= 10 {
        return true;
    }

    if all_hex_or_sep && stem.len() >= 32 && hex_chars >= 16 {
        return true;
    }

    if !stem.bytes().any(|b| b.is_ascii_whitespace()) {
        if let Some((prefix, num, digit_len)) = split_trailing_counter(stem) {
            if digit_len >= 4 {
                let is_resolution_suffix = prefix.ends_with('x')
                    && prefix
                        .as_bytes()
                        .get(prefix.len().saturating_sub(2))
                        .is_some_and(u8::is_ascii_digit);
                let is_year_only = digit_len == 4
                    && (1900..=2099).contains(&num)
                    && !is_known_camera_counter_prefix(prefix);
                let is_date_only = digit_len == 8
                    && chrono::NaiveDate::parse_from_str(
                        &stem[stem.len() - 8..],
                        "%Y%m%d",
                    )
                    .is_ok();
                if !is_resolution_suffix && !is_year_only && !is_date_only {
                    return true;
                }
            }
        }
    }

    false
}

/// Backward-compatible wrapper around `detect_burst_metadata_mismatch_with_exif` assuming both
/// assets carry comparable camera EXIF metadata.
pub fn detect_burst_metadata_mismatch(
    name_a: &str,
    capture_iso_a: Option<&str>,
    name_b: &str,
    capture_iso_b: Option<&str>,
) -> Option<String> {
    detect_burst_metadata_mismatch_with_exif(name_a, capture_iso_a, true, name_b, capture_iso_b, true)
}

/// Detects burst/continuous-shot or retake metadata signals between two photos:
///
/// - Fine EXIF capture-time delta (`2.0s..=600.0s`): skipped when both assets share the exact
///   same unique camera/timestamped stem (e.g. `20190131_122747.jpg` original vs recompressed copy
///   whose upload/filename timestamp differs by a few seconds, or `Notes_..._1.jpg` vs `...(1).jpg`),
///   or when camera EXIF (`Make`/`Model`/`LensModel`) is asymmetric (one copy had EXIF stripped and
///   Immich synthesized `dateTimeOriginal` from upload/save time).
/// - Embedded filename timestamps (`PYYYYMMDD_HHMMSSmmm_...`, `PXL_YYYYMMDD_HHMMSSmmm`,
///   `YYYYMMDD_HHMMSS`) across midnight/minute rollovers, or sequential camera filenames with the
///   same prefix and different trailing sequence number (`1..=20`, e.g. `IMG_6369.HEIC` vs
///   `IMG_6370.HEIC`, `P1010001.JPG` vs `P1010002.JPG`).
pub fn detect_burst_metadata_mismatch_with_exif(
    name_a: &str,
    exif_capture_iso_a: Option<&str>,
    has_camera_exif_a: bool,
    name_b: &str,
    exif_capture_iso_b: Option<&str>,
    has_camera_exif_b: bool,
) -> Option<String> {
    let mut signals: Vec<String> = Vec::new();

    let stem_a = normalize_filename_stem(name_a);
    let stem_b = normalize_filename_stem(name_b);
    let same_unique_stem = !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a);
    let comparable_camera_exif = has_camera_exif_a == has_camera_exif_b;

    if !same_unique_stem && comparable_camera_exif {
        if let (Some(iso_a), Some(iso_b)) = (exif_capture_iso_a, exif_capture_iso_b) {
            if let (Some(ms_a), Some(ms_b)) = (
                parse_capture_iso_epoch_ms(iso_a),
                parse_capture_iso_epoch_ms(iso_b),
            ) {
                let diff_ms = (ms_a - ms_b).abs();
                if (BURST_MIN_CAPTURE_DIFF_MS..=BURST_MAX_CAPTURE_DIFF_MS).contains(&diff_ms) {
                    signals.push(format!("촬영시각 {}초 차이", diff_ms / 1000));
                }
            }
        }
    }

    if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        if let (Some((pref_a, ms_a, has_ms_a)), Some((pref_b, ms_b, has_ms_b))) = (
            parse_filename_capture_timestamp_ms(&stem_a),
            parse_filename_capture_timestamp_ms(&stem_b),
        ) {
            let diff_ms = (ms_a - ms_b).abs();
            let min_diff_ms = if has_ms_a && has_ms_b {
                BURST_MIN_MS_TIMESTAMP_DIFF
            } else if pref_a == pref_b {
                BURST_MIN_SAME_PREFIX_SEC_DIFF_MS
            } else {
                BURST_MIN_CAPTURE_DIFF_MS
            };
            if (min_diff_ms..=BURST_MAX_MS_TIMESTAMP_DIFF).contains(&diff_ms) {
                signals.push(format!(
                    "파일명 촬영시각 {:.2}초 차이 ({} ↔ {})",
                    diff_ms as f64 / 1000.0,
                    name_a.trim(),
                    name_b.trim()
                ));
            }
        } else if let (Some((pref_a, num_a, _)), Some((pref_b, num_b, _))) = (
            split_trailing_counter(&stem_a),
            split_trailing_counter(&stem_b),
        ) {
            if pref_a == pref_b {
                let delta = num_a.abs_diff(num_b);
                if (1..=BURST_MAX_FILENAME_SEQ_DELTA).contains(&delta) {
                    signals.push(format!(
                        "연번 파일명 ({} ↔ {})",
                        name_a.trim(),
                        name_b.trim()
                    ));
                }
            }
        }
    }

    if signals.is_empty() {
        None
    } else {
        Some(format!("연속 촬영(연사) 의심 — {}", signals.join(", ")))
    }
}

/// Deterministic chronological sort key for burst frame sequencing and stack asset ordering.
/// Prefers EXIF capture timestamp, then embedded filename capture timestamp, then fallback capture time.
pub fn burst_frame_sort_key(
    file_name: &str,
    exif_capture_iso: Option<&str>,
    fallback_capture_iso: Option<&str>,
    asset_id: &str,
) -> (u8, i64, String, String) {
    let stem = normalize_filename_stem(file_name);
    let epoch_ms = exif_capture_iso
        .and_then(parse_capture_iso_epoch_ms)
        .or_else(|| parse_filename_capture_timestamp_ms(&stem).map(|(_, ms, _)| ms))
        .or_else(|| fallback_capture_iso.and_then(parse_capture_iso_epoch_ms));

    let name_lower = file_name.trim().to_ascii_lowercase();
    let id_trimmed = asset_id.trim().to_string();
    match epoch_ms {
        Some(ms) => (0, ms, name_lower, id_trimmed),
        None => (1, i64::MAX, name_lower, id_trimmed),
    }
}

/// Builds the ordered `assetIds` payload for `POST /api/stacks`.
/// Keeps `winner.id` at index `0` (Immich primary/cover asset) and orders remaining assets
/// chronologically by capture timestamp, then lowercase filename, then asset ID.
pub fn build_ordered_stack_asset_ids(
    winner: &ImmichDuplicateAssetDto,
    losers: &[ImmichDuplicateAssetDto],
) -> Vec<String> {
    let mut ordered_losers: Vec<&ImmichDuplicateAssetDto> = losers.iter().collect();
    ordered_losers.sort_by_key(|l| {
        burst_frame_sort_key(
            &l.original_file_name,
            asset_exif_capture_iso(l).as_deref(),
            asset_capture_iso(l).as_deref(),
            &l.id,
        )
    });

    let mut ids = Vec::with_capacity(1 + ordered_losers.len());
    ids.push(winner.id.trim().to_string());
    for loser in ordered_losers {
        let clean = loser.id.trim();
        if !clean.is_empty() && !ids.iter().any(|existing| existing == clean) {
            ids.push(clean.to_string());
        }
    }
    ids
}

/// Tighter metadata continuity check used specifically for classifying burst sequences.
/// Enforces a hard 15s upper bound on comparable EXIF capture deltas so shots taken minutes apart
/// are never auto-grouped into a burst stack even if filenames happen to be sequential.
fn detect_tight_burst_pair_metadata(
    name_a: &str,
    exif_capture_iso_a: Option<&str>,
    has_camera_exif_a: bool,
    name_b: &str,
    exif_capture_iso_b: Option<&str>,
    has_camera_exif_b: bool,
) -> Option<String> {
    let stem_a = normalize_filename_stem(name_a);
    let stem_b = normalize_filename_stem(name_b);
    let same_unique_stem = !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a);
    if same_unique_stem {
        return None;
    }

    let exif_diff_ms = if has_camera_exif_a == has_camera_exif_b {
        if let (Some(iso_a), Some(iso_b)) = (exif_capture_iso_a, exif_capture_iso_b) {
            if let (Some(ms_a), Some(ms_b)) = (
                parse_capture_iso_epoch_ms(iso_a),
                parse_capture_iso_epoch_ms(iso_b),
            ) {
                Some((ms_a - ms_b).abs())
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    if exif_diff_ms.is_some_and(|d| d > BURST_STACK_MAX_CAPTURE_DIFF_MS) {
        return None;
    }

    let mut signals: Vec<String> = Vec::new();
    if let Some(diff_ms) = exif_diff_ms {
        if (BURST_STACK_MIN_EXIF_DIFF_MS..=BURST_STACK_MAX_CAPTURE_DIFF_MS).contains(&diff_ms) {
            signals.push(format!("촬영시각 {:.1}초 간격", diff_ms as f64 / 1000.0));
        }
    }

    if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        let mut pushed_filename_ts = false;
        if let (Some((pref_a, ms_a, has_ms_a)), Some((pref_b, ms_b, has_ms_b))) = (
            parse_filename_capture_timestamp_ms(&stem_a),
            parse_filename_capture_timestamp_ms(&stem_b),
        ) {
            let diff_ms = (ms_a - ms_b).abs();
            // Hard upper bound on filename capture timestamps as well so BURST tokens cannot
            // bypass the 15s limit when EXIF is absent or asymmetric.
            if diff_ms > BURST_STACK_MAX_CAPTURE_DIFF_MS {
                return None;
            }
            let min_diff_ms = if has_ms_a && has_ms_b {
                BURST_MIN_MS_TIMESTAMP_DIFF
            } else if pref_a == pref_b {
                BURST_MIN_SAME_PREFIX_SEC_DIFF_MS
            } else {
                BURST_STACK_MIN_EXIF_DIFF_MS
            };
            if (min_diff_ms..=BURST_STACK_MAX_CAPTURE_DIFF_MS).contains(&diff_ms) {
                signals.push(format!(
                    "파일명 촬영시각 {:.2}초 간격 ({} ↔ {})",
                    diff_ms as f64 / 1000.0,
                    name_a.trim(),
                    name_b.trim()
                ));
                pushed_filename_ts = true;
            }
        }

        if !pushed_filename_ts {
            if let (Some((pref_a, num_a, _)), Some((pref_b, num_b, _))) = (
                split_trailing_counter(&stem_a),
                split_trailing_counter(&stem_b),
            ) {
                if pref_a == pref_b {
                    let delta = num_a.abs_diff(num_b);
                    if (1..=BURST_MAX_FILENAME_SEQ_DELTA).contains(&delta) {
                        signals.push(format!(
                            "연번 파일명 ({} ↔ {})",
                            name_a.trim(),
                            name_b.trim()
                        ));
                    }
                }
            }
        }

        if name_a.to_ascii_lowercase().contains("burst")
            && name_b.to_ascii_lowercase().contains("burst")
        {
            signals.push("BURST 연사 파일명".to_string());
        }
    }

    if signals.is_empty() {
        None
    } else {
        Some(signals.join(", "))
    }
}

pub struct BurstFrameInput<'a> {
    pub asset_id: &'a str,
    pub file_name: &'a str,
    pub exif_capture_iso: Option<&'a str>,
    pub fallback_capture_iso: Option<&'a str>,
    pub has_camera_exif: bool,
    pub sig: &'a ImageSignature,
}

/// Evaluates a chronologically ordered sequence of candidate images to determine whether they form
/// a genuine continuous-shooting (burst) sequence rather than identical copies, cropped/filtered
/// edits, or unrelated scenes.
///
/// Requires ALL adjacent frame pairs `(F[i], F[i+1])` to satisfy:
/// 1. Tight burst metadata continuity (`<= 15s`, distinct non-copy stems)
/// 2. Visual non-identity (fails `verify_ultra_strict_burst_override`)
/// 3. Adjacent-frame scene continuity (`aspect_ratio`, `rgb_correlation`, `dHash`, `chroma_mae`, `color_mae`)
pub fn evaluate_burst_sequence_candidate(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
) -> Option<String> {
    if frames.len() < 2 {
        return None;
    }

    let mut ordered_indices: Vec<usize> = (0..frames.len()).collect();
    ordered_indices.sort_by_key(|&idx| {
        let f = &frames[idx];
        burst_frame_sort_key(
            f.file_name,
            f.exif_capture_iso,
            f.fallback_capture_iso,
            f.asset_id,
        )
    });

    let mut first_meta_signal: Option<String> = None;
    let mut min_rgb_corr = f32::INFINITY;
    let mut max_dhash_dist = 0u32;
    let mut max_p98_diff = 0.0f32;
    let mut pair_count = 0usize;

    for pair in ordered_indices.windows(2) {
        let a = &frames[pair[0]];
        let b = &frames[pair[1]];

        let meta_signal = detect_tight_burst_pair_metadata(
            a.file_name,
            a.exif_capture_iso,
            a.has_camera_exif,
            b.file_name,
            b.exif_capture_iso,
            b.has_camera_exif,
        )?;

        // Use high-res preview similarity when available (winner<->loser pairs); non-winner
        // adjacent pairs in 3+ frame bursts evaluate against chunk signatures.
        let sim = precomputed_hires_sims
            .get(&(a.asset_id.to_string(), b.asset_id.to_string()))
            .or_else(|| precomputed_hires_sims.get(&(b.asset_id.to_string(), a.asset_id.to_string())))
            .cloned()
            .unwrap_or_else(|| compare_signatures(a.sig, b.sig));

        // Reject if adjacent frames are visually identical copies (should be merged, not stacked)
        if verify_ultra_strict_burst_override(&sim).is_ok() {
            return None;
        }

        // Adjacent-frame scene continuity gate
        if sim.low_variance_warning
            || sim.aspect_ratio_diff > BURST_STACK_MAX_ASPECT_RATIO_DIFF
            || sim.rgb_correlation < BURST_STACK_MIN_RGB_CORRELATION
            || sim.dhash_distance > BURST_STACK_MAX_DHASH_DISTANCE
            || sim.chroma_mae > BURST_STACK_MAX_CHROMA_MAE
            || sim.color_mae > BURST_STACK_MAX_COLOR_MAE
        {
            return None;
        }

        if first_meta_signal.is_none() {
            first_meta_signal = Some(meta_signal);
        }
        if sim.rgb_correlation < min_rgb_corr {
            min_rgb_corr = sim.rgb_correlation;
        }
        if sim.dhash_distance > max_dhash_dist {
            max_dhash_dist = sim.dhash_distance;
        }
        if sim.p98_luma_diff > max_p98_diff {
            max_p98_diff = sim.p98_luma_diff;
        }
        pair_count += 1;
    }

    let meta_summary = first_meta_signal?;
    Some(format!(
        "연속 촬영(연사) 판별 — {} · 인접 {}쌍 연속 유사(최소 유사도 {:.1}%, 최대 dHash {}/64, 최대 상위2%차 {:.1}%)",
        meta_summary,
        pair_count,
        min_rgb_corr.clamp(0.0, 1.0) * 100.0,
        max_dhash_dist,
        max_p98_diff * 100.0
    ))
}

/// Shared visual safety verifier used by both trash reverse-audit and duplicate smart-merge (#3).
/// Returns `Ok(sim)` only when two images pass every visual, aspect-ratio, chroma, 8x8 local-patch,
/// and p98 micro-change guard; returns `Err((sim, reason))` so callers can report metrics without
/// recomputing `compare_signatures`.
pub fn verify_visual_duplicate_pair(
    a: &ImageSignature,
    b: &ImageSignature,
) -> std::result::Result<VisualSimilarity, (VisualSimilarity, String)> {
    let sim = compare_signatures(a, b);
    if sim.low_variance_warning {
        return Err((
            sim,
            format!(
                "단색 또는 저대비 이미지 (dHash {}/64)",
                sim.dhash_distance
            ),
        ));
    }

    let mut reasons: Vec<String> = Vec::new();
    if sim.aspect_ratio_diff > SAFE_MAX_ASPECT_RATIO_DIFF {
        reasons.push(format!("종횡비 차이 {:.1}%", sim.aspect_ratio_diff * 100.0));
    }
    if sim.dhash_distance > SAFE_MAX_DHASH_DISTANCE {
        reasons.push(format!("dHash {}/64", sim.dhash_distance));
    }
    if sim.rgb_correlation < SAFE_MIN_RGB_CORRELATION {
        reasons.push(format!(
            "유사도 {:.1}%",
            sim.rgb_correlation.clamp(0.0, 1.0) * 100.0
        ));
    }
    if sim.chroma_mae > SAFE_MAX_CHROMA_MAE {
        reasons.push(format!("색상·채도 차이 {:.2}", sim.chroma_mae));
    }
    if sim.max_patch_chroma_mae > SAFE_MAX_PATCH_CHROMA_MAE {
        reasons.push(format!(
            "국소 색상·마킹 차이 {:.2}",
            sim.max_patch_chroma_mae
        ));
    }
    if sim.max_patch_mae > SAFE_MAX_PATCH_MAE {
        reasons.push(format!(
            "국소 세부·텍스트 차이 {:.1}%",
            sim.max_patch_mae * 100.0
        ));
    }
    if sim.p98_luma_diff > SAFE_MAX_P98_LUMA_DIFF {
        reasons.push(format!(
            "미세 변화(상위2%) {:.1}%",
            sim.p98_luma_diff * 100.0
        ));
    }

    if reasons.is_empty() {
        Ok(sim)
    } else {
        Err((sim, reasons.join(" · ")))
    }
}

/// Ultra-strict pixel-identity verifier used ONLY on 2nd-pass high-resolution (`size=preview`)
/// signatures to safely override a metadata-only burst warning (e.g. messenger re-saves with
/// sequential filenames, app re-exports minutes later, or camera EXIF timestamp drift on the
/// exact same photograph). Any subtle handheld shake, blink, or pose shift exceeds these limits.
pub fn verify_ultra_strict_burst_override(sim: &VisualSimilarity) -> std::result::Result<(), String> {
    if sim.low_variance_warning {
        return Err(format!(
            "단색 또는 저대비 이미지 (dHash {}/64)",
            sim.dhash_distance
        ));
    }

    let mut reasons: Vec<String> = Vec::new();
    if sim.aspect_ratio_diff > BURST_OVERRIDE_MAX_ASPECT_RATIO_DIFF {
        reasons.push(format!("종횡비 차이 {:.1}%", sim.aspect_ratio_diff * 100.0));
    }
    if sim.dhash_distance > BURST_OVERRIDE_MAX_DHASH_DISTANCE {
        reasons.push(format!("dHash {}/64", sim.dhash_distance));
    }
    if sim.rgb_correlation < BURST_OVERRIDE_MIN_RGB_CORRELATION {
        reasons.push(format!(
            "유사도 {:.2}%",
            sim.rgb_correlation.clamp(0.0, 1.0) * 100.0
        ));
    }
    if sim.color_mae > BURST_OVERRIDE_MAX_COLOR_MAE {
        reasons.push(format!("밝기·노출 차이 {:.3}", sim.color_mae));
    }
    if sim.chroma_mae > BURST_OVERRIDE_MAX_CHROMA_MAE {
        reasons.push(format!("색상차 {:.3}", sim.chroma_mae));
    }
    if sim.max_patch_chroma_mae > BURST_OVERRIDE_MAX_PATCH_CHROMA_MAE {
        reasons.push(format!("국소색상차 {:.3}", sim.max_patch_chroma_mae));
    }
    if sim.max_patch_mae > BURST_OVERRIDE_MAX_PATCH_MAE {
        reasons.push(format!("최대패치 {:.1}%", sim.max_patch_mae * 100.0));
    }
    if sim.p98_luma_diff > BURST_OVERRIDE_MAX_P98_LUMA_DIFF {
        reasons.push(format!("상위2% {:.1}%", sim.p98_luma_diff * 100.0));
    }

    if reasons.is_empty() {
        Ok(())
    } else {
        Err(reasons.join(" · "))
    }
}

#[derive(Debug, Clone)]
pub enum HighResPreviewOutcome {
    Passed(VisualSimilarity),
    Rejected(VisualSimilarity, String),
    PreviewUnavailable,
    TransientError(String),
}

/// Performs a transient 2nd-pass visual verification against Immich `size=preview` (~1440px)
/// using 2x high-resolution `8x8` patch & `p98` metrics.
///
/// Distinguishes genuine unavailability (`PreviewUnavailable` on HTTP 404/400/422) from transient
/// server/network/decode failures (`TransientError`) so callers can fail-closed on errors instead
/// of silently falling back to 250px thumbnails.
pub async fn verify_pair_high_res_preview(
    immich_target: &ImmichTarget,
    asset_a_id: &str,
    asset_b_id: &str,
) -> HighResPreviewOutcome {
    let (res_a, res_b) = tokio::join!(
        immich_target.fetch_preview_bytes(asset_a_id),
        immich_target.fetch_preview_bytes(asset_b_id)
    );
    let bytes_a = match res_a {
        Ok(Some((bytes, _))) => bytes,
        Ok(None) => return HighResPreviewOutcome::PreviewUnavailable,
        Err(err) => {
            return HighResPreviewOutcome::TransientError(format!(
                "고해상도 프리뷰 조회 오류(Fail-Closed): {}",
                err
            ))
        }
    };
    let bytes_b = match res_b {
        Ok(Some((bytes, _))) => bytes,
        Ok(None) => return HighResPreviewOutcome::PreviewUnavailable,
        Err(err) => {
            return HighResPreviewOutcome::TransientError(format!(
                "고해상도 프리뷰 조회 오류(Fail-Closed): {}",
                err
            ))
        }
    };

    let decoded = tokio::task::spawn_blocking(move || {
        (
            decode_high_res_image_signature(&bytes_a),
            decode_high_res_image_signature(&bytes_b),
        )
    })
    .await;

    let Ok((Some(hi_a), Some(hi_b))) = decoded else {
        return HighResPreviewOutcome::TransientError(
            "고해상도 프리뷰 이미지 디코딩 실패(Fail-Closed)".to_string(),
        );
    };

    match verify_visual_duplicate_pair(&hi_a, &hi_b) {
        Ok(sim) => HighResPreviewOutcome::Passed(sim),
        Err((sim, reason)) => HighResPreviewOutcome::Rejected(sim, reason),
    }
}

/// Fail-closed verifier for video duplicate pairs: requires valid thumbnails, known matching duration,
/// compatible aspect ratio, and visual similarity.
pub fn verify_visual_duplicate_video_pair(
    winner_sig: Option<&ImageSignature>,
    loser_sig: Option<&ImageSignature>,
    winner_duration_secs: Option<f64>,
    loser_duration_secs: Option<f64>,
) -> std::result::Result<VisualSimilarity, (Option<VisualSimilarity>, String)> {
    let (Some(w_sig), Some(l_sig)) = (winner_sig, loser_sig) else {
        return Err((
            None,
            "영상 썸네일 시각 검증 불가(Fail-Closed)로 자동 병합 보류".to_string(),
        ));
    };

    let sim = compare_signatures(w_sig, l_sig);
    let mut reasons: Vec<String> = Vec::new();

    match (winner_duration_secs, loser_duration_secs) {
        (Some(dw), Some(dl)) => {
            let abs_diff = (dw - dl).abs();
            let rel_diff = abs_diff / dw.max(dl).max(1e-6);
            if abs_diff > VIDEO_MAX_DURATION_ABS_DIFF_SECS
                && rel_diff > VIDEO_MAX_DURATION_REL_DIFF
            {
                reasons.push(format!("영상 재생시간 차이 ({:.1}초 ↔ {:.1}초)", dw, dl));
            }
        }
        _ => {
            reasons.push("영상 재생시간 정보 누락(Fail-Closed)으로 자동 병합 보류".to_string());
        }
    }

    if sim.low_variance_warning {
        reasons.push(format!(
            "단색 또는 저대비 영상 프레임 (dHash {}/64)",
            sim.dhash_distance
        ));
    }
    if sim.aspect_ratio_diff > SAFE_MAX_ASPECT_RATIO_DIFF {
        reasons.push(format!(
            "영상 종횡비 차이 {:.1}%",
            sim.aspect_ratio_diff * 100.0
        ));
    }
    if sim.dhash_distance > VIDEO_SAFE_MAX_DHASH_DISTANCE {
        reasons.push(format!("영상 dHash {}/64", sim.dhash_distance));
    }
    if !sim.low_variance_warning && sim.rgb_correlation < VIDEO_SAFE_MIN_RGB_CORRELATION {
        reasons.push(format!(
            "영상 프레임 유사도 {:.1}%",
            sim.rgb_correlation.clamp(0.0, 1.0) * 100.0
        ));
    }
    if sim.chroma_mae > VIDEO_SAFE_MAX_CHROMA_MAE {
        reasons.push(format!("영상 색상 차이 {:.2}", sim.chroma_mae));
    }

    if reasons.is_empty() {
        Ok(sim)
    } else {
        Err((Some(sim), reasons.join(" · ")))
    }
}

pub fn is_aspect_ratio_compatible(a: &ImageSignature, b: &ImageSignature) -> bool {
    let max_ar = a.aspect_ratio.max(b.aspect_ratio).max(1e-9);
    let diff = ((a.aspect_ratio - b.aspect_ratio).abs() / max_ar).clamp(0.0, 1.0);
    diff <= SAFE_MAX_ASPECT_RATIO_DIFF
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
    if sim.aspect_ratio_diff > SAFE_MAX_ASPECT_RATIO_DIFF {
        downgrade_reasons.push(format!(
            "종횡비 차이({:.1}%)로 크롭본 의심",
            sim.aspect_ratio_diff * 100.0
        ));
    }
    if sim.chroma_mae > SAFE_MAX_CHROMA_MAE {
        downgrade_reasons.push(format!(
            "색상·채도 차이({:.2})로 흑백 변환 또는 색보정본 의심",
            sim.chroma_mae
        ));
    }
    if sim.max_patch_chroma_mae > SAFE_MAX_PATCH_CHROMA_MAE {
        downgrade_reasons.push(format!(
            "국소 영역 색상·마킹 차이({:.2}) 감지",
            sim.max_patch_chroma_mae
        ));
    }
    if sim.max_patch_mae > SAFE_MAX_PATCH_MAE {
        downgrade_reasons.push(format!(
            "국소 영역 세부·텍스트 차이({:.1}%) 감지",
            sim.max_patch_mae * 100.0
        ));
    }
    if sim.p98_luma_diff > SAFE_MAX_P98_LUMA_DIFF {
        downgrade_reasons.push(format!(
            "미세 변화(상위2% {:.1}%) 감지",
            sim.p98_luma_diff * 100.0
        ));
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

    if has_duplicate_id_candidate {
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
}

impl ActiveImageIndex {
    fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            by_duplicate_id: HashMap::new(),
            by_stem: HashMap::new(),
            by_time_bucket: HashMap::new(),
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

    let mut candidates: Vec<(ActiveImageMeta, CandidateSource)> = Vec::new();
    let mut seen_cand_ids: HashSet<String> = HashSet::new();
    seen_cand_ids.insert(trashed.id.clone());

    // 1. Immich duplicateId match
    if let Some(ref dup_id) = trashed_summary.duplicate_id {
        if let Some(ids) = active_index.by_duplicate_id.get(dup_id) {
            for cid in ids {
                if candidates.len() >= MAX_CANDIDATES_PER_TRASHED {
                    break;
                }
                if seen_cand_ids.insert(cid.clone()) {
                    if let Some(meta) = active_index.by_id.get(cid) {
                        candidates.push((meta.clone(), CandidateSource::DuplicateId));
                    }
                }
            }
        }
    }

    // 2. Immich Smart Search reverse lookup (CLIP embedding)
    match immich_target
        .search_smart_by_asset_id(&trashed.id, SMART_SEARCH_TOP_K)
        .await
    {
        Ok(SmartSearchOutcome::Hits(items)) => {
            let mut valid_hits = 0usize;
            for item in items {
                let item_id = item.id.trim();
                if item_id.is_empty() || item_id == trashed.id.trim() {
                    continue;
                }
                if item.is_trashed || normalized_asset_media_kind(&item) != "IMAGE" {
                    continue;
                }
                valid_hits += 1;
                if candidates.len() < MAX_CANDIDATES_PER_TRASHED
                    && seen_cand_ids.insert(item_id.to_string())
                {
                    let meta = active_index
                        .by_id
                        .get(item_id)
                        .cloned()
                        .unwrap_or_else(|| ActiveImageMeta::from_dto(&item));
                    candidates.push((meta, CandidateSource::SmartSearch));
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
            let is_dup_id_cand = *source == CandidateSource::DuplicateId;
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
                if asset.is_trashed || asset.id.trim().is_empty() {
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

            // 2. Verify matched surviving asset is still active (exists && !is_trashed)
            match immich_target.get_asset_detail(&matched_id).await {
                Ok(Some(detail)) if !detail.is_trashed => {
                    verified_indices.push(entry_idx);
                    verified_ids.push(trashed_id);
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

    #[test]
    fn test_color_vs_grayscale_downgrades_to_needs_review() {
        let color = make_colorful_pattern(160, 120);
        let gray = make_grayscale_copy(&color);

        let sig_color = decode_image_signature(&encode_rgb(&color, ImageFormat::Png)).unwrap();
        let sig_gray = decode_image_signature(&encode_rgb(&gray, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_color, &sig_gray);

        assert!(
            sim.chroma_mae > SAFE_MAX_CHROMA_MAE,
            "expected chroma_mae > 0.08, got {}",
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
            dhash_distance: 22,
            rgb_correlation: 0.50,
            color_mae: 0.25,
            chroma_mae: 0.20,
            max_patch_chroma_mae: 0.25,
            max_patch_mae: 0.30,
            p98_luma_diff: 0.50,
            aspect_ratio_diff: 0.0,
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
        let (v_smart, _) = classify_candidate_match(
            &trashed,
            &TrashAuditAssetSummary::from_active_meta(&smart_meta),
            smart_sim,
            false,
        );
        assert_eq!(v_dup, TrashAuditVerdict::NeedsReview);
        assert!(reason_dup.contains("duplicateId"));
        assert_eq!(v_smart, TrashAuditVerdict::NoMatch);
        assert!(is_better_candidate_match(
            v_dup,
            &dup_sim,
            &dup_meta,
            v_smart,
            &smart_sim,
            &smart_meta
        ));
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
        let sim = verify_visual_duplicate_pair(&sig_a, &sig_b).expect("same screenshot reencoded must pass");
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
    fn test_tall_portrait_screenshot_uses_64x256_grid_and_catches_single_line_text_diff() {
        // 9:20 phone screenshot aspect ratio (180x400 -> ar = 0.45 < 0.65 -> 64x256 patch grid)
        let make_tall_shot = |changed_line: bool| -> RgbImage {
            let (w, h) = (180u32, 400u32);
            let mut img = RgbImage::from_pixel(w, h, Rgb([246, 247, 250]));
            for y in 0..36 {
                for x in 0..w {
                    img.put_pixel(x, y, Rgb([30, 40, 65]));
                }
            }
            for row in 0..12u32 {
                let y0 = 52 + row * 28;
                for y in y0..(y0 + 10) {
                    for x in 14..(w - 14) {
                        let ink = if row == 5 && changed_line {
                            x > 95 && ((x / 3) % 2 == 0)
                        } else if row == 5 {
                            x < 85 && ((x / 3) % 2 == 0)
                        } else {
                            (x / 4) % 3 != 0
                        };
                        if ink {
                            img.put_pixel(x, y, Rgb([20, 22, 26]));
                        }
                    }
                }
            }
            img
        };

        let sig_a =
            decode_image_signature(&encode_rgb(&make_tall_shot(false), ImageFormat::Png)).unwrap();
        let sig_b =
            decode_image_signature(&encode_rgb(&make_tall_shot(true), ImageFormat::Png)).unwrap();
        assert_eq!((sig_a.patch_w, sig_a.patch_h), (64, 256));
        assert!(verify_visual_duplicate_pair(&sig_a, &sig_b).is_err());
    }

    #[test]
    fn test_one_pixel_shifted_landscape_is_caught_by_strict_zero_shift() {
        // Strict 0-shift guard must catch even a 1px horizontal pan on detailed scenery
        let base = make_colorful_pattern(128, 128);
        let mut img_a = base.clone();
        for y in 64..96 {
            for x in 64..96 {
                let picket = if (x % 3) == 0 {
                    Rgb([245, 245, 245])
                } else {
                    Rgb([20, 25, 30])
                };
                img_a.put_pixel(x, y, picket);
            }
        }
        let mut img_b = RgbImage::new(128, 128);
        for y in 0..128 {
            for x in 0..128 {
                img_b.put_pixel(x, y, *img_a.get_pixel((x + 1).min(127), y));
            }
        }

        let sig_a = decode_image_signature(&encode_rgb(&img_a, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&img_b, ImageFormat::Png)).unwrap();
        let (sim, err) = verify_visual_duplicate_pair(&sig_a, &sig_b)
            .expect_err("1px landscape pan must be caught under strict 0-shift mode");
        assert!(sim.max_patch_mae > SAFE_MAX_PATCH_MAE);
        assert!(err.contains("국소 세부·텍스트 차이"));
    }

    #[test]
    fn test_subtle_localized_pose_change_caught_by_8x8_patch_and_p98_guard() {
        let base = make_colorful_pattern(256, 256);
        let mut posed = base.clone();
        // Small localized change (~10x10 region, < 0.2% of frame): simulates subtle eye/mouth/hand movement
        for y in 112..122 {
            for x in 112..122 {
                posed.put_pixel(x, y, Rgb([245, 235, 225]));
            }
        }

        let sig_a = decode_high_res_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_high_res_image_signature(&encode_rgb(&posed, ImageFormat::Png)).unwrap();
        assert_eq!((sig_a.patch_w, sig_a.patch_h), (256, 256));

        let (sim, err) = verify_visual_duplicate_pair(&sig_a, &sig_b)
            .expect_err("subtle small-region pose change must be caught by 8x8 patch guard");
        assert!(
            sim.max_patch_mae > SAFE_MAX_PATCH_MAE,
            "expected max_patch_mae > {}, got {}",
            SAFE_MAX_PATCH_MAE,
            sim.max_patch_mae
        );
        assert!(err.contains("국소 세부·텍스트 차이"));
    }

    #[test]
    fn test_high_res_preview_png_vs_jpeg_reencoded_passes_strict_guard() {
        let photo = make_colorful_pattern(320, 240);
        let png_bytes = encode_rgb(&photo, ImageFormat::Png);
        let jpg_bytes = encode_rgb(&photo, ImageFormat::Jpeg);

        let hi_a = decode_high_res_image_signature(&png_bytes).unwrap();
        let hi_b = decode_high_res_image_signature(&jpg_bytes).unwrap();
        let sim = verify_visual_duplicate_pair(&hi_a, &hi_b)
            .expect("genuine PNG vs JPEG copy of identical photo must pass high-res strict guard");
        assert!(sim.dhash_distance <= SAFE_MAX_DHASH_DISTANCE);
        assert!(sim.rgb_correlation >= SAFE_MIN_RGB_CORRELATION);
        assert!(sim.max_patch_mae <= SAFE_MAX_PATCH_MAE);
        assert!(sim.p98_luma_diff <= SAFE_MAX_P98_LUMA_DIFF);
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
        assert!(ms_burst.as_deref().unwrap_or("").contains("파일명 촬영시각"));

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
        assert!(detect_burst_metadata_mismatch("P1010001.JPG", None, "P1010002.JPG", None)
            .as_deref()
            .unwrap_or("")
            .contains("연번 파일명"));
        assert!(
            detect_burst_metadata_mismatch("20231007_130359.jpg", None, "20231007_130400.jpg", None)
                .as_deref()
                .unwrap_or("")
                .contains("1.00초 차이")
        );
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
    fn test_ultra_strict_burst_override_passes_identical_reencode_and_blocks_subtle_shift() {
        let base = make_colorful_pattern(256, 256);
        let png_bytes = encode_rgb(&base, ImageFormat::Png);
        let jpg_bytes = encode_rgb(&base, ImageFormat::Jpeg);

        let hi_png = decode_high_res_image_signature(&png_bytes).unwrap();
        let hi_jpg = decode_high_res_image_signature(&jpg_bytes).unwrap();
        let reencode_sim = compare_signatures(&hi_png, &hi_jpg);
        assert!(
            verify_ultra_strict_burst_override(&reencode_sim).is_ok(),
            "identical PNG vs JPEG reencode must pass ultra-strict burst override: {:?}",
            reencode_sim
        );

        // Subtle handheld micro-shift (p98 = 5.5%): passes standard 9% guard, MUST fail ultra-strict 4% guard!
        let subtle_sim = VisualSimilarity {
            dhash_distance: 0,
            rgb_correlation: 0.998,
            color_mae: 0.008,
            chroma_mae: 0.006,
            max_patch_chroma_mae: 0.012,
            max_patch_mae: 0.025,
            p98_luma_diff: 0.055,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        let err = verify_ultra_strict_burst_override(&subtle_sim).unwrap_err();
        assert!(err.contains("상위2%"), "expected p98 reason, got {}", err);

        // Exposure-bracketed (AEB) uniform brightness shift (+24 RGB): dHash/RGB-corr/chroma/mean-centered patch
        // stay near-identical, so `color_mae` MUST catch it!
        let mut brighter = base.clone();
        for px in brighter.pixels_mut() {
            *px = Rgb([
                px[0].saturating_add(24),
                px[1].saturating_add(24),
                px[2].saturating_add(24),
            ]);
        }
        let brighter_png = encode_rgb(&brighter, ImageFormat::Png);
        let hi_bright = decode_high_res_image_signature(&brighter_png).unwrap();
        let aeb_sim = compare_signatures(&hi_png, &hi_bright);
        let aeb_err = verify_ultra_strict_burst_override(&aeb_sim).unwrap_err();
        assert!(
            aeb_err.contains("밝기·노출 차이"),
            "exposure-bracketed shift must be caught by color_mae, got {} (sim={:?})",
            aeb_err,
            aeb_sim
        );

        // Low-variance solid image must never override burst metadata
        let flat_sim = VisualSimilarity {
            low_variance_warning: true,
            ..subtle_sim
        };
        assert!(verify_ultra_strict_burst_override(&flat_sim).is_err());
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
    fn test_p98_luma_diff_guard_catches_distributed_micro_changes() {
        let base = make_colorful_pattern(128, 128);
        let mut shifted = base.clone();
        // Perturb ~3.5% of pixels across multiple blocks by +55 luma so p98 exceeds 0.09
        for y in (4..124).step_by(6) {
            for x in (4..124).step_by(6) {
                let p = shifted.get_pixel(x, y);
                shifted.put_pixel(
                    x,
                    y,
                    Rgb([
                        p[0].saturating_add(70),
                        p[1].saturating_add(70),
                        p[2].saturating_add(70),
                    ]),
                );
            }
        }
        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&shifted, ImageFormat::Png)).unwrap();
        let (sim, err) = verify_visual_duplicate_pair(&sig_a, &sig_b)
            .expect_err("distributed >2% luma change must be caught by p98 guard");
        assert!(
            sim.p98_luma_diff > SAFE_MAX_P98_LUMA_DIFF,
            "expected p98_luma_diff > {}, got {}",
            SAFE_MAX_P98_LUMA_DIFF,
            sim.p98_luma_diff
        );
        assert!(
            err.contains("미세 변화(상위2%)"),
            "expected p98 reason, got: {}",
            err
        );
    }

    #[test]
    fn test_dhash_edge_mask_ignores_flat_jitter_and_falls_back_on_sparse_horizontal_mask() {
        // 1. Horizontal-only bands (black top half, white bottom half): 0 horizontal gradient bits!
        //    Sparse mask (< 8 active bits) must fall back to unmasked dHash rather than vacuously returning 0.
        let mut horiz_a = RgbImage::new(64, 64);
        let mut horiz_b = RgbImage::new(64, 64);
        for y in 0..64 {
            for x in 0..64 {
                let v = if y < 32 { 30 } else { 225 };
                horiz_a.put_pixel(x, y, Rgb([v, v, v]));
                // Add a tiny +1 monotonic horizontal ramp so unmasked dhash bits flip to all-1s
                let vb = v.saturating_add((x / 32) as u8);
                horiz_b.put_pixel(x, y, Rgb([vb, vb, vb]));
            }
        }
        let sig_a = decode_image_signature(&encode_rgb(&horiz_a, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&horiz_b, ImageFormat::Png)).unwrap();
        assert!(
            (sig_a.dhash_edge_mask | sig_b.dhash_edge_mask).count_ones() < DHASH_MIN_ACTIVE_BITS
        );
        let sim = compare_signatures(&sig_a, &sig_b);
        assert_eq!(sim.dhash_distance, (sig_a.dhash ^ sig_b.dhash).count_ones());
        assert!(sim.dhash_distance > 0);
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
    }

    #[test]
    fn test_near_solid_noisy_image_triggers_low_variance_warning() {
        let mut near_solid = RgbImage::from_pixel(64, 64, Rgb([240, 240, 240]));
        near_solid.put_pixel(10, 10, Rgb([242, 240, 240]));
        near_solid.put_pixel(50, 50, Rgb([238, 240, 240]));

        let sig = decode_image_signature(&encode_rgb(&near_solid, ImageFormat::Png)).unwrap();
        assert!(
            !sig.rgb_valid,
            "near-solid low-contrast image must trigger low_variance_warning"
        );
        assert!(verify_visual_duplicate_pair(&sig, &sig).is_err());
    }

    #[test]
    fn test_localized_color_highlight_caught_by_max_patch_chroma_mae() {
        let base = make_colorful_pattern(160, 120);
        let mut highlighted = base.clone();
        // Repaint one quadrant block with same-ish luma but strong magenta/cyan chroma shift
        for y in 0..30 {
            for x in 0..40 {
                highlighted.put_pixel(x, y, Rgb([250, 40, 220]));
            }
        }

        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&highlighted, ImageFormat::Png)).unwrap();
        let sim = compare_signatures(&sig_a, &sig_b);
        assert!(
            sim.max_patch_chroma_mae > SAFE_MAX_PATCH_CHROMA_MAE,
            "expected max_patch_chroma_mae > {}, got {}",
            SAFE_MAX_PATCH_CHROMA_MAE,
            sim.max_patch_chroma_mae
        );
        let (_, err) = verify_visual_duplicate_pair(&sig_a, &sig_b).unwrap_err();
        assert!(err.contains("국소 색상·마킹 차이"));
    }

    #[test]
    fn test_video_verification_fail_closed_and_duration_guard() {
        let frame = make_colorful_pattern(160, 120);
        let sig_a = decode_image_signature(&encode_rgb(&frame, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&frame, ImageFormat::Jpeg)).unwrap();

        // 1. Missing thumbnail -> Fail-Closed
        let err_missing =
            verify_visual_duplicate_video_pair(Some(&sig_a), None, Some(15.0), Some(15.0))
                .unwrap_err();
        assert!(err_missing.1.contains("Fail-Closed"));

        // 2. Duration mismatch (10s vs 120s) -> Held back
        let err_dur =
            verify_visual_duplicate_video_pair(Some(&sig_a), Some(&sig_b), Some(120.0), Some(10.0))
                .unwrap_err();
        assert!(err_dur.1.contains("재생시간 차이"));

        // 3. Missing duration on either side -> Fail-Closed
        let err_no_dur =
            verify_visual_duplicate_video_pair(Some(&sig_a), Some(&sig_b), None, Some(60.0))
                .unwrap_err();
        assert!(err_no_dur.1.contains("재생시간 정보 누락"));

        // 4. Matching thumbnail + duration within tolerance -> Pass
        let ok = verify_visual_duplicate_video_pair(
            Some(&sig_a),
            Some(&sig_b),
            Some(60.0),
            Some(59.5),
        );
        assert!(ok.is_ok());
    }

    #[test]
    fn test_boundary_aspect_ratio_patch_mae_is_symmetric() {
        // Same image at 130x201 (ar = 0.6467 < 0.65 -> 64x256) vs resized 131x200 (ar = 0.655 >= 0.65 -> 128x128)
        let img_a = make_colorful_pattern(130, 201);
        let img_b = image::imageops::resize(&img_a, 131, 200, FilterType::Triangle);
        let sig_a = decode_image_signature(&encode_rgb(&img_a, ImageFormat::Png)).unwrap();
        let sig_b = decode_image_signature(&encode_rgb(&img_b, ImageFormat::Png)).unwrap();
        assert_eq!((sig_a.patch_w, sig_a.patch_h), (64, 256));
        assert_eq!((sig_b.patch_w, sig_b.patch_h), (128, 128));

        let sim_ab = compare_signatures(&sig_a, &sig_b);
        let sim_ba = compare_signatures(&sig_b, &sig_a);
        assert!(
            (sim_ab.max_patch_mae - sim_ba.max_patch_mae).abs() < 1e-5,
            "boundary fallback max_patch_mae must be symmetric: {} vs {}",
            sim_ab.max_patch_mae,
            sim_ba.max_patch_mae
        );
        verify_visual_duplicate_pair(&sig_a, &sig_b)
            .expect("boundary aspect ratio identical photo must pass (a -> b)");
        verify_visual_duplicate_pair(&sig_b, &sig_a)
            .expect("boundary aspect ratio identical photo must pass (b -> a)");
    }

    fn shift_image_horizontal(img: &RgbImage, shift_x: u32) -> RgbImage {
        let (w, h) = img.dimensions();
        let mut out = RgbImage::new(w, h);
        for y in 0..h {
            for x in 0..w {
                let src_x = (x + shift_x) % w;
                out.put_pixel(x, y, *img.get_pixel(src_x, y));
            }
        }
        out
    }

    #[test]
    fn test_evaluate_burst_sequence_candidate_accepts_continuous_burst_and_rejects_copies_or_non_bursts() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let frame3 = shift_image_horizontal(&frame1, 6);

        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();
        let sig3 = decode_image_signature(&encode_rgb(&frame3, ImageFormat::Png)).unwrap();

        // 1. 3-frame continuous burst (chronologically out-of-order input -> sorted internally)
        let frames_3 = vec![
            BurstFrameInput {
                asset_id: "id-3",
                file_name: "IMG_6371.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:04Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig3,
            },
            BurstFrameInput {
                asset_id: "id-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "id-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let verdict = evaluate_burst_sequence_candidate(&frames_3, &HashMap::new())
            .expect("3-frame continuous burst should be detected");
        assert!(verdict.contains("연속 촬영(연사) 판별"));
        assert!(verdict.contains("인접 2쌍"));

        // 2. Identical copy with sequential filename -> MUST be rejected (not a burst)
        let frames_identical = vec![
            BurstFrameInput {
                asset_id: "dup-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "dup-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_identical, &HashMap::new()).is_none(),
            "identical images must not be classified as burst"
        );

        // 3. Unrelated scene with sequential filename -> rejected
        let mut inverted = RgbImage::new(160, 120);
        for (x, y, p) in frame1.enumerate_pixels() {
            inverted.put_pixel(x, y, Rgb([255 - p[0], 255 - p[1], 255 - p[2]]));
        }
        let sig_inv = decode_image_signature(&encode_rgb(&inverted, ImageFormat::Png)).unwrap();
        let frames_unrelated = vec![
            BurstFrameInput {
                asset_id: "unrel-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "unrel-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_inv,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_unrelated, &HashMap::new()).is_none(),
            "unrelated scenes must not be classified as burst"
        );

        // 4. Cropped edit (aspect ratio differs > 3%) -> rejected
        let cropped = make_colorful_pattern(160, 100);
        let sig_crop = decode_image_signature(&encode_rgb(&cropped, ImageFormat::Png)).unwrap();
        let frames_crop = vec![
            BurstFrameInput {
                asset_id: "crop-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "crop-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_crop,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_crop, &HashMap::new()).is_none(),
            "aspect-ratio-mismatched edit must not be classified as burst"
        );

        // 5. Same scene taken > 15s apart (2 minutes) -> rejected even with sequential filenames
        let frames_far_apart = vec![
            BurstFrameInput {
                asset_id: "far-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "far-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:02:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_far_apart, &HashMap::new()).is_none(),
            "shots taken >15s apart must not be classified as burst"
        );

        // 6. Subtle burst recognized via precomputed high-res preview similarity
        let mut hires_sims = HashMap::new();
        hires_sims.insert(
            ("hires-1".to_string(), "hires-2".to_string()),
            VisualSimilarity {
                dhash_distance: 2,
                rgb_correlation: 0.991,
                color_mae: 0.02,
                chroma_mae: 0.015,
                max_patch_chroma_mae: 0.03,
                max_patch_mae: 0.05,
                p98_luma_diff: 0.11,
                aspect_ratio_diff: 0.0,
                low_variance_warning: false,
            },
        );
        let frames_hires = vec![
            BurstFrameInput {
                asset_id: "hires-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "hires-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:01Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_hires, &hires_sims).is_some(),
            "subtle burst failing ultra-strict hi-res check should be accepted via precomputed_hires_sims"
        );
    }

    #[test]
    fn test_build_ordered_stack_asset_ids_keeps_winner_first_and_sorts_losers_chronologically() {
        use crate::targets::immich::ImmichExifInfoDto;

        let make = |id: &str, name: &str, iso: Option<&str>| ImmichDuplicateAssetDto {
            id: id.to_string(),
            original_file_name: name.to_string(),
            exif_info: iso.map(|s| ImmichExifInfoDto {
                date_time_original: Some(s.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let winner = make("winner-best", "IMG_6370.DNG", Some("2025-05-01T10:00:02Z"));
        let losers = vec![
            make("loser-late", "IMG_6372.JPG", Some("2025-05-01T10:00:04Z")),
            make("loser-early", "IMG_6369.JPG", Some("2025-05-01T10:00:00Z")),
            make("loser-mid", "IMG_6371.JPG", Some("2025-05-01T10:00:03Z")),
        ];

        let ordered = build_ordered_stack_asset_ids(&winner, &losers);
        assert_eq!(
            ordered,
            vec![
                "winner-best".to_string(),
                "loser-early".to_string(),
                "loser-mid".to_string(),
                "loser-late".to_string(),
            ]
        );
    }

    #[test]
    fn test_burst_metadata_edge_cases_same_second_subsecond_and_burst_token_cap() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // 1. Same-second timestamped burst with trailing counter (`20250501_100000_001` vs `_002`)
        let same_sec = vec![
            BurstFrameInput {
                asset_id: "ss-1",
                file_name: "20250501_100000_001.jpg",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ss-2",
                file_name: "20250501_100000_002.jpg",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let res_same_sec = evaluate_burst_sequence_candidate(&same_sec, &HashMap::new())
            .expect("same-second sequential burst should be detected");
        assert!(res_same_sec.contains("연번 파일명"));

        // 2. Sub-second EXIF burst (`100ms..999ms`) with non-sequential UUID filenames
        let subsec = vec![
            BurstFrameInput {
                asset_id: "sub-1",
                file_name: "a3f0c8d2-1111-4000-8000-000000000001.jpg",
                exif_capture_iso: Some("2025-05-01T10:00:00.100Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "sub-2",
                file_name: "b4e1d9e3-2222-4000-8000-000000000002.jpg",
                exif_capture_iso: Some("2025-05-01T10:00:00.400Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let res_subsec = evaluate_burst_sequence_candidate(&subsec, &HashMap::new())
            .expect("sub-second EXIF burst should be detected");
        assert!(res_subsec.contains("촬영시각 0.3초 간격"));

        // 3. `BURST` filename pair 5 minutes apart without EXIF must still be rejected by 15s filename timestamp cap
        let burst_far = vec![
            BurstFrameInput {
                asset_id: "bf-1",
                file_name: "20250501_100000_BURST01.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "bf-2",
                file_name: "20250501_100500_BURST01.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&burst_far, &HashMap::new()).is_none(),
            "BURST token must not bypass 15s filename timestamp cap"
        );
    }
}
