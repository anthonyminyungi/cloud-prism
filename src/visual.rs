use crate::targets::immich::{
    asset_capture_iso, asset_exif_capture_iso, normalize_filename_stem, ImmichDuplicateAssetDto,
    ImmichTarget,
};
use image::imageops::FilterType;
use image::GenericImageView;
use std::collections::HashMap;

pub(crate) const SAFE_MAX_DHASH_DISTANCE: u32 = 3;
const DHASH_MIN_ACTIVE_BITS: u32 = 8;
pub(crate) const SAFE_MIN_RGB_CORRELATION: f32 = 0.985;
// Global WB/filter tolerance: ~0.04 ≈ R/B ±8 luma shift (still 2x looser than the burst-override copy gate).
pub(crate) const SAFE_MAX_CHROMA_MAE: f32 = 0.04;
// Exposure/brightness tolerance on the 16x16 RGB grid (same calibrated copy gate as burst override).
pub(crate) const SAFE_MAX_COLOR_MAE: f32 = 0.035;
pub(crate) const SAFE_MAX_PATCH_CHROMA_MAE: f32 = 0.14;
pub(crate) const SAFE_MAX_ASPECT_RATIO_DIFF: f64 = 0.05;
pub(crate) const SAFE_MAX_PATCH_MAE: f32 = 0.035;
pub(crate) const SAFE_MAX_P98_LUMA_DIFF: f32 = 0.09;

// Ultra-strict high-res preview thresholds required to override a burst metadata warning
// (e.g. re-saved messenger copies with sequential/timestamped filenames or EXIF time drift).
// Fail-closed: only applies when 2nd-pass high-res `size=preview` verification actually succeeds.
const BURST_OVERRIDE_MAX_DHASH_DISTANCE: u32 = 1;
const BURST_OVERRIDE_MIN_RGB_CORRELATION: f32 = 0.996;
const BURST_OVERRIDE_MAX_COLOR_MAE: f32 = SAFE_MAX_COLOR_MAE;
const BURST_OVERRIDE_MAX_CHROMA_MAE: f32 = 0.02;
const BURST_OVERRIDE_MAX_PATCH_CHROMA_MAE: f32 = 0.05;
const BURST_OVERRIDE_MAX_ASPECT_RATIO_DIFF: f64 = 0.01;
// Intentionally matches SAFE_MAX_PATCH_MAE (3.5%) so sharp-edge JPEG recompression ringing passes
// while still providing defense-in-depth for standalone callers.
const BURST_OVERRIDE_MAX_PATCH_MAE: f32 = 0.035;
const BURST_OVERRIDE_MAX_P98_LUMA_DIFF: f32 = 0.04;
const MIN_RGB_STD_DEV: f64 = 0.015;

const BURST_MIN_CAPTURE_DIFF_MS: i64 = 2_000;
const BURST_MAX_CAPTURE_DIFF_MS: i64 = 600_000;
const BURST_MAX_FILENAME_SEQ_DELTA: u64 = 20;
const BURST_MIN_MS_TIMESTAMP_DIFF: i64 = 100;
const BURST_MIN_SAME_PREFIX_SEC_DIFF_MS: i64 = 1_000;
const BURST_MAX_MS_TIMESTAMP_DIFF: i64 = 600_000;
const PLAUSIBLE_MIN_EPOCH_MS: i64 = 315_532_800_000; // 1980-01-01T00:00:00Z

const BURST_STACK_MAX_CAPTURE_DIFF_MS: i64 = 15_000;
/// Upper bound on adjacent-frame capture gap for the separate "similar scene (retake)" stack tier.
const SIMILAR_SCENE_STACK_MAX_CAPTURE_DIFF_MS: i64 = 1_800_000;
const BURST_STACK_MIN_EXIF_DIFF_MS: i64 = 100;
/// Stack-only lower bound for sub-100ms millisecond bursts (merge guards keep `BURST_MIN_MS_TIMESTAMP_DIFF`).
const BURST_STACK_MIN_FILENAME_MS_DIFF: i64 = 1;
const PLAUSIBLE_MIN_UNIX_MS: i64 = 1_000_000_000_000; // 2001-09-09T01:46:40Z
const PLAUSIBLE_MAX_UNIX_MS: i64 = 4_102_444_800_000; // 2100-01-01T00:00:00Z
const BURST_STACK_MAX_ASPECT_RATIO_DIFF: f64 = 0.03;
const BURST_STACK_MIN_RGB_CORRELATION: f32 = 0.78;
const BURST_STACK_MAX_DHASH_DISTANCE: u32 = 18;
const BURST_STACK_MAX_CHROMA_MAE: f32 = 0.12;
const BURST_STACK_MAX_COLOR_MAE: f32 = 0.15;
/// Loose sanity bounds for non-screenshot photo stack candidates. Immich has already grouped them as
/// semantically similar and metadata proves consecutive capture, so rotation, aspect-ratio changes,
/// pan/zoom, and exposure/WB shifts are allowed while inverted/opposite or low-variance pairs stay blocked.
const PHOTO_STACK_MAX_DHASH_DISTANCE: u32 = 48;
const PHOTO_STACK_MIN_RGB_CORRELATION: f32 = -0.2;
const ASYMMETRIC_EXIF_VARIANT_MAX_DIFF_MS: i64 = 10_800_000; // 3 hours
const ASYMMETRIC_EXIF_VARIANT_MAX_DHASH: u32 = 10;
const ASYMMETRIC_EXIF_VARIANT_MIN_RGB_CORR: f32 = 0.65;
const TZ_OFFSET_TOLERANCE_MS: i64 = 30_000;
const TZ_OFFSET_MAX_HOURS: i64 = 14;
const TZ_SEQ_MAX_COUNTER_DELTA: u64 = 5;

const VIDEO_SAFE_MAX_DHASH_DISTANCE: u32 = 10;
const VIDEO_SAFE_MIN_RGB_CORRELATION: f32 = 0.90;
const VIDEO_SAFE_MAX_CHROMA_MAE: f32 = 0.10;
pub(crate) const VIDEO_MAX_DURATION_ABS_DIFF_SECS: f64 = 2.0;
pub(crate) const VIDEO_MAX_DURATION_REL_DIFF: f64 = 0.05;
pub(crate) const VIDEO_STRICT_ROUNDING_SECS: f64 = 0.25;

const PATCH_LUMA_SIZE: usize = 128;
const PATCH_BLOCK_SIZE: usize = 8; // 128x128 (16x16), 64x256 (8x32), 256x64 (32x8); 2x on high-res preview
const TALL_ASPECT_THRESHOLD: f64 = 0.65;
const WIDE_ASPECT_THRESHOLD: f64 = 1.54;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentDomain {
    NaturalPhoto,
    GraphicOrDocument,
}

#[derive(Debug, Clone, Copy)]
pub struct DuplicatePairContext {
    pub same_unique_stem: bool,
    pub same_subsec_exif_and_dims: bool,
    pub same_sec_exif_and_dims: bool,
    pub same_sec_capture_and_near_dims: bool,
    pub domain_a: ContentDomain,
    pub domain_b: ContentDomain,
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
    pub flat_ratio: f32,
    pub sharp_edge_ratio: f32,
    pub top3_luma_bin_ratio: f32,
}

fn compute_domain_stats(luma: &[u8], w: usize, h: usize) -> (f32, f32, f32) {
    if w < 2 || h < 2 || luma.len() != w.saturating_mul(h) {
        return (1.0, 0.0, 1.0);
    }
    let mut flat = 0usize;
    let mut non_flat = 0usize;
    let mut sharp = 0usize;
    for y in 1..h {
        let row = y * w;
        let prow = (y - 1) * w;
        for x in 1..w {
            let v = luma[row + x];
            let dx = v.abs_diff(luma[row + x - 1]);
            let dy = v.abs_diff(luma[prow + x]);
            if dx <= 1 && dy <= 1 {
                flat += 1;
            } else {
                non_flat += 1;
                if dx.max(dy) >= 35 {
                    sharp += 1;
                }
            }
        }
    }
    let total = (w - 1) * (h - 1);
    let mut bins = [0u32; 64];
    for &v in luma {
        bins[(v >> 2) as usize] += 1;
    }
    bins.sort_unstable_by(|a, b| b.cmp(a));
    let top3: u32 = bins[..3].iter().sum();
    (
        flat as f32 / total.max(1) as f32,
        if non_flat > 0 {
            sharp as f32 / non_flat as f32
        } else {
            0.0
        },
        top3 as f32 / luma.len().max(1) as f32,
    )
}

pub fn classify_content_domain(
    file_name: &str,
    has_camera_exif: bool,
    sig: &ImageSignature,
) -> ContentDomain {
    if is_screenshot_like_filename(file_name) {
        return ContentDomain::GraphicOrDocument;
    }
    if !has_camera_exif {
        if sig.aspect_ratio < 0.55 || sig.aspect_ratio > 2.1 {
            return ContentDomain::GraphicOrDocument;
        }
        if sig.rgb_valid
            && sig.top3_luma_bin_ratio >= 0.45
            && (sig.flat_ratio >= 0.35 || sig.sharp_edge_ratio >= 0.15)
        {
            return ContentDomain::GraphicOrDocument;
        }
    }
    ContentDomain::NaturalPhoto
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
    let (flat_ratio, sharp_edge_ratio, top3_luma_bin_ratio) =
        compute_domain_stats(&luma_128, patch_w, patch_h);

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
        flat_ratio,
        sharp_edge_ratio,
        top3_luma_bin_ratio,
    })
}

/// Evaluates strict 0-shift `8x8` block max MAE and 98th-percentile per-pixel luma difference.
/// Zero shift tolerance is intentionally enforced so slight landscape pans and subtle burst pose
/// changes are caught rather than absorbed.
fn eval_luma_patch_metrics(a: &[u8], b: &[u8], w: usize, h: usize, delta_mean: f32) -> (f32, f32) {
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

fn box_downsample_luma(
    src: &[u8],
    src_w: usize,
    src_h: usize,
    dst_w: usize,
    dst_h: usize,
) -> Vec<u8> {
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

fn eval_luma_patch_metrics_shifted(
    a: &[u8],
    b: &[u8],
    w: usize,
    h: usize,
    delta_mean: f32,
    dx: isize,
    dy: isize,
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
                let ay = by * PATCH_BLOCK_SIZE + py;
                let Some(sy) = ay.checked_add_signed(dy).filter(|&v| v < h) else {
                    continue;
                };
                let row_a = ay * w;
                let row_b = sy * w;
                let col_base = bx * PATCH_BLOCK_SIZE;
                for px in 0..PATCH_BLOCK_SIZE {
                    let ax = col_base + px;
                    let Some(sx) = ax.checked_add_signed(dx).filter(|&v| v < w) else {
                        continue;
                    };
                    let va = a[row_a + ax] as f32;
                    let vb = b[row_b + sx] as f32;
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

fn compute_min_shifted_patch_metrics(
    a: &ImageSignature,
    b: &ImageSignature,
    max_shift: isize,
) -> (f32, f32) {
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
    let (grid_a, grid_b, common_w, common_h);
    let down_a_buf;
    let down_b_buf;
    if a.patch_w == b.patch_w && a.patch_h == b.patch_h {
        common_w = a.patch_w;
        common_h = a.patch_h;
        grid_a = a.luma_128.as_slice();
        grid_b = b.luma_128.as_slice();
    } else {
        common_w = a.patch_w.min(b.patch_w);
        common_h = a.patch_h.min(b.patch_h);
        down_a_buf = box_downsample_luma(&a.luma_128, a.patch_w, a.patch_h, common_w, common_h);
        down_b_buf = box_downsample_luma(&b.luma_128, b.patch_w, b.patch_h, common_w, common_h);
        grid_a = down_a_buf.as_slice();
        grid_b = down_b_buf.as_slice();
    }

    let mut best: Option<(f32, f32)> = None;
    for dy in -max_shift..=max_shift {
        for dx in -max_shift..=max_shift {
            let candidate = eval_luma_patch_metrics_shifted(
                grid_a, grid_b, common_w, common_h, delta_mean, dx, dy,
            );
            let is_better = match best {
                None => true,
                Some((b_pm, b_p98)) => {
                    candidate.1 < b_p98 || (candidate.1 == b_p98 && candidate.0 < b_pm)
                }
            };
            if is_better {
                best = Some(candidate);
            }
        }
    }
    best.unwrap_or((0.0, 0.0))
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
        return eval_luma_patch_metrics(&a.luma_128, &b.luma_128, a.patch_w, a.patch_h, delta_mean);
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

pub(crate) fn parse_capture_iso_epoch_ms(iso: &str) -> Option<i64> {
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

/// Extracts a trusted capture timestamp strictly from EXIF `dateTimeOriginal` or an embedded
/// filename capture timestamp — never falling back to `file_created_at`/`file_modified_at`.
pub(crate) fn extract_trusted_capture_epoch_ms(
    file_name: &str,
    exif_capture_iso: Option<&str>,
) -> Option<i64> {
    exif_capture_iso
        .and_then(parse_capture_iso_epoch_ms)
        .or_else(|| {
            let stem = normalize_filename_stem(file_name);
            parse_filename_capture_timestamp_ms(&stem).map(|(_, ms, _, _)| ms)
        })
}

/// Returns `true` for filenames that look like screenshots or screen captures, which must keep
/// the strict scene-continuity gate so consecutive chats/screens are not stacked together.
/// Generic `.jpg`/`.heic` photos missing camera EXIF are NOT treated as screenshots.
fn is_screenshot_like_filename(file_name: &str) -> bool {
    let lower = file_name.trim().to_ascii_lowercase();
    lower.ends_with(".png")
        || [
            "screenshot",
            "screen_shot",
            "screen shot",
            "screen-shot",
            "스크린샷",
            "\u{1109}\u{1173}\u{110f}\u{1173}\u{1105}\u{1175}\u{11ab}\u{1109}\u{1163}\u{11ba}",
            "화면 캡처",
            "캡처",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
}

/// Distinguishes naive local camera wall-clock timestamps (`YYYYMMDD_HHMMSS`) from true UTC
/// Unix epoch millisecond timestamps (`1549248850980`) so they are never subtracted across timezones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilenameTimestampKind {
    LocalWallClock,
    UtcUnixEpoch,
}

/// Extracts `(prefix, epoch_ms, has_millis, kind)` from camera/export timestamped filenames such as:
///
/// - MYBOX/iOS: `p20231007_130344367_2d413a51-...` (`LocalWallClock`)
/// - Pixel/Android: `pxl_20231007_130343123`, `img_20231007_130343123`, `img_20180531_200017_442` (`LocalWallClock`)
/// - Samsung: `20231007_130359`, `img_20231007_130359` (`LocalWallClock`)
/// - Dash-separated: `Screenshot_20180330-225921` (`LocalWallClock`)
/// - Exact 13-digit Unix epoch ms: `1549248850980`, `1549250897754-2` (`UtcUnixEpoch`)
///
/// Uses `chrono::NaiveDate` validation so midnight and minute rollovers are handled accurately.
fn parse_filename_capture_timestamp_ms(
    stem: &str,
) -> Option<(&str, i64, bool, FilenameTimestampKind)> {
    let bytes = stem.as_bytes();
    if bytes.len() >= 15 {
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
            if !matches!(bytes.get(start + 8), Some(b'_' | b'-')) {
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
                (
                    stem[time_start + 6..time_start + 9].parse::<u32>().ok()?,
                    true,
                )
            } else {
                (0u32, false)
            };
            let dt = date.and_hms_milli_opt(hh, mm, ss, ms)?;
            let epoch_ms = dt.and_utc().timestamp_millis();
            if epoch_ms < PLAUSIBLE_MIN_EPOCH_MS {
                continue;
            }
            return Some((
                &stem[..start],
                epoch_ms,
                has_ms,
                FilenameTimestampKind::LocalWallClock,
            ));
        }
    }

    if bytes.len() >= 13 {
        for start in 0..=bytes.len().saturating_sub(13) {
            let valid_left = start == 0 || bytes[start - 1] == b'_' || bytes[start - 1] == b'-';
            let valid_right =
                start + 13 == bytes.len() || bytes[start + 13] == b'_' || bytes[start + 13] == b'-';
            if !valid_left || !valid_right {
                continue;
            }
            if !bytes[start..start + 13].iter().all(|b| b.is_ascii_digit()) {
                continue;
            }
            if let Ok(epoch_ms) = stem[start..start + 13].parse::<i64>() {
                if (PLAUSIBLE_MIN_UNIX_MS..=PLAUSIBLE_MAX_UNIX_MS).contains(&epoch_ms) {
                    return Some((
                        &stem[..start],
                        epoch_ms,
                        true,
                        FilenameTimestampKind::UtcUnixEpoch,
                    ));
                }
            }
        }
    }
    None
}

/// Returns the gap adjusted for an integer-hour timezone shift (`±1..=14h ± 30s`), if any.
fn effective_tz_adjusted_diff_ms(diff_ms: i64, max_gap_ms: i64) -> Option<i64> {
    if diff_ms <= max_gap_ms {
        return Some(diff_ms);
    }
    for k in 1..=TZ_OFFSET_MAX_HOURS {
        let offset = k * 3_600_000i64;
        let residual = (diff_ms - offset).abs();
        if residual <= TZ_OFFSET_TOLERANCE_MS && residual <= max_gap_ms {
            return Some(residual);
        }
    }
    None
}

/// Returns `true` when both filenames share the same non-empty unique asset stem
/// (e.g. `IMG_0697.JPG` vs `IMG_0697(1).JPG`, `IMG_0316.HEIC` vs `IMG_0316.jpg`).
pub fn is_same_unique_asset_stem_pair(name_a: &str, name_b: &str) -> bool {
    let stem_a = normalize_filename_stem(name_a);
    let stem_b = normalize_filename_stem(name_b);
    !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a)
}

/// Splits a trailing single ASCII digit immediately preceded by `-` or `_`
/// (e.g. `1549250897754-2` -> `("1549250897754-", 2)`). Used only for stack-tier
/// same-timestamp sequence checks so `split_trailing_counter` keeps ignoring `_1`/`_2`.
fn split_separated_single_digit_counter(stem: &str) -> Option<(&str, u64)> {
    let bytes = stem.as_bytes();
    if bytes.len() < 3 {
        return None;
    }
    let last = bytes[bytes.len() - 1];
    let sep = bytes[bytes.len() - 2];
    if !last.is_ascii_digit() || !matches!(sep, b'-' | b'_') {
        return None;
    }
    Some((&stem[..bytes.len() - 1], (last - b'0') as u64))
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
                    && chrono::NaiveDate::parse_from_str(&stem[stem.len() - 8..], "%Y%m%d").is_ok();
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
    detect_burst_metadata_mismatch_with_exif(
        name_a,
        capture_iso_a,
        true,
        name_b,
        capture_iso_b,
        true,
    )
}

/// Detects burst/continuous-shot or retake metadata signals between two photos:
///
/// - Fine EXIF capture-time delta (`0.1s..=600.0s` when both timestamps carry non-zero
///   millisecond precision `ms % 1000 != 0`, or `2.0s..=600.0s` otherwise): skipped when both
///   assets share the exact same unique camera/timestamped stem (e.g. `20190131_122747.jpg`
///   original vs recompressed copy whose upload/filename timestamp differs by a few seconds, or
///   `Notes_..._1.jpg` vs `...(1).jpg`), or when camera EXIF (`Make`/`Model`/`LensModel`) is
///   asymmetric (one copy had EXIF stripped and Immich synthesized `dateTimeOriginal` from
///   upload/save time).
/// - Embedded filename timestamps (`PYYYYMMDD_HHMMSSmmm_...`, `PXL_YYYYMMDD_HHMMSSmmm`,
///   `YYYYMMDD_HHMMSS`) across midnight/minute rollovers; same-instant filename timestamps
///   (`diff_ms == 0`) fall through to sequential trailing counter comparison (`_001` vs `_002`).
/// - Sequential camera filenames with the same prefix and different trailing sequence number
///   (`1..=20`, e.g. `IMG_6369.HEIC` vs `IMG_6370.HEIC`, `P1010001.JPG` vs `P1010002.JPG`).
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
                // When both EXIF timestamps carry real sub-second precision, rounding drift cannot
                // explain a gap, so sub-2s bursts become detectable (>= 100ms).
                let both_subsec = ms_a % 1000 != 0 && ms_b % 1000 != 0;
                let min_diff_ms = if both_subsec {
                    BURST_MIN_MS_TIMESTAMP_DIFF
                } else {
                    BURST_MIN_CAPTURE_DIFF_MS
                };
                if (min_diff_ms..=BURST_MAX_CAPTURE_DIFF_MS).contains(&diff_ms) {
                    if diff_ms % 1000 == 0 {
                        signals.push(format!("촬영시각 {}초 차이", diff_ms / 1000));
                    } else {
                        signals.push(format!("촬영시각 {:.2}초 차이", diff_ms as f64 / 1000.0));
                    }
                }
            }
        }
    }

    if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        let mut check_counter = true;
        if let (Some((pref_a, ms_a, has_ms_a, kind_a)), Some((pref_b, ms_b, has_ms_b, kind_b))) = (
            parse_filename_capture_timestamp_ms(&stem_a),
            parse_filename_capture_timestamp_ms(&stem_b),
        ) {
            if kind_a == kind_b {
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
                // Same-instant timestamps still fall through to trailing burst counters (`_001` / `_002`).
                check_counter = diff_ms == 0;
            }
        }
        if let (true, Some((pref_a, num_a, _)), Some((pref_b, num_b, _))) = (
            check_counter,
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
        .or_else(|| parse_filename_capture_timestamp_ms(&stem).map(|(_, ms, _, _)| ms))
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

/// Tighter metadata continuity check used specifically for classifying stack sequences.
/// Enforces a hard `max_gap_ms` upper bound on comparable EXIF / filename capture deltas so shots
/// taken further apart are never auto-grouped even if filenames happen to be sequential.
/// Returns `Err(reason)` describing why the pair lacks continuity.
#[derive(Debug)]
enum TightBurstMetaError {
    SameUniqueStem(String),
    ExifGapExceeded(String),
    FilenameGapExceeded(String),
    NoSignal(String),
}

impl TightBurstMetaError {
    fn into_message(self) -> String {
        match self {
            Self::SameUniqueStem(s)
            | Self::ExifGapExceeded(s)
            | Self::FilenameGapExceeded(s)
            | Self::NoSignal(s) => s,
        }
    }
}

fn detect_tight_burst_pair_metadata(
    name_a: &str,
    exif_capture_iso_a: Option<&str>,
    has_camera_exif_a: bool,
    name_b: &str,
    exif_capture_iso_b: Option<&str>,
    has_camera_exif_b: bool,
    max_gap_ms: i64,
    allow_same_instant_variant: bool,
) -> std::result::Result<String, TightBurstMetaError> {
    let stem_a = normalize_filename_stem(name_a);
    let stem_b = normalize_filename_stem(name_b);
    let same_unique_stem = !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a);
    if same_unique_stem {
        return Err(TightBurstMetaError::SameUniqueStem(format!(
            "동일 파일명 사본 ({} ↔ {})",
            name_a.trim(),
            name_b.trim()
        )));
    }
    let gap_exceeded = |diff_ms: i64| {
        format!(
            "촬영시각 간격 {:.1}초가 기준 {}초 초과 ({} ↔ {})",
            diff_ms as f64 / 1000.0,
            max_gap_ms / 1000,
            name_a.trim(),
            name_b.trim()
        )
    };

    let (exif_diff_ms, exif_both_subsec) = if has_camera_exif_a == has_camera_exif_b {
        if let (Some(iso_a), Some(iso_b)) = (exif_capture_iso_a, exif_capture_iso_b) {
            if let (Some(ms_a), Some(ms_b)) = (
                parse_capture_iso_epoch_ms(iso_a),
                parse_capture_iso_epoch_ms(iso_b),
            ) {
                (
                    Some((ms_a - ms_b).abs()),
                    ms_a % 1000 != 0 && ms_b % 1000 != 0,
                )
            } else {
                (None, false)
            }
        } else {
            (None, false)
        }
    } else {
        (None, false)
    };

    let fn_ts_diff = if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        match (
            parse_filename_capture_timestamp_ms(&stem_a),
            parse_filename_capture_timestamp_ms(&stem_b),
        ) {
            (Some((pref_a, ms_a, has_ms_a, kind_a)), Some((pref_b, ms_b, has_ms_b, kind_b)))
                if kind_a == kind_b =>
            {
                Some((
                    pref_a,
                    pref_b,
                    (ms_a - ms_b).abs(),
                    has_ms_a,
                    has_ms_b,
                    kind_a,
                ))
            }
            _ => None,
        }
    } else {
        None
    };

    let tight_seq_counter = if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        match (
            split_trailing_counter(&stem_a),
            split_trailing_counter(&stem_b),
        ) {
            (Some((pref_a, num_a, _)), Some((pref_b, num_b, _))) => {
                pref_a == pref_b && (1..=TZ_SEQ_MAX_COUNTER_DELTA).contains(&num_a.abs_diff(num_b))
            }
            _ => false,
        }
    } else {
        false
    };

    let mut signals: Vec<String> = Vec::new();
    let mut skip_exif_signal = false;
    let mut pushed_tz_seq_signal = false;
    if let Some(d) = exif_diff_ms.filter(|&d| d > max_gap_ms) {
        let valid_same_prefix_fn_ts =
            fn_ts_diff.is_some_and(|(pref_a, pref_b, fn_diff_ms, has_ms_a, has_ms_b, kind)| {
                let min_fn_ms = if has_ms_a && has_ms_b {
                    BURST_STACK_MIN_FILENAME_MS_DIFF
                } else {
                    BURST_MIN_SAME_PREFIX_SEC_DIFF_MS
                };
                kind == FilenameTimestampKind::LocalWallClock
                    && pref_a == pref_b
                    && (min_fn_ms..=max_gap_ms).contains(&fn_diff_ms)
            });
        if valid_same_prefix_fn_ts {
            skip_exif_signal = true;
        } else if tight_seq_counter {
            if let Some(adj) = effective_tz_adjusted_diff_ms(d, max_gap_ms) {
                signals.push(format!(
                    "연번 파일명 · 타임존 보정 {:.1}초 간격 ({} ↔ {})",
                    adj as f64 / 1000.0,
                    name_a.trim(),
                    name_b.trim()
                ));
                skip_exif_signal = true;
                pushed_tz_seq_signal = true;
            } else {
                return Err(TightBurstMetaError::ExifGapExceeded(gap_exceeded(d)));
            }
        } else {
            return Err(TightBurstMetaError::ExifGapExceeded(gap_exceeded(d)));
        }
    }

    if !skip_exif_signal {
        if let Some(diff_ms) = exif_diff_ms {
            let min_exif_ms = if exif_both_subsec {
                BURST_STACK_MIN_FILENAME_MS_DIFF
            } else {
                BURST_STACK_MIN_EXIF_DIFF_MS
            };
            if (min_exif_ms..=max_gap_ms).contains(&diff_ms) {
                if diff_ms >= 100 {
                    signals.push(format!("촬영시각 {:.1}초 간격", diff_ms as f64 / 1000.0));
                } else {
                    signals.push(format!("촬영시각 {:.3}초 간격", diff_ms as f64 / 1000.0));
                }
            }
        }
    }

    if !stem_a.is_empty() && !stem_b.is_empty() && stem_a != stem_b {
        let mut pushed_filename_ts = false;
        let mut same_filename_ts = false;
        if let Some((pref_a, pref_b, diff_ms, has_ms_a, has_ms_b, _kind)) = fn_ts_diff {
            // Hard upper bound on filename capture timestamps as well so BURST tokens cannot
            // bypass the gap limit when EXIF is absent or asymmetric.
            if diff_ms > max_gap_ms {
                return Err(TightBurstMetaError::FilenameGapExceeded(gap_exceeded(
                    diff_ms,
                )));
            }
            same_filename_ts = diff_ms == 0;
            let min_diff_ms = if has_ms_a && has_ms_b {
                BURST_STACK_MIN_FILENAME_MS_DIFF
            } else if pref_a == pref_b {
                BURST_MIN_SAME_PREFIX_SEC_DIFF_MS
            } else {
                BURST_STACK_MIN_EXIF_DIFF_MS
            };
            if (min_diff_ms..=max_gap_ms).contains(&diff_ms) {
                if diff_ms >= 100 {
                    signals.push(format!(
                        "파일명 촬영시각 {:.2}초 간격 ({} ↔ {})",
                        diff_ms as f64 / 1000.0,
                        name_a.trim(),
                        name_b.trim()
                    ));
                } else {
                    signals.push(format!(
                        "파일명 촬영시각 {:.3}초 간격 ({} ↔ {})",
                        diff_ms as f64 / 1000.0,
                        name_a.trim(),
                        name_b.trim()
                    ));
                }
                pushed_filename_ts = true;
            }
        }

        if !pushed_filename_ts && !pushed_tz_seq_signal {
            let mut pushed_counter = false;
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
                        pushed_counter = true;
                    }
                }
            }
            if !pushed_counter && same_filename_ts {
                if let (Some((pref_a, num_a)), Some((pref_b, num_b))) = (
                    split_separated_single_digit_counter(&stem_a),
                    split_separated_single_digit_counter(&stem_b),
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
        }

        if name_a.to_ascii_lowercase().contains("burst")
            && name_b.to_ascii_lowercase().contains("burst")
        {
            signals.push("BURST 연사 파일명".to_string());
        }

        if is_edit_variant_stem_pair(&stem_a, &stem_b) {
            signals.push(format!(
                "원본·편집본 ({} ↔ {})",
                name_a.trim(),
                name_b.trim()
            ));
        }
    }

    if signals.is_empty()
        && allow_same_instant_variant
        && exif_diff_ms == Some(0)
        && !is_screenshot_like_filename(name_a)
        && !is_screenshot_like_filename(name_b)
    {
        signals.push(format!(
            "동일 시각 파생본(보정·크롭) ({} ↔ {})",
            name_a.trim(),
            name_b.trim()
        ));
    }

    if signals.is_empty() {
        Err(TightBurstMetaError::NoSignal(format!(
            "촬영시각·연번 파일명 연속 촬영 신호 없음 ({} ↔ {})",
            name_a.trim(),
            name_b.trim()
        )))
    } else {
        Ok(signals.join(", "))
    }
}

/// `true` when one normalized stem is the other plus an editing suffix, e.g. iOS Korean export
/// `IMG_8442-수정됨` vs `IMG_8442`, or `photo_edited` vs `photo` (original + edited version).
fn is_edit_variant_stem_pair(stem_a: &str, stem_b: &str) -> bool {
    let (short, long) = if stem_a.len() <= stem_b.len() {
        (stem_a, stem_b)
    } else {
        (stem_b, stem_a)
    };
    if short.is_empty() || short == long || !long.starts_with(short) {
        return false;
    }
    let rest = long[short.len()..]
        .trim_start_matches(|c: char| matches!(c, '-' | '_' | ' ' | '(' | '.' | '~'));
    ["수정됨", "편집", "edited", "edit", "modified"]
        .iter()
        .any(|suffix| rest.starts_with(suffix))
}

#[derive(Clone, Copy)]
pub struct BurstFrameInput<'a> {
    pub asset_id: &'a str,
    pub file_name: &'a str,
    pub exif_capture_iso: Option<&'a str>,
    pub fallback_capture_iso: Option<&'a str>,
    pub has_camera_exif: bool,
    pub sig: &'a ImageSignature,
}

/// Kind of non-destructive stack candidate detected for a held duplicate group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StackCandidateKind {
    /// Continuous shooting: adjacent frames within 15s.
    Burst,
    /// Retakes of the same scene: adjacent frames within 30 minutes (or same-instant derivatives / bursts with internal copies).
    SimilarScene,
}

/// Evaluates a chronologically ordered sequence of candidate images to determine whether they form
/// a genuine continuous-shooting (burst) sequence rather than identical copies, cropped/filtered
/// edits, or unrelated scenes.
///
/// Requires ALL adjacent frame pairs `(F[i], F[i+1])` to satisfy:
/// 1. Tight burst metadata continuity (`<= 15s`, distinct non-copy stems)
/// 2. Visual non-identity (fails `verify_ultra_strict_burst_override`)
/// 3. Adjacent-frame scene continuity (loose sanity bounds for non-screenshot photos; strict for screenshots)
pub fn evaluate_burst_sequence_candidate(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
) -> Option<String> {
    evaluate_sequence_with_gap(
        frames,
        precomputed_hires_sims,
        BURST_STACK_MAX_CAPTURE_DIFF_MS,
        "연속 촬영(연사) 판별",
        false,
        false,
    )
    .ok()
}

/// Classifies a frame sequence into the burst tier (adjacent gaps <= 15s) or, failing that, the
/// similar-scene retake tier (adjacent gaps <= 30min, also allowing same-instant crop/edit
/// derivatives and multi-frame sequences containing an internal duplicate copy pair).
/// Returns `Err(reason)` explaining why neither applies.
pub fn evaluate_stack_sequence_candidate(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
) -> std::result::Result<(StackCandidateKind, String), String> {
    if let Ok(reason) = evaluate_sequence_with_gap(
        frames,
        precomputed_hires_sims,
        BURST_STACK_MAX_CAPTURE_DIFF_MS,
        "연속 촬영(연사) 판별",
        false,
        false,
    ) {
        return Ok((StackCandidateKind::Burst, reason));
    }
    evaluate_sequence_with_gap(
        frames,
        precomputed_hires_sims,
        SIMILAR_SCENE_STACK_MAX_CAPTURE_DIFF_MS,
        "유사 장면(재촬영) 판별",
        true,
        true,
    )
    .map(|reason| (StackCandidateKind::SimilarScene, reason))
}

enum StackPairOutcome {
    Progression(String, VisualSimilarity),
    InternalCopy(String),
}

fn chronological_frame_order(frames: &[BurstFrameInput<'_>]) -> Vec<usize> {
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
    ordered_indices
}

/// Evaluates one chronologically adjacent frame pair: metadata continuity within `max_gap_ms`,
/// visual non-identity, and scene continuity.
fn evaluate_stack_pair(
    a: &BurstFrameInput<'_>,
    b: &BurstFrameInput<'_>,
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
    max_gap_ms: i64,
    allow_same_instant_variant: bool,
    allow_internal_copies: bool,
) -> std::result::Result<StackPairOutcome, String> {
    // Use high-res preview similarity when available (winner<->loser pairs); non-winner
    // adjacent pairs in 3+ frame bursts evaluate against chunk signatures.
    let sim = precomputed_hires_sims
        .get(&(a.asset_id.to_string(), b.asset_id.to_string()))
        .or_else(|| precomputed_hires_sims.get(&(b.asset_id.to_string(), a.asset_id.to_string())))
        .cloned()
        .unwrap_or_else(|| compare_signatures(a.sig, b.sig));

    let domain_a = classify_content_domain(a.file_name, a.has_camera_exif, a.sig);
    let domain_b = classify_content_domain(b.file_name, b.has_camera_exif, b.sig);
    let strict_screenshot = domain_a == ContentDomain::GraphicOrDocument
        || domain_b == ContentDomain::GraphicOrDocument;
    if strict_screenshot {
        return Err(format!(
            "스크린샷·문서·그래픽 이미지는 스택 후보에서 제외 ({} ↔ {})",
            a.file_name.trim(),
            b.file_name.trim()
        ));
    }

    let stem_a = normalize_filename_stem(a.file_name);
    let stem_b = normalize_filename_stem(b.file_name);
    let fn_diff_ms = match (
        parse_filename_capture_timestamp_ms(&stem_a),
        parse_filename_capture_timestamp_ms(&stem_b),
    ) {
        (Some((_, ms_a, _, kind_a)), Some((_, ms_b, _, kind_b))) if kind_a == kind_b => {
            Some((ms_a - ms_b).abs())
        }
        _ => None,
    };

    if allow_internal_copies && !strict_screenshot {
        let same_unique_stem =
            !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a);
        let visually_identical = verify_ultra_strict_burst_override(&sim).is_ok();
        let comparable_exif_diff_ms = if a.has_camera_exif == b.has_camera_exif {
            match (a.exif_capture_iso, b.exif_capture_iso) {
                (Some(iso_a), Some(iso_b)) => {
                    match (
                        parse_capture_iso_epoch_ms(iso_a),
                        parse_capture_iso_epoch_ms(iso_b),
                    ) {
                        (Some(ms_a), Some(ms_b)) => Some((ms_a - ms_b).abs()),
                        _ => None,
                    }
                }
                _ => None,
            }
        } else {
            None
        };
        let exif_ok = if same_unique_stem {
            comparable_exif_diff_ms
                .is_none_or(|d| effective_tz_adjusted_diff_ms(d, max_gap_ms).is_some())
        } else {
            comparable_exif_diff_ms.is_none_or(|d| d <= max_gap_ms)
        };
        if (same_unique_stem || visually_identical)
            && exif_ok
            && fn_diff_ms.is_none_or(|d| d <= max_gap_ms)
            && passes_stack_scene_continuity(&sim, false)
        {
            let msg = if same_unique_stem {
                format!(
                    "동일 파일명 사본 ({} ↔ {})",
                    a.file_name.trim(),
                    b.file_name.trim()
                )
            } else {
                format!(
                    "인접 프레임이 동일 사본 수준(병합 대상) ({} ↔ {})",
                    a.file_name.trim(),
                    b.file_name.trim()
                )
            };
            return Ok(StackPairOutcome::InternalCopy(msg));
        }
    }

    let meta_signal = match detect_tight_burst_pair_metadata(
        a.file_name,
        a.exif_capture_iso,
        a.has_camera_exif,
        b.file_name,
        b.exif_capture_iso,
        b.has_camera_exif,
        max_gap_ms,
        allow_same_instant_variant,
    ) {
        Ok(sig) => sig,
        Err(meta_err) => {
            if allow_same_instant_variant
                && !strict_screenshot
                && verify_ultra_strict_burst_override(&sim).is_err()
                && !sim.low_variance_warning
            {
                let fallback_diff_ms = match (a.fallback_capture_iso, b.fallback_capture_iso) {
                    (Some(iso_a), Some(iso_b)) => {
                        match (
                            parse_capture_iso_epoch_ms(iso_a),
                            parse_capture_iso_epoch_ms(iso_b),
                        ) {
                            (Some(ms_a), Some(ms_b)) => Some((ms_a - ms_b).abs()),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                if a.has_camera_exif != b.has_camera_exif
                    && matches!(
                        meta_err,
                        TightBurstMetaError::NoSignal(_)
                            | TightBurstMetaError::FilenameGapExceeded(_)
                    )
                    && fallback_diff_ms.is_some_and(|d| d <= ASYMMETRIC_EXIF_VARIANT_MAX_DIFF_MS)
                    && fn_diff_ms.is_none_or(|d| d <= ASYMMETRIC_EXIF_VARIANT_MAX_DIFF_MS)
                    && sim.dhash_distance <= ASYMMETRIC_EXIF_VARIANT_MAX_DHASH
                    && sim.rgb_correlation >= ASYMMETRIC_EXIF_VARIANT_MIN_RGB_CORR
                {
                    return Ok(StackPairOutcome::Progression(
                        format!(
                            "EXIF 미보유 파생본 ({} ↔ {})",
                            a.file_name.trim(),
                            b.file_name.trim()
                        ),
                        sim,
                    ));
                }

                // Visual-first continuity when at least one asset lacks trusted camera EXIF
                // and no known timestamp gap exceeds the 3h asymmetric derivative window.
                if !(a.has_camera_exif && b.has_camera_exif)
                    && fallback_diff_ms.is_none_or(|d| d <= ASYMMETRIC_EXIF_VARIANT_MAX_DIFF_MS)
                    && fn_diff_ms.is_none_or(|d| d <= ASYMMETRIC_EXIF_VARIANT_MAX_DIFF_MS)
                    && sim.dhash_distance <= 3
                    && sim.rgb_correlation >= 0.97
                    && sim.aspect_ratio_diff <= 0.02
                    && sim.chroma_mae <= 0.05
                {
                    return Ok(StackPairOutcome::Progression(
                        format!(
                            "시각 연속 장면 (EXIF 미보유) ({} ↔ {})",
                            a.file_name.trim(),
                            b.file_name.trim()
                        ),
                        sim,
                    ));
                }

                // Color-filter / tone derivative within 72h for natural photos
                const COLOR_FILTER_DERIVATIVE_MAX_DIFF_MS: i64 = 72 * 3_600 * 1_000;
                const BACKUP_DRIFT_SAME_CAMERA_MAX_DIFF_MS: i64 = 48 * 3_600 * 1_000;
                const BACKUP_DRIFT_HIGH_SIM_MAX_DIFF_MS: i64 = 96 * 3_600 * 1_000;
                let exif_diff_ms = match (a.exif_capture_iso, b.exif_capture_iso) {
                    (Some(iso_a), Some(iso_b)) => {
                        match (
                            parse_capture_iso_epoch_ms(iso_a),
                            parse_capture_iso_epoch_ms(iso_b),
                        ) {
                            (Some(ms_a), Some(ms_b)) => Some((ms_a - ms_b).abs()),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                let any_diff_ms = exif_diff_ms.or(fn_diff_ms).or(fallback_diff_ms);
                if matches!(
                    meta_err,
                    TightBurstMetaError::ExifGapExceeded(_)
                        | TightBurstMetaError::FilenameGapExceeded(_)
                        | TightBurstMetaError::NoSignal(_)
                ) && any_diff_ms.is_some_and(|d| d <= COLOR_FILTER_DERIVATIVE_MAX_DIFF_MS)
                    && fn_diff_ms.is_none_or(|d| d <= COLOR_FILTER_DERIVATIVE_MAX_DIFF_MS)
                    && sim.dhash_distance <= 1
                    && sim.rgb_correlation >= 0.98
                    && sim.aspect_ratio_diff <= 0.01
                    && sim.max_patch_mae <= 0.08
                    && sim.p98_luma_diff <= 0.08
                    && sim.max_patch_mae <= sim.p98_luma_diff * 2.5 + 0.015
                {
                    return Ok(StackPairOutcome::Progression(
                        format!(
                            "색감·필터 보정 파생본 ({} ↔ {})",
                            a.file_name.trim(),
                            b.file_name.trim()
                        ),
                        sim,
                    ));
                }

                // Rule A: 48h same-camera-prefix backup timestamp drift (e.g. +25h15m export drift)
                let same_camera_prefix = matches!(
                    (
                        split_trailing_counter(&stem_a),
                        split_trailing_counter(&stem_b),
                    ),
                    (Some((pa, na, _)), Some((pb, nb, _)))
                        if pa == pb
                            && is_known_camera_counter_prefix(pa)
                            && (1..=BURST_MAX_FILENAME_SEQ_DELTA).contains(&na.abs_diff(nb))
                );
                if !(a.has_camera_exif && b.has_camera_exif)
                    && matches!(
                        meta_err,
                        TightBurstMetaError::ExifGapExceeded(_)
                            | TightBurstMetaError::FilenameGapExceeded(_)
                    )
                    && same_camera_prefix
                    && any_diff_ms.is_some_and(|d| d <= BACKUP_DRIFT_SAME_CAMERA_MAX_DIFF_MS)
                    && fn_diff_ms.is_none_or(|d| d <= BACKUP_DRIFT_SAME_CAMERA_MAX_DIFF_MS)
                    && sim.dhash_distance <= 10
                    && sim.rgb_correlation >= 0.78
                    && sim.aspect_ratio_diff <= 0.01
                    && sim.chroma_mae <= 0.035
                    && sim.p98_luma_diff >= 0.05
                {
                    return Ok(StackPairOutcome::Progression(
                        format!(
                            "동일 카메라 백업 시각 보정 ({} ↔ {})",
                            a.file_name.trim(),
                            b.file_name.trim()
                        ),
                        sim,
                    ));
                }

                // Rule B: 96h high-visual-continuity NaturalPhoto backup drift (e.g. EXIF-stripped 1440px re-export)
                if !(a.has_camera_exif && b.has_camera_exif)
                    && matches!(
                        meta_err,
                        TightBurstMetaError::ExifGapExceeded(_)
                            | TightBurstMetaError::FilenameGapExceeded(_)
                            | TightBurstMetaError::NoSignal(_)
                    )
                    && any_diff_ms.is_some_and(|d| d <= BACKUP_DRIFT_HIGH_SIM_MAX_DIFF_MS)
                    && fn_diff_ms.is_none_or(|d| d <= BACKUP_DRIFT_HIGH_SIM_MAX_DIFF_MS)
                    && sim.dhash_distance <= 9
                    && sim.rgb_correlation >= 0.94
                    && sim.aspect_ratio_diff <= 0.02
                    && sim.chroma_mae <= 0.045
                    && sim.p98_luma_diff >= 0.05
                {
                    return Ok(StackPairOutcome::Progression(
                        format!(
                            "고유사 자연 사진 백업 시각 보정 ({} ↔ {})",
                            a.file_name.trim(),
                            b.file_name.trim()
                        ),
                        sim,
                    ));
                }
            }
            return Err(meta_err.into_message());
        }
    };

    // Reject if adjacent frames are visually identical copies (should be merged, not stacked)
    if verify_ultra_strict_burst_override(&sim).is_ok() {
        return Err(format!(
            "인접 프레임이 동일 사본 수준(병합 대상) ({} ↔ {})",
            a.file_name.trim(),
            b.file_name.trim()
        ));
    }

    // Adjacent-frame scene continuity gate
    if !passes_stack_scene_continuity(&sim, strict_screenshot) {
        return Err(format!(
            "인접 프레임 장면 연속성 미달 ({} ↔ {}: 유사도 {:.1}%, dHash {}/64, 종횡비차 {:.1}%, 색상차 {:.3}, 밝기차 {:.3}{}{})",
            a.file_name.trim(),
            b.file_name.trim(),
            sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
            sim.dhash_distance,
            sim.aspect_ratio_diff * 100.0,
            sim.chroma_mae,
            sim.color_mae,
            if sim.low_variance_warning { ", 저대비" } else { "" },
            if strict_screenshot { ", 스크린샷 엄격 기준" } else { "" }
        ));
    }
    Ok(StackPairOutcome::Progression(meta_signal, sim))
}

/// Scene-continuity gate for stack candidates: strict for screenshots/screen captures, loose sanity
/// bounds for non-screenshot photos.
fn passes_stack_scene_continuity(sim: &VisualSimilarity, strict_screenshot: bool) -> bool {
    if sim.low_variance_warning {
        return false;
    }
    if strict_screenshot {
        sim.aspect_ratio_diff <= BURST_STACK_MAX_ASPECT_RATIO_DIFF
            && sim.rgb_correlation >= BURST_STACK_MIN_RGB_CORRELATION
            && sim.dhash_distance <= BURST_STACK_MAX_DHASH_DISTANCE
            && sim.chroma_mae <= BURST_STACK_MAX_CHROMA_MAE
            && sim.color_mae <= BURST_STACK_MAX_COLOR_MAE
    } else {
        sim.dhash_distance <= PHOTO_STACK_MAX_DHASH_DISTANCE
            && sim.rgb_correlation >= PHOTO_STACK_MIN_RGB_CORRELATION
    }
}

/// Diagnostic-only result: the longest chronologically contiguous run of frames inside a rejected
/// group that would itself qualify as a stack candidate.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialStackHint {
    pub frame_count: usize,
    pub total_frames: usize,
    pub kind: StackCandidateKind,
    pub file_names: Vec<String>,
}

/// Finds the longest run of >= 2 chronologically adjacent frames whose every adjacent pair passes
/// the stack gates (burst tier if all pairs are within 15s, otherwise the 30-minute similar-scene
/// tier). Returns `None` unless the run is a strict subset of `total_frames` (the whole group,
/// including assets that were ineligible and excluded from `frames`). Never changes stacking.
pub fn find_longest_stackable_subrun(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
    total_frames: usize,
) -> Option<PartialStackHint> {
    if frames.len() < 2 {
        return None;
    }
    let order = chronological_frame_order(frames);
    // (passes similar-scene tier, also passes burst tier) for each adjacent pair
    let pair_ok: Vec<(bool, bool)> = order
        .windows(2)
        .map(|w| {
            let (a, b) = (&frames[w[0]], &frames[w[1]]);
            let scene = matches!(
                evaluate_stack_pair(
                    a,
                    b,
                    precomputed_hires_sims,
                    SIMILAR_SCENE_STACK_MAX_CAPTURE_DIFF_MS,
                    true,
                    false,
                ),
                Ok(StackPairOutcome::Progression(..))
            );
            let burst = scene
                && matches!(
                    evaluate_stack_pair(
                        a,
                        b,
                        precomputed_hires_sims,
                        BURST_STACK_MAX_CAPTURE_DIFF_MS,
                        false,
                        false,
                    ),
                    Ok(StackPairOutcome::Progression(..))
                );
            (scene, burst)
        })
        .collect();

    // best = (pair_count, all_burst, start_pair_index)
    let mut best: Option<(usize, bool, usize)> = None;
    let mut i = 0;
    while i < pair_ok.len() {
        if !pair_ok[i].0 {
            i += 1;
            continue;
        }
        let start = i;
        let mut all_burst = true;
        while i < pair_ok.len() && pair_ok[i].0 {
            all_burst &= pair_ok[i].1;
            i += 1;
        }
        let len = i - start;
        let better = match best {
            None => true,
            Some((b_len, b_burst, _)) => len > b_len || (len == b_len && all_burst && !b_burst),
        };
        if better {
            best = Some((len, all_burst, start));
        }
    }

    let (pairs, all_burst, start) = best?;
    let frame_count = pairs + 1;
    if frame_count >= total_frames {
        return None;
    }
    Some(PartialStackHint {
        frame_count,
        total_frames,
        kind: if all_burst {
            StackCandidateKind::Burst
        } else {
            StackCandidateKind::SimilarScene
        },
        file_names: order[start..=start + pairs]
            .iter()
            .map(|&idx| frames[idx].file_name.trim().to_string())
            .collect(),
    })
}

/// Evaluates whether two non-identical image assets are provably distinct (safe candidates for
/// non-destructive Immich duplicate dismissal). Never classifies partial edits, low-variance
/// images, near-identical copies, or mixed `(NaturalPhoto, GraphicOrDocument)` pairs as distinct.
pub fn evaluate_distinct_pair(
    a: &BurstFrameInput<'_>,
    b: &BurstFrameInput<'_>,
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
) -> std::result::Result<String, String> {
    let sim = precomputed_hires_sims
        .get(&(a.asset_id.to_string(), b.asset_id.to_string()))
        .or_else(|| precomputed_hires_sims.get(&(b.asset_id.to_string(), a.asset_id.to_string())))
        .cloned()
        .unwrap_or_else(|| compare_signatures(a.sig, b.sig));

    if sim.low_variance_warning {
        return Err("단색·저대비 이미지 — 수동 검토 유지".to_string());
    }
    if verify_ultra_strict_burst_override(&sim).is_ok() {
        return Err("동일 사본 수준 — 해제 제외".to_string());
    }

    let domain_a = classify_content_domain(a.file_name, a.has_camera_exif, a.sig);
    let domain_b = classify_content_domain(b.file_name, b.has_camera_exif, b.sig);

    let stem_a = normalize_filename_stem(a.file_name);
    let stem_b = normalize_filename_stem(b.file_name);
    if !stem_a.is_empty() && stem_a == stem_b && is_unique_asset_stem(&stem_a) {
        return Err("동일 고유 파일명 — 해제 제외".to_string());
    }
    let exif_a = a.exif_capture_iso.and_then(parse_capture_iso_epoch_ms);
    let exif_b = b.exif_capture_iso.and_then(parse_capture_iso_epoch_ms);
    let fn_a = parse_filename_capture_timestamp_ms(&stem_a);
    let fn_b = parse_filename_capture_timestamp_ms(&stem_b);
    let exif_diff_ms = exif_a.zip(exif_b).map(|(ea, eb)| (ea - eb).abs());
    let fn_diff_ms = match (fn_a, fn_b) {
        (Some((_, ms_a, _, kind_a)), Some((_, ms_b, _, kind_b))) if kind_a == kind_b => {
            Some((ms_a - ms_b).abs())
        }
        _ => None,
    };
    // Never fall back to `fallback_capture_iso` (file_created_at / file_modified_at).
    // When both EXIF and filename timestamps exist, take the conservative minimum; when mixing
    // UTC EXIF with a naive `LocalWallClock` filename timestamp, subtract a 14h timezone margin.
    let trusted_gap_ms = match (exif_diff_ms, fn_diff_ms) {
        (Some(e), Some(f)) => Some(e.min(f)),
        (Some(e), None) => Some(e),
        (None, Some(f)) => Some(f),
        (None, None) => match ((exif_a, fn_a), (exif_b, fn_b)) {
            ((Some(ea), _), (None, Some((_, fb, _, kind)))) => {
                let raw = (ea - fb).abs();
                Some(match kind {
                    FilenameTimestampKind::UtcUnixEpoch => raw,
                    FilenameTimestampKind::LocalWallClock => raw.saturating_sub(14 * 3_600 * 1_000),
                })
            }
            ((None, Some((_, fa, _, kind))), (Some(eb), _)) => {
                let raw = (fa - eb).abs();
                Some(match kind {
                    FilenameTimestampKind::UtcUnixEpoch => raw,
                    FilenameTimestampKind::LocalWallClock => raw.saturating_sub(14 * 3_600 * 1_000),
                })
            }
            _ => None,
        },
    };

    match (domain_a, domain_b) {
        // Track A: both assets must be screenshots/documents/graphics (never NaturalPhoto + PNG).
        (ContentDomain::GraphicOrDocument, ContentDomain::GraphicOrDocument) => {
            if sim.rgb_correlation < 0.85 || sim.dhash_distance >= 6 {
                return Ok(format!(
                    "스크린샷·그래픽 화면 구성 상이 (유사도 {:.1}%, dHash {}/64)",
                    sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                    sim.dhash_distance
                ));
            }
            if sim.max_patch_mae >= 0.045 {
                let (shifted_pm, _) = compute_min_shifted_patch_metrics(a.sig, b.sig, 1);
                if sim.max_patch_mae >= 0.12 && shifted_pm >= 0.12 {
                    return Ok(format!(
                        "스크린샷·그래픽 내용 차이 (국소차 {:.1}%)",
                        shifted_pm * 100.0
                    ));
                }
                if shifted_pm >= 0.045 && trusted_gap_ms.is_some_and(|d| d >= 24 * 3_600 * 1_000) {
                    return Ok(format!(
                        "다른 날 캡처된 그래픽·바코드 차이 ({}일 차, 국소차 {:.1}%)",
                        trusted_gap_ms.unwrap_or(0) / 86_400_000,
                        shifted_pm * 100.0
                    ));
                }
            }
            Err("스크린샷·그래픽 차이가 경미하여 수동 검토 유지".to_string())
        }
        // Track B: unrelated natural photos taken far apart with clear structural divergence.
        (ContentDomain::NaturalPhoto, ContentDomain::NaturalPhoto) => {
            if detect_partial_edit_pair(a.sig, b.sig, domain_a, domain_b).is_some() {
                return Err("부분 편집 의심 — 해제 제외".to_string());
            }
            if verify_rotated_natural_photo_copy(a.sig, b.sig)
                || verify_cropped_natural_photo_copy(a.sig, b.sig)
                || verify_cropped_natural_photo_copy(b.sig, a.sig)
            {
                return Err("회전·크롭 사본 — 해제 제외".to_string());
            }
            let same_camera_prefix_close = matches!(
                (
                    split_trailing_counter(&stem_a),
                    split_trailing_counter(&stem_b),
                ),
                (Some((pa, na, _)), Some((pb, nb, _)))
                    if pa == pb
                        && is_known_camera_counter_prefix(pa)
                        && na.abs_diff(nb) <= 100
            );
            let Some(gap_ms) = trusted_gap_ms else {
                return Err("신뢰 가능한 촬영시각 부재 — 수동 검토 유지".to_string());
            };
            if gap_ms >= 7 * 86_400_000
                && (sim.dhash_distance >= 10
                    || (sim.rgb_correlation < 0.75 && sim.dhash_distance >= 4))
            {
                return Ok(format!(
                    "다른 시기·다른 장면 사진 ({}일 차, 유사도 {:.1}%, dHash {}/64)",
                    gap_ms / 86_400_000,
                    sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                    sim.dhash_distance
                ));
            }
            if gap_ms >= 24 * 3_600_000
                && !same_camera_prefix_close
                && (sim.dhash_distance >= 12
                    || (sim.rgb_correlation < 0.65 && sim.dhash_distance >= 6))
            {
                return Ok(format!(
                    "다른 날·다른 장면 사진 ({}시간 차, 유사도 {:.1}%, dHash {}/64)",
                    gap_ms / 3_600_000,
                    sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                    sim.dhash_distance
                ));
            }
            Err("자연 사진이 확실히 다른 사진 기준 미달 — 수동 검토 유지".to_string())
        }
        // Mixed domain: protect NaturalPhoto + edited PNG from accidental auto-dismiss.
        _ => Err("자연 사진과 그래픽 혼재 — 수동 검토 유지".to_string()),
    }
}

/// Evaluates whether every pair in a group is provably distinct and safe for bulk dismissal.
pub fn evaluate_distinct_group_candidate(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
) -> Option<String> {
    if frames.len() < 2 || frames.len() > 32 {
        return None;
    }
    let mut first_reason: Option<String> = None;
    let mut pair_count = 0usize;
    for i in 0..frames.len() {
        for j in (i + 1)..frames.len() {
            let reason =
                evaluate_distinct_pair(&frames[i], &frames[j], precomputed_hires_sims).ok()?;
            if first_reason.is_none() {
                first_reason = Some(reason);
            }
            pair_count += 1;
        }
    }
    let mut reason = first_reason?;
    if pair_count > 1 {
        reason.push_str(&format!(" ({pair_count}쌍 모두 상이)"));
    }
    Some(reason)
}

fn frame_timestamp_ms(f: &BurstFrameInput<'_>) -> Option<i64> {
    f.exif_capture_iso
        .and_then(parse_capture_iso_epoch_ms)
        .or_else(|| f.fallback_capture_iso.and_then(parse_capture_iso_epoch_ms))
        .or_else(|| {
            let stem = normalize_filename_stem(f.file_name);
            parse_filename_capture_timestamp_ms(&stem).map(|(_, ms, _, _)| ms)
        })
}

/// Pre-deduplicates redundant internal `NaturalPhoto` same-unique-stem copies before
/// chronological sorting so a single backup copy with a shifted mtime (e.g. +25h) never splits
/// an otherwise valid burst/retake sequence. Returns `(kept_indices, collapsed_count)`.
fn pre_dedup_internal_photo_copies(frames: &[BurstFrameInput<'_>]) -> (Vec<usize>, usize) {
    let mut parent: Vec<usize> = (0..frames.len()).collect();
    fn find(parent: &mut [usize], i: usize) -> usize {
        if parent[i] != i {
            parent[i] = find(parent, parent[i]);
        }
        parent[i]
    }
    for i in 0..frames.len() {
        let dom_i = classify_content_domain(
            frames[i].file_name,
            frames[i].has_camera_exif,
            frames[i].sig,
        );
        if dom_i != ContentDomain::NaturalPhoto {
            continue;
        }
        for j in (i + 1)..frames.len() {
            let dom_j = classify_content_domain(
                frames[j].file_name,
                frames[j].has_camera_exif,
                frames[j].sig,
            );
            if dom_j != ContentDomain::NaturalPhoto {
                continue;
            }
            if is_same_unique_asset_stem_pair(frames[i].file_name, frames[j].file_name)
                && verify_visual_duplicate_pair_with_same_stem(frames[i].sig, frames[j].sig, true)
                    .is_ok()
            {
                let ri = find(&mut parent, i);
                let rj = find(&mut parent, j);
                if ri != rj {
                    parent[rj] = ri;
                }
            }
        }
    }

    let mut clusters: HashMap<usize, Vec<usize>> = HashMap::new();
    for idx in 0..frames.len() {
        let root = find(&mut parent, idx);
        clusters.entry(root).or_default().push(idx);
    }

    // Preserve deterministic order by smallest index in cluster
    let mut ordered_clusters: Vec<Vec<usize>> = clusters.into_values().collect();
    ordered_clusters.sort_by_key(|c| c[0]);

    let mut kept: Vec<usize> = Vec::with_capacity(ordered_clusters.len());
    let mut collapsed = 0usize;
    for (ci, members) in ordered_clusters.iter().enumerate() {
        if members.len() == 1 {
            kept.push(members[0]);
            continue;
        }
        // Compute median timestamp of OTHER unique clusters
        let mut other_ts: Vec<i64> = Vec::new();
        for (cj, other_members) in ordered_clusters.iter().enumerate() {
            if cj == ci {
                continue;
            }
            for &oi in other_members {
                if let Some(ts) = frame_timestamp_ms(&frames[oi]) {
                    other_ts.push(ts);
                }
            }
        }
        let target_ts = if other_ts.is_empty() {
            None
        } else {
            other_ts.sort_unstable();
            Some(other_ts[other_ts.len() / 2])
        };

        let best = *members
            .iter()
            .min_by_key(|&&idx| {
                let ts_dist = match (target_ts, frame_timestamp_ms(&frames[idx])) {
                    (Some(tgt), Some(ts)) => (ts - tgt).abs(),
                    (Some(_), None) => i64::MAX / 2,
                    (None, _) => 0,
                };
                let no_exif_rank = if frames[idx].has_camera_exif { 0 } else { 1 };
                let fallback_ts = frame_timestamp_ms(&frames[idx]).unwrap_or(i64::MAX);
                (ts_dist, no_exif_rank, fallback_ts, idx)
            })
            .unwrap();
        kept.push(best);
        collapsed += members.len() - 1;
    }

    (kept, collapsed)
}

fn evaluate_sequence_with_gap(
    frames: &[BurstFrameInput<'_>],
    precomputed_hires_sims: &HashMap<(String, String), VisualSimilarity>,
    max_gap_ms: i64,
    label: &str,
    allow_same_instant_variant: bool,
    allow_internal_copies: bool,
) -> std::result::Result<String, String> {
    if frames.len() < 2 {
        return Err("비교할 프레임 부족".to_string());
    }

    let (active_frames, pre_collapsed_copies) = if allow_internal_copies {
        let (kept_indices, collapsed) = pre_dedup_internal_photo_copies(frames);
        if collapsed > 0 {
            let sub: Vec<BurstFrameInput<'_>> = kept_indices
                .into_iter()
                .map(|idx| {
                    let f = &frames[idx];
                    BurstFrameInput {
                        asset_id: f.asset_id,
                        file_name: f.file_name,
                        exif_capture_iso: f.exif_capture_iso,
                        fallback_capture_iso: f.fallback_capture_iso,
                        has_camera_exif: f.has_camera_exif,
                        sig: f.sig,
                    }
                })
                .collect();
            (std::borrow::Cow::Owned(sub), collapsed)
        } else {
            (std::borrow::Cow::Borrowed(frames), 0)
        }
    } else {
        (std::borrow::Cow::Borrowed(frames), 0)
    };

    if active_frames.len() < 2 {
        return Err("모든 프레임이 동일 파일명 사본".to_string());
    }

    let ordered_indices = chronological_frame_order(&active_frames);

    let mut first_meta_signal: Option<String> = None;
    let mut first_copy_err: Option<String> = None;
    let mut internal_copy_count = pre_collapsed_copies;
    let mut min_rgb_corr = f32::INFINITY;
    let mut max_dhash_dist = 0u32;
    let mut max_p98_diff = 0.0f32;
    let mut pair_count = 0usize;

    for pair in ordered_indices.windows(2) {
        match evaluate_stack_pair(
            &active_frames[pair[0]],
            &active_frames[pair[1]],
            precomputed_hires_sims,
            max_gap_ms,
            allow_same_instant_variant,
            allow_internal_copies,
        )? {
            StackPairOutcome::Progression(meta_signal, sim) => {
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
            StackPairOutcome::InternalCopy(err_msg) => {
                internal_copy_count += 1;
                if first_copy_err.is_none() {
                    first_copy_err = Some(err_msg);
                }
            }
        }
    }

    if pair_count == 0 {
        return Err(first_copy_err.unwrap_or_else(|| "비교할 프레임 부족".to_string()));
    }
    let meta_summary = first_meta_signal.ok_or_else(|| "비교할 프레임 부족".to_string())?;
    let copy_suffix = if internal_copy_count > 0 {
        format!(" · 내부 사본 {}쌍 포함", internal_copy_count)
    } else {
        String::new()
    };
    Ok(format!(
        "{} — {} · 인접 {}쌍 연속 유사(최소 유사도 {:.1}%, 최대 dHash {}/64, 최대 상위2%차 {:.1}%){}",
        label,
        meta_summary,
        pair_count,
        min_rgb_corr.clamp(0.0, 1.0) * 100.0,
        max_dhash_dist,
        max_p98_diff * 100.0,
        copy_suffix
    ))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum SecondaryVisualGuardViolation {
    AspectRatio(f64),
    ColorMae(f32),
    ChromaMae(f32),
    PatchChromaMae(f32),
    PatchLumaMae(f32),
    P98LumaDiff(f32),
}

/// Evaluates the shared secondary visual safety guards beyond `dhash_distance` and
/// `rgb_correlation` so duplicate smart-merge and trash reverse-audit enforce identical gates.
pub(crate) fn collect_secondary_visual_guard_violations(
    sim: &VisualSimilarity,
) -> Vec<SecondaryVisualGuardViolation> {
    let mut violations = Vec::new();
    if sim.aspect_ratio_diff > SAFE_MAX_ASPECT_RATIO_DIFF {
        violations.push(SecondaryVisualGuardViolation::AspectRatio(
            sim.aspect_ratio_diff,
        ));
    }
    if sim.color_mae > SAFE_MAX_COLOR_MAE {
        violations.push(SecondaryVisualGuardViolation::ColorMae(sim.color_mae));
    }
    if sim.chroma_mae > SAFE_MAX_CHROMA_MAE {
        violations.push(SecondaryVisualGuardViolation::ChromaMae(sim.chroma_mae));
    }
    if sim.max_patch_chroma_mae > SAFE_MAX_PATCH_CHROMA_MAE {
        violations.push(SecondaryVisualGuardViolation::PatchChromaMae(
            sim.max_patch_chroma_mae,
        ));
    }
    if sim.max_patch_mae > SAFE_MAX_PATCH_MAE {
        violations.push(SecondaryVisualGuardViolation::PatchLumaMae(
            sim.max_patch_mae,
        ));
    }
    if sim.p98_luma_diff > SAFE_MAX_P98_LUMA_DIFF {
        violations.push(SecondaryVisualGuardViolation::P98LumaDiff(
            sim.p98_luma_diff,
        ));
    }
    violations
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
            format!("단색 또는 저대비 이미지 (dHash {}/64)", sim.dhash_distance),
        ));
    }

    let mut reasons: Vec<String> = Vec::new();
    if sim.dhash_distance > SAFE_MAX_DHASH_DISTANCE {
        reasons.push(format!("dHash {}/64", sim.dhash_distance));
    }
    if sim.rgb_correlation < SAFE_MIN_RGB_CORRELATION {
        reasons.push(format!(
            "유사도 {:.1}%",
            sim.rgb_correlation.clamp(0.0, 1.0) * 100.0
        ));
    }
    for violation in collect_secondary_visual_guard_violations(&sim) {
        let msg = match violation {
            SecondaryVisualGuardViolation::AspectRatio(v) => {
                format!("종횡비 차이 {:.1}%", v * 100.0)
            }
            SecondaryVisualGuardViolation::ColorMae(v) => format!("밝기·노출 차이 {:.3}", v),
            SecondaryVisualGuardViolation::ChromaMae(v) => format!("색상·채도 차이 {:.3}", v),
            SecondaryVisualGuardViolation::PatchChromaMae(v) => {
                format!("국소 색상·마킹 차이 {:.2}", v)
            }
            SecondaryVisualGuardViolation::PatchLumaMae(v) => {
                format!("국소 세부·텍스트 차이 {:.1}%", v * 100.0)
            }
            SecondaryVisualGuardViolation::P98LumaDiff(v) => {
                format!("미세 변화(상위2%) {:.1}%", v * 100.0)
            }
        };
        reasons.push(msg);
    }

    if reasons.is_empty() {
        Ok(sim)
    } else {
        Err((sim, reasons.join(" · ")))
    }
}

/// Duplicate smart-merge visual verifier with narrow same-unique-stem copy tolerances for:
/// - Identical solid/low-variance copies (e.g. black frames across HEIC/JPG)
/// - Flat-gradient dHash jitter
/// - Uniform JPEG ringing or ±1px border-crop recompression (verified via ±1px shift alignment
///   and an anti-localized-edit invariant so localized edits like `dup-hires-diff` remain held)
///
/// Distinct filenames (e.g. gifticons with different barcodes) always keep the strict 0-shift guard.
pub fn verify_visual_duplicate_pair_with_same_stem(
    a: &ImageSignature,
    b: &ImageSignature,
    same_unique_stem: bool,
) -> std::result::Result<VisualSimilarity, (VisualSimilarity, String)> {
    let res = verify_visual_duplicate_pair(a, b);
    let Err((sim, reason)) = res else {
        return res;
    };
    if !same_unique_stem {
        return Err((sim, reason));
    }

    if sim.low_variance_warning {
        if sim.dhash_distance == 0
            && sim.aspect_ratio_diff <= 0.01
            && sim.color_mae <= 0.005
            && sim.chroma_mae <= 0.005
            && sim.max_patch_chroma_mae <= 0.02
            && sim.max_patch_mae <= 0.01
            && sim.p98_luma_diff <= 0.01
        {
            return Ok(sim);
        }
        return Err((sim, reason));
    }

    let common_ok = sim.aspect_ratio_diff <= 0.01
        && sim.color_mae <= SAFE_MAX_COLOR_MAE
        && sim.chroma_mae <= 0.025
        && sim.max_patch_chroma_mae <= 0.06;
    if !common_ok {
        return Err((sim, reason));
    }

    // Flat-gradient dHash jitter
    if sim.rgb_correlation >= 0.999
        && sim.max_patch_mae <= 0.01
        && sim.p98_luma_diff <= 0.01
        && sim.chroma_mae <= 0.005
    {
        return Ok(sim);
    }

    // Uniform JPEG ringing or ±1px border-crop recompression
    if sim.dhash_distance <= 1 && sim.rgb_correlation >= 0.994 {
        let (shifted_pm, shifted_p98) = compute_min_shifted_patch_metrics(a, b, 1);
        let (max_pm, max_p98) = if sim.rgb_correlation >= 0.998 && sim.dhash_distance == 0 {
            (0.18, 0.22)
        } else {
            (0.12, 0.14)
        };
        if (shifted_pm <= SAFE_MAX_PATCH_MAE && shifted_p98 <= SAFE_MAX_P98_LUMA_DIFF)
            || (shifted_pm <= max_pm
                && shifted_p98 <= max_p98
                && shifted_pm <= shifted_p98 * 2.5 + 0.02)
        {
            return Ok(sim);
        }
    }

    Err((sim, reason))
}

fn resample_luma_bilinear(src: &[u8], sw: usize, sh: usize, dw: usize, dh: usize) -> Vec<u8> {
    if sw == dw && sh == dh {
        return src.to_vec();
    }
    if sw == 0 || sh == 0 || dw == 0 || dh == 0 || src.len() != sw.saturating_mul(sh) {
        return vec![0; dw.saturating_mul(dh)];
    }
    let mut out = Vec::with_capacity(dw * dh);
    let sx_scale = if dw > 1 {
        (sw - 1) as f32 / (dw - 1) as f32
    } else {
        0.0
    };
    let sy_scale = if dh > 1 {
        (sh - 1) as f32 / (dh - 1) as f32
    } else {
        0.0
    };
    for y in 0..dh {
        let fy = y as f32 * sy_scale;
        let y0 = fy.floor() as usize;
        let y1 = (y0 + 1).min(sh - 1);
        let wy = fy - y0 as f32;
        for x in 0..dw {
            let fx = x as f32 * sx_scale;
            let x0 = fx.floor() as usize;
            let x1 = (x0 + 1).min(sw - 1);
            let wx = fx - x0 as f32;
            let p00 = src[y0 * sw + x0] as f32;
            let p10 = src[y0 * sw + x1] as f32;
            let p01 = src[y1 * sw + x0] as f32;
            let p11 = src[y1 * sw + x1] as f32;
            let top = p00 + (p10 - p00) * wx;
            let bot = p01 + (p11 - p01) * wx;
            let val = (top + (bot - top) * wy).round().clamp(0.0, 255.0) as u8;
            out.push(val);
        }
    }
    out
}

fn resample_luma_area_or_bilinear(
    src: &[u8],
    sw: usize,
    sh: usize,
    dw: usize,
    dh: usize,
) -> Vec<u8> {
    if sw == dw && sh == dh {
        return src.to_vec();
    }
    if sw == 0 || sh == 0 || dw == 0 || dh == 0 || src.len() != sw.saturating_mul(sh) {
        return vec![0; dw.saturating_mul(dh)];
    }
    if dw >= sw && dh >= sh {
        return resample_luma_bilinear(src, sw, sh, dw, dh);
    }
    let scale_x = sw as f32 / dw as f32;
    let scale_y = sh as f32 / dh as f32;
    let mut out = Vec::with_capacity(dw * dh);
    for dy in 0..dh {
        let y0_f = dy as f32 * scale_y;
        let y1_f = ((dy + 1) as f32 * scale_y).min(sh as f32);
        let y0 = y0_f.floor() as usize;
        let y1 = y1_f.ceil() as usize;
        for dx in 0..dw {
            let x0_f = dx as f32 * scale_x;
            let x1_f = ((dx + 1) as f32 * scale_x).min(sw as f32);
            let x0 = x0_f.floor() as usize;
            let x1 = x1_f.ceil() as usize;
            let mut sum = 0.0f32;
            let mut wsum = 0.0f32;
            for sy in y0..y1.min(sh) {
                let wy = ((sy + 1) as f32).min(y1_f) - (sy as f32).max(y0_f);
                if wy <= 0.0 {
                    continue;
                }
                let row = sy * sw;
                for sx in x0..x1.min(sw) {
                    let wx = ((sx + 1) as f32).min(x1_f) - (sx as f32).max(x0_f);
                    if wx <= 0.0 {
                        continue;
                    }
                    let w = wx * wy;
                    sum += src[row + sx] as f32 * w;
                    wsum += w;
                }
            }
            let v = if wsum > 0.0 { sum / wsum } else { 0.0 };
            out.push(v.round().clamp(0.0, 255.0) as u8);
        }
    }
    out
}

fn eval_luma_patch_metrics_cover_edges(
    a: &[u8],
    b: &[u8],
    w: usize,
    h: usize,
    delta_mean: f32,
) -> (f32, f32) {
    if w < PATCH_BLOCK_SIZE
        || h < PATCH_BLOCK_SIZE
        || a.len() != w.saturating_mul(h)
        || b.len() != w.saturating_mul(h)
    {
        return (0.0, 0.0);
    }

    let eval_block = |bx0: usize, by0: usize| -> f32 {
        let mut sum_abs = 0.0f32;
        for py in 0..PATCH_BLOCK_SIZE {
            let row = (by0 + py) * w + bx0;
            for px in 0..PATCH_BLOCK_SIZE {
                let diff = ((a[row + px] as f32 - b[row + px] as f32) - delta_mean).abs();
                sum_abs += diff;
            }
        }
        (sum_abs / ((PATCH_BLOCK_SIZE * PATCH_BLOCK_SIZE) as f32 * 255.0)).clamp(0.0, 1.0)
    };

    let mut xs: Vec<usize> = (0..(w / PATCH_BLOCK_SIZE))
        .map(|bx| bx * PATCH_BLOCK_SIZE)
        .collect();
    if w % PATCH_BLOCK_SIZE != 0 {
        xs.push(w - PATCH_BLOCK_SIZE);
    }
    let mut ys: Vec<usize> = (0..(h / PATCH_BLOCK_SIZE))
        .map(|by| by * PATCH_BLOCK_SIZE)
        .collect();
    if h % PATCH_BLOCK_SIZE != 0 {
        ys.push(h - PATCH_BLOCK_SIZE);
    }

    let mut max_mae = 0.0f32;
    for &by0 in &ys {
        for &bx0 in &xs {
            let mae = eval_block(bx0, by0);
            if mae > max_mae {
                max_mae = mae;
            }
        }
    }

    // Compute p98 across ALL w * h pixels (including right/bottom border strips)
    let mut hist = [0u32; 256];
    let total_px = a.len();
    for (&va, &vb) in a.iter().zip(b.iter()) {
        let diff = ((va as f32 - vb as f32) - delta_mean).abs();
        let bin = (diff.round() as i32).clamp(0, 255) as usize;
        hist[bin] += 1;
    }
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
    (max_mae, (p98_bin as f32 / 255.0).clamp(0.0, 1.0))
}

fn rgb16_max_patch_chroma_mae(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != 16 * 16 * 3 || b.len() != 16 * 16 * 3 {
        return 1.0;
    }
    let mut max_patch = 0.0f32;
    for by in 0..4usize {
        for bx in 0..4usize {
            let mut sum = 0.0f64;
            for py in 0..4usize {
                for px in 0..4usize {
                    let base = ((by * 4 + py) * 16 + (bx * 4 + px)) * 3;
                    let (ra, ga, ba) = (a[base], a[base + 1], a[base + 2]);
                    let (rb, gb, bb) = (b[base], b[base + 1], b[base + 2]);
                    let rg_d = ((ra - ga) - (rb - gb)).abs();
                    let gb_d = ((ga - ba) - (gb - bb)).abs();
                    let br_d = ((ba - ra) - (bb - rb)).abs();
                    sum += (rg_d + gb_d + br_d) as f64;
                }
            }
            let mae = (sum / (16.0 * 3.0)) as f32;
            if mae > max_patch {
                max_patch = mae;
            }
        }
    }
    max_patch
}

fn aspect_dims_for_max(aspect_ratio: f64, max_dim: usize) -> (usize, usize) {
    let ar = if aspect_ratio.is_finite() && aspect_ratio > 0.0 {
        aspect_ratio
    } else {
        1.0
    };
    if ar >= 1.0 {
        (max_dim, ((max_dim as f64 / ar).round() as usize).max(8))
    } else {
        (((max_dim as f64 * ar).round() as usize).max(8), max_dim)
    }
}

fn rotate_luma_u8(src: &[u8], w: usize, h: usize, angle_deg: u16) -> (Vec<u8>, usize, usize) {
    match angle_deg {
        90 => {
            let mut out = vec![0u8; w * h];
            for y in 0..h {
                for x in 0..w {
                    out[x * h + (h - 1 - y)] = src[y * w + x];
                }
            }
            (out, h, w)
        }
        180 => {
            let mut out = vec![0u8; w * h];
            for y in 0..h {
                for x in 0..w {
                    out[(h - 1 - y) * w + (w - 1 - x)] = src[y * w + x];
                }
            }
            (out, w, h)
        }
        270 => {
            let mut out = vec![0u8; w * h];
            for y in 0..h {
                for x in 0..w {
                    out[(w - 1 - x) * h + y] = src[y * w + x];
                }
            }
            (out, h, w)
        }
        _ => (src.to_vec(), w, h),
    }
}

fn rotate_rgb_16(src: &[f32], angle_deg: u16) -> Vec<f32> {
    let n = 16usize;
    let mut out = vec![0.0f32; n * n * 3];
    for y in 0..n {
        for x in 0..n {
            let (dx, dy) = match angle_deg {
                90 => (n - 1 - y, x),
                180 => (n - 1 - x, n - 1 - y),
                270 => (y, n - 1 - x),
                _ => (x, y),
            };
            let s = (y * n + x) * 3;
            let d = (dy * n + dx) * 3;
            out[d] = src[s];
            out[d + 1] = src[s + 1];
            out[d + 2] = src[s + 2];
        }
    }
    out
}

fn luma_pearson_corr(a: &[u8], b: &[u8]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let n = a.len() as f64;
    let mean_a: f64 = a.iter().map(|&v| v as f64).sum::<f64>() / n;
    let mean_b: f64 = b.iter().map(|&v| v as f64).sum::<f64>() / n;
    let mut num = 0.0f64;
    let mut da2 = 0.0f64;
    let mut db2 = 0.0f64;
    for (&va, &vb) in a.iter().zip(b.iter()) {
        let da = va as f64 - mean_a;
        let db = vb as f64 - mean_b;
        num += da * db;
        da2 += da * da;
        db2 += db * db;
    }
    let denom = (da2 * db2).sqrt();
    if denom < 1e-6 {
        0.0
    } else {
        (num / denom).clamp(-1.0, 1.0) as f32
    }
}

fn rgb_color_and_chroma_mae(a: &[f32], b: &[f32]) -> (f32, f32) {
    let pixel_count = a.len().min(b.len()) / 3;
    if pixel_count == 0 {
        return (1.0, 1.0);
    }
    let mut color_abs_sum = 0.0f64;
    let mut chroma_abs_sum = 0.0f64;
    for i in 0..pixel_count {
        let base = i * 3;
        let (ra, ga, ba) = (a[base], a[base + 1], a[base + 2]);
        let (rb, gb, bb) = (b[base], b[base + 1], b[base + 2]);
        color_abs_sum += ((ra - rb).abs() + (ga - gb).abs() + (ba - bb).abs()) as f64;
        let rg_diff = ((ra - ga) - (rb - gb)).abs();
        let gb_diff = ((ga - ba) - (gb - bb)).abs();
        let br_diff = ((ba - ra) - (bb - rb)).abs();
        chroma_abs_sum += (rg_diff + gb_diff + br_diff) as f64;
    }
    let denom = (pixel_count * 3) as f64;
    (
        (color_abs_sum / denom) as f32,
        (chroma_abs_sum / denom) as f32,
    )
}

fn verify_rotated_natural_photo_copy(a: &ImageSignature, b: &ImageSignature) -> bool {
    if !a.rgb_valid
        || !b.rgb_valid
        || a.luma_128.len() != a.patch_w.saturating_mul(a.patch_h)
        || b.luma_128.len() != b.patch_w.saturating_mul(b.patch_h)
        || a.rgb_raw.len() != 16 * 16 * 3
        || b.rgb_raw.len() != 16 * 16 * 3
    {
        return false;
    }
    let ar_a = a.aspect_ratio;
    let ar_b = b.aspect_ratio;
    for angle in [90u16, 180u16, 270u16] {
        let ar_ok = if angle == 180 {
            (ar_a - ar_b).abs() / ar_a.max(ar_b).max(1e-6) <= 0.05
        } else {
            (ar_a * ar_b - 1.0).abs() <= 0.05
        };
        if !ar_ok {
            continue;
        }
        let (rot_a, rw, rh) = rotate_luma_u8(&a.luma_128, a.patch_w, a.patch_h, angle);
        let common_w = rw.min(b.patch_w);
        let common_h = rh.min(b.patch_h);
        if common_w < PATCH_BLOCK_SIZE || common_h < PATCH_BLOCK_SIZE {
            continue;
        }
        let ra = resample_luma_area_or_bilinear(&rot_a, rw, rh, common_w, common_h);
        let rb =
            resample_luma_area_or_bilinear(&b.luma_128, b.patch_w, b.patch_h, common_w, common_h);
        let corr = luma_pearson_corr(&ra, &rb);
        if corr < 0.992 {
            continue;
        }
        let delta_mean = (a.luma_128_mean - b.luma_128_mean) * 255.0;
        let (pm, p98) = eval_luma_patch_metrics(&ra, &rb, common_w, common_h, delta_mean);
        if pm > 0.045 || p98 > 0.06 {
            continue;
        }
        let rot_rgb = rotate_rgb_16(&a.rgb_raw, angle);
        let (color_mae, chroma_mae) = rgb_color_and_chroma_mae(&rot_rgb, &b.rgb_raw);
        let max_patch_chroma = rgb16_max_patch_chroma_mae(&rot_rgb, &b.rgb_raw);
        if color_mae <= 0.045 && chroma_mae <= 0.035 && max_patch_chroma <= 0.08 {
            return true;
        }
    }
    false
}

fn sample_rgb16_bilinear(rgb: &[f32], u: f32, v: f32) -> (f32, f32, f32) {
    let fx = (u * 15.0).clamp(0.0, 15.0);
    let fy = (v * 15.0).clamp(0.0, 15.0);
    let x0 = fx.floor() as usize;
    let y0 = fy.floor() as usize;
    let x1 = (x0 + 1).min(15);
    let y1 = (y0 + 1).min(15);
    let wx = fx - x0 as f32;
    let wy = fy - y0 as f32;
    let at = |x: usize, y: usize, c: usize| rgb[(y * 16 + x) * 3 + c];
    let lerp_c = |c: usize| {
        let top = at(x0, y0, c) + (at(x1, y0, c) - at(x0, y0, c)) * wx;
        let bot = at(x0, y1, c) + (at(x1, y1, c) - at(x0, y1, c)) * wx;
        top + (bot - top) * wy
    };
    (lerp_c(0), lerp_c(1), lerp_c(2))
}

fn roi_ncc_and_mae(
    big: &[u8],
    big_w: usize,
    ox: usize,
    oy: usize,
    tmpl: &[u8],
    tw: usize,
    th: usize,
    tmpl_mean: f64,
    tmpl_norm: f64,
) -> (f32, f32) {
    let n = (tw * th) as f64;
    let mut sum_p = 0.0f64;
    for y in 0..th {
        let row = (oy + y) * big_w + ox;
        for x in 0..tw {
            sum_p += big[row + x] as f64;
        }
    }
    let mean_p = sum_p / n;
    let mut num = 0.0f64;
    let mut norm_p2 = 0.0f64;
    let mut abs_sum = 0.0f64;
    for y in 0..th {
        let brow = (oy + y) * big_w + ox;
        let trow = y * tw;
        for x in 0..tw {
            let dp = big[brow + x] as f64 - mean_p;
            let dt = tmpl[trow + x] as f64 - tmpl_mean;
            num += dp * dt;
            norm_p2 += dp * dp;
            abs_sum += (dp - dt).abs();
        }
    }
    let denom = tmpl_norm * norm_p2.sqrt();
    if denom < 1e-6 {
        return (0.0, 1.0);
    }
    (
        (num / denom).clamp(-1.0, 1.0) as f32,
        (abs_sum / (n * 255.0)).clamp(0.0, 1.0) as f32,
    )
}

/// Strictly checks whether `loser` is a cropped / border-trimmed sub-region INSIDE `winner`
/// (never the reverse, so the uncropped winner is always preserved).
fn verify_cropped_natural_photo_copy(winner: &ImageSignature, loser: &ImageSignature) -> bool {
    if !winner.rgb_valid
        || !loser.rgb_valid
        || winner.luma_128.len() != winner.patch_w.saturating_mul(winner.patch_h)
        || loser.luma_128.len() != loser.patch_w.saturating_mul(loser.patch_h)
        || winner.rgb_raw.len() != 16 * 16 * 3
        || loser.rgb_raw.len() != 16 * 16 * 3
    {
        return false;
    }

    let ar_diff_rel = (winner.aspect_ratio - loser.aspect_ratio).abs()
        / winner.aspect_ratio.max(loser.aspect_ratio).max(1e-6);

    let (wh, hh) = aspect_dims_for_max(winner.aspect_ratio, 96);
    let (lh, lhh) = aspect_dims_for_max(loser.aspect_ratio, 96);
    let w_hi =
        resample_luma_area_or_bilinear(&winner.luma_128, winner.patch_w, winner.patch_h, wh, hh);
    let l_hi =
        resample_luma_area_or_bilinear(&loser.luma_128, loser.patch_w, loser.patch_h, lh, lhh);

    let same_ar_baseline: Option<(f32, f32)> = if ar_diff_rel <= 0.015 {
        let base_l = if lh == wh && lhh == hh {
            std::borrow::Cow::Borrowed(l_hi.as_slice())
        } else {
            std::borrow::Cow::Owned(resample_luma_area_or_bilinear(&l_hi, lh, lhh, wh, hh))
        };
        let n_base = (wh * hh) as f64;
        let w_mean = w_hi.iter().map(|&v| v as f64).sum::<f64>() / n_base;
        let l_mean = base_l.iter().map(|&v| v as f64).sum::<f64>() / n_base;
        let dm = (w_mean - l_mean) as f32;
        let orig_mae = w_hi
            .iter()
            .zip(base_l.iter())
            .map(|(&va, &vb)| ((va as f32 - vb as f32) - dm).abs())
            .sum::<f32>()
            / (n_base as f32 * 255.0);
        // Same-aspect images that already agree to <= 1.5% globally at 0-shift are not a
        // 5–25% border crop (they are a 1px shift or localized edit).
        if orig_mae <= 0.015 {
            return false;
        }
        let (orig_pm, _) = eval_luma_patch_metrics_cover_edges(&w_hi, &base_l, wh, hh, dm);
        Some((orig_mae, orig_pm))
    } else {
        None
    };

    let (wc, hc) = aspect_dims_for_max(winner.aspect_ratio, 48);
    let (lc, lhc) = aspect_dims_for_max(loser.aspect_ratio, 48);
    let w_coarse =
        resample_luma_area_or_bilinear(&winner.luma_128, winner.patch_w, winner.patch_h, wc, hc);
    let l_coarse =
        resample_luma_area_or_bilinear(&loser.luma_128, loser.patch_w, loser.patch_h, lc, lhc);

    let base_scale = (wc as f32 / lc as f32).min(hc as f32 / lhc as f32);
    let max_area_ratio = if ar_diff_rel > 0.015 { 0.99 } else { 0.97 };

    let mut best_coarse: Option<(f32, usize, usize, usize, usize, f32)> = None;
    for &mult in &[1.0f32, 0.95, 0.90, 0.85, 0.80, 0.75] {
        if mult == 1.0 && ar_diff_rel <= 0.015 {
            continue;
        }
        let sc = base_scale * mult;
        let tw = (lc as f32 * sc).round().clamp(8.0, wc as f32) as usize;
        let th = (lhc as f32 * sc).round().clamp(8.0, hc as f32) as usize;
        let area_ratio = (tw * th) as f32 / (wc * hc) as f32;
        if !(0.45..=max_area_ratio).contains(&area_ratio) {
            continue;
        }
        let tmpl = resample_luma_area_or_bilinear(&l_coarse, lc, lhc, tw, th);
        let n = (tw * th) as f64;
        let tmean = tmpl.iter().map(|&v| v as f64).sum::<f64>() / n;
        let tnorm = tmpl
            .iter()
            .map(|&v| {
                let d = v as f64 - tmean;
                d * d
            })
            .sum::<f64>()
            .sqrt();
        if tnorm < 1e-6 {
            continue;
        }
        let max_ox = wc - tw;
        let max_oy = hc - th;
        let step_x = (max_ox / 12).max(1);
        let step_y = (max_oy / 12).max(1);
        let mut oy = 0usize;
        loop {
            let mut ox = 0usize;
            loop {
                let (ncc, _) = roi_ncc_and_mae(&w_coarse, wc, ox, oy, &tmpl, tw, th, tmean, tnorm);
                if best_coarse.is_none_or(|b| ncc > b.0) {
                    best_coarse = Some((ncc, ox, oy, tw, th, mult));
                }
                if ox >= max_ox {
                    break;
                }
                ox = (ox + step_x).min(max_ox);
            }
            if oy >= max_oy {
                break;
            }
            oy = (oy + step_y).min(max_oy);
        }
    }

    let Some((coarse_ncc, c_ox, c_oy, _c_tw, _c_th, best_mult)) = best_coarse else {
        return false;
    };
    if coarse_ncc < 0.975 {
        return false;
    }

    // Refine on 96-scale aspect-preserving grids in a ±3px window at step=1
    let hi_base_scale = (wh as f32 / lh as f32).min(hh as f32 / lhh as f32);
    let tw = (lh as f32 * hi_base_scale * best_mult)
        .round()
        .clamp(PATCH_BLOCK_SIZE as f32, wh as f32) as usize;
    let th = (lhh as f32 * hi_base_scale * best_mult)
        .round()
        .clamp(PATCH_BLOCK_SIZE as f32, hh as f32) as usize;
    let tmpl = resample_luma_area_or_bilinear(&l_hi, lh, lhh, tw, th);
    let n = (tw * th) as f64;
    let tmean = tmpl.iter().map(|&v| v as f64).sum::<f64>() / n;
    let tnorm = tmpl
        .iter()
        .map(|&v| {
            let d = v as f64 - tmean;
            d * d
        })
        .sum::<f64>()
        .sqrt();
    if tnorm < 1e-6 {
        return false;
    }

    let est_ox = (c_ox as f32 * wh as f32 / wc as f32).round() as usize;
    let est_oy = (c_oy as f32 * hh as f32 / hc as f32).round() as usize;
    let max_ox = wh - tw;
    let max_oy = hh - th;
    let x_start = est_ox.saturating_sub(3).min(max_ox);
    let x_end = (est_ox + 3).min(max_ox);
    let y_start = est_oy.saturating_sub(3).min(max_oy);
    let y_end = (est_oy + 3).min(max_oy);

    let mut best_ref: Option<(f32, f32, usize, usize)> = None;
    for oy in y_start..=y_end {
        for ox in x_start..=x_end {
            let (ncc, mae) = roi_ncc_and_mae(&w_hi, wh, ox, oy, &tmpl, tw, th, tmean, tnorm);
            if best_ref.is_none_or(|b| ncc > b.0) {
                best_ref = Some((ncc, mae, ox, oy));
            }
        }
    }

    let Some((roi_ncc, roi_mae, best_ox, best_oy)) = best_ref else {
        return false;
    };
    if roi_ncc < 0.992 || roi_mae > 0.025 {
        return false;
    }

    let mut roi_buf = Vec::with_capacity(tw * th);
    let mut roi_sum = 0u64;
    for y in 0..th {
        let row = (best_oy + y) * wh + best_ox;
        for x in 0..tw {
            let v = w_hi[row + x];
            roi_buf.push(v);
            roi_sum += v as u64;
        }
    }
    let roi_mean = roi_sum as f64 / n;
    let roi_var = roi_buf
        .iter()
        .map(|&v| {
            let d = v as f64 - roi_mean;
            d * d
        })
        .sum::<f64>()
        / n;
    let roi_std = roi_var.sqrt();
    let tmpl_std = ((tnorm * tnorm) / n).sqrt();
    if tmpl_std < 1e-6 {
        return false;
    }
    let std_ratio = roi_std / tmpl_std;
    if !(0.90..=1.11).contains(&std_ratio) {
        return false;
    }
    let delta_mean = (roi_mean - tmean) as f32;
    let (roi_pm, roi_p98) =
        eval_luma_patch_metrics_cover_edges(&roi_buf, &tmpl, tw, th, delta_mean);
    if roi_pm > 0.06 || roi_p98 > 0.07 {
        return false;
    }
    if let Some((orig_mae, orig_pm)) = same_ar_baseline {
        if roi_mae > orig_mae * 0.6 || roi_pm > orig_pm * 0.5 {
            return false;
        }
    }

    // Check coarse 16x16 RGB color/chroma consistency (including 4x4 local-patch chroma)
    let u0 = best_ox as f32 / wh as f32;
    let u1 = (best_ox + tw) as f32 / wh as f32;
    let v0 = best_oy as f32 / hh as f32;
    let v1 = (best_oy + th) as f32 / hh as f32;
    let mut roi_rgb = Vec::with_capacity(16 * 16 * 3);
    for y in 0..16usize {
        let vf = v0 + (v1 - v0) * (y as f32 / 15.0);
        for x in 0..16usize {
            let uf = u0 + (u1 - u0) * (x as f32 / 15.0);
            let (ra, ga, ba) = sample_rgb16_bilinear(&winner.rgb_raw, uf, vf);
            roi_rgb.push(ra);
            roi_rgb.push(ga);
            roi_rgb.push(ba);
        }
    }
    let (roi_color_mae, roi_chroma_mae) = rgb_color_and_chroma_mae(&roi_rgb, &loser.rgb_raw);
    let roi_max_patch_chroma = rgb16_max_patch_chroma_mae(&roi_rgb, &loser.rgb_raw);
    roi_color_mae <= 0.05 && roi_chroma_mae <= 0.04 && roi_max_patch_chroma <= 0.08
}

/// Principled duplicate-pair verifier (Policy v6) that enforces strict 0-shift protection on
/// `GraphicOrDocument` assets while allowing calibrated color-profile conversions, uniform
/// recompression ringing, and `NaturalPhoto`-only rotation / crop-trim / near-dim resize registration.
pub fn verify_duplicate_pair_advanced(
    winner: &ImageSignature,
    loser: &ImageSignature,
    ctx: DuplicatePairContext,
) -> std::result::Result<(VisualSimilarity, Option<&'static str>), (VisualSimilarity, String)> {
    let res = verify_visual_duplicate_pair(winner, loser);
    let Err((sim, reason)) = res else {
        return Ok((res.unwrap(), None));
    };

    // 1. Low-variance / solid identical copy paths
    if sim.low_variance_warning {
        let base_ok = sim.aspect_ratio_diff <= 0.01
            && sim.color_mae <= 0.005
            && sim.chroma_mae <= 0.005
            && sim.max_patch_chroma_mae <= 0.02
            && sim.max_patch_mae <= 0.01
            && sim.p98_luma_diff <= 0.01;
        if ctx.same_unique_stem && sim.dhash_distance == 0 && base_ok {
            return Ok((sim, Some("동일 파일명 저대비 사본")));
        }
        if ctx.same_subsec_exif_and_dims
            && base_ok
            && (sim.dhash_distance <= 6
                || (sim.dhash_distance <= 10
                    && sim.max_patch_mae <= 0.005
                    && sim.p98_luma_diff <= 0.005))
        {
            return Ok((sim, Some("동일 촬영시각 저대비 사본")));
        }
        if ctx.same_sec_exif_and_dims
            && sim.dhash_distance == 0
            && sim.aspect_ratio_diff <= 0.01
            && sim.color_mae <= 0.002
            && sim.chroma_mae <= 0.002
            && sim.max_patch_chroma_mae <= 0.01
            && sim.max_patch_mae <= 0.005
            && sim.p98_luma_diff <= 0.005
        {
            return Ok((sim, Some("동일 촬영시각 저대비 사본")));
        }
        return Err((sim, reason));
    }

    // 2. Same-unique-stem paths (Display P3<->sRGB, HEIC gamma, flat-gradient jitter, ±1px shift, line-art ringing)
    if ctx.same_unique_stem {
        if sim.dhash_distance == 0
            && sim.aspect_ratio_diff <= 0.01
            && sim.max_patch_mae <= 0.035
            && sim.p98_luma_diff <= 0.035
            && sim.color_mae <= 0.08
            && sim.chroma_mae <= 0.14
            && sim.max_patch_chroma_mae <= sim.chroma_mae * 2.5 + 0.03
            && sim.rgb_correlation >= 0.97
        {
            return Ok((sim, Some("색공간 변환 사본")));
        }

        let max_color_mae = if sim.rgb_correlation >= 0.998
            && sim.dhash_distance == 0
            && sim.chroma_mae <= 0.01
            && sim.max_patch_chroma_mae <= 0.03
        {
            0.045
        } else {
            SAFE_MAX_COLOR_MAE
        };
        let common_ok = sim.aspect_ratio_diff <= 0.01
            && sim.color_mae <= max_color_mae
            && sim.chroma_mae <= 0.025
            && sim.max_patch_chroma_mae <= 0.06;

        if common_ok {
            if (sim.rgb_correlation >= 0.999
                || (sim.dhash_distance <= 6
                    && sim.rgb_correlation >= 0.995
                    && sim.max_patch_chroma_mae <= 0.01))
                && sim.max_patch_mae <= 0.01
                && sim.p98_luma_diff <= 0.01
                && sim.chroma_mae <= 0.005
            {
                return Ok((sim, Some("동일 파일명 평탄 그라디언트 사본")));
            }
            if sim.dhash_distance <= 1 && sim.rgb_correlation >= 0.994 {
                let (shifted_pm, shifted_p98) = compute_min_shifted_patch_metrics(winner, loser, 1);
                let (max_pm, max_p98) = if sim.rgb_correlation >= 0.998 && sim.dhash_distance == 0 {
                    (0.18, 0.22)
                } else {
                    (0.12, 0.14)
                };
                if (shifted_pm <= SAFE_MAX_PATCH_MAE && shifted_p98 <= SAFE_MAX_P98_LUMA_DIFF)
                    || (shifted_pm <= max_pm
                        && shifted_p98 <= max_p98
                        && shifted_pm <= shifted_p98 * 2.5 + 0.02)
                {
                    return Ok((sim, Some("동일 파일명 재압축·미세 정렬 사본")));
                }
                if sim.dhash_distance == 0
                    && sim.chroma_mae <= 0.005
                    && sim.max_patch_chroma_mae <= 0.01
                    && shifted_pm <= 0.40
                    && shifted_p98 <= 0.42
                    && shifted_pm <= shifted_p98 * 1.15 + 0.01
                {
                    return Ok((sim, Some("동일 파일명 라인아트 균일 링잉 사본")));
                }
                if sim.dhash_distance == 0
                    && sim.chroma_mae <= 0.006
                    && shifted_pm <= 0.18
                    && shifted_p98 <= 0.22
                    && shifted_pm <= shifted_p98 * 2.6 + 0.02
                {
                    return Ok((sim, Some("동일 파일명 저해상도 경계 크롭 사본")));
                }
            }
        }
    }

    // 2.5. NaturalPhoto-only same-second capture with 1–2px backup resize difference
    if ctx.same_sec_capture_and_near_dims
        && ctx.domain_a == ContentDomain::NaturalPhoto
        && ctx.domain_b == ContentDomain::NaturalPhoto
        && sim.dhash_distance == 0
        && sim.rgb_correlation >= 0.999
        && sim.aspect_ratio_diff <= 0.01
        && sim.color_mae <= SAFE_MAX_COLOR_MAE
        && sim.chroma_mae <= 0.005
        && sim.max_patch_chroma_mae <= 0.015
    {
        let (shifted_pm, shifted_p98) = compute_min_shifted_patch_metrics(winner, loser, 1);
        if (shifted_pm <= SAFE_MAX_PATCH_MAE && shifted_p98 <= SAFE_MAX_P98_LUMA_DIFF)
            || (shifted_pm <= 0.10 && shifted_p98 <= 0.10 && shifted_pm <= shifted_p98 * 1.5 + 0.01)
        {
            return Ok((sim, Some("동일 시각 미세 리사이즈 사본")));
        }
    }

    // 3. Distinct-filename uniform downscale ringing (blocks localized gifticon barcode edits via pm <= p98 * 1.2)
    if sim.rgb_correlation >= 0.9995
        && sim.dhash_distance == 0
        && sim.aspect_ratio_diff <= 0.01
        && sim.color_mae <= SAFE_MAX_COLOR_MAE
        && sim.chroma_mae <= 0.02
        && sim.max_patch_chroma_mae <= 0.05
        && sim.max_patch_mae <= 0.05
        && sim.max_patch_mae <= sim.p98_luma_diff * 1.2
    {
        return Ok((sim, Some("균일 재압축 사본")));
    }

    // 4. NaturalPhoto-only geometric registration (rotation and uncropped-winner crop/trim)
    if ctx.domain_a == ContentDomain::NaturalPhoto && ctx.domain_b == ContentDomain::NaturalPhoto {
        if verify_rotated_natural_photo_copy(winner, loser) {
            return Ok((sim, Some("회전 사본")));
        }
        if verify_cropped_natural_photo_copy(winner, loser) {
            return Ok((sim, Some("크롭·테두리 잘림 사본")));
        }
    }

    Err((sim, reason))
}

/// Detects a pair (with at least one `NaturalPhoto` asset) whose overall scene/background matches
/// almost identically while 1–3 localized regions were edited, obscured, or painted over
/// (mosaic/sticker/blur/highlighter/serial masking). Intentionally keeps these pairs in manual
/// review (`HeldBack`/`PartialHold`, never auto-merged or stacked).
pub fn detect_partial_edit_pair(
    a: &ImageSignature,
    b: &ImageSignature,
    domain_a: ContentDomain,
    domain_b: ContentDomain,
) -> Option<String> {
    if domain_a != ContentDomain::NaturalPhoto && domain_b != ContentDomain::NaturalPhoto {
        return None;
    }
    let sim = compare_signatures(a, b);
    if sim.low_variance_warning
        || sim.aspect_ratio_diff > 0.01
        || sim.dhash_distance > 12
        || sim.rgb_correlation < 0.75
    {
        return None;
    }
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
        return None;
    }

    let common_w = a.patch_w.min(b.patch_w);
    let common_h = a.patch_h.min(b.patch_h);
    let grid_a = if a.patch_w == common_w && a.patch_h == common_h {
        std::borrow::Cow::Borrowed(a.luma_128.as_slice())
    } else {
        std::borrow::Cow::Owned(box_downsample_luma(
            &a.luma_128,
            a.patch_w,
            a.patch_h,
            common_w,
            common_h,
        ))
    };
    let grid_b = if b.patch_w == common_w && b.patch_h == common_h {
        std::borrow::Cow::Borrowed(b.luma_128.as_slice())
    } else {
        std::borrow::Cow::Owned(box_downsample_luma(
            &b.luma_128,
            b.patch_w,
            b.patch_h,
            common_w,
            common_h,
        ))
    };

    // Robust median luma shift (50% breakdown point) via O(N) 511-bin histogram so medium/large
    // localized masks (2.5%–22%) never pull the global offset off the matching background.
    let total_px = grid_a.len();
    let mut hist = [0usize; 511];
    for (&va, &vb) in grid_a.iter().zip(grid_b.iter()) {
        let idx = (va as i16 - vb as i16 + 255) as usize;
        hist[idx] += 1;
    }
    let target_rank = total_px / 2;
    let mut cum = 0usize;
    let mut delta_median = 0.0f32;
    for (idx, &cnt) in hist.iter().enumerate() {
        cum += cnt;
        if cum > target_rank {
            delta_median = (idx as i16 - 255) as f32;
            break;
        }
    }
    let mut matching_px = 0usize;
    let mut exact_bg_px = 0usize;
    let mut edited_px = 0usize;
    for (&va, &vb) in grid_a.iter().zip(grid_b.iter()) {
        let d = (((va as f32 - vb as f32) - delta_median).abs()) / 255.0;
        if d <= 0.03 {
            matching_px += 1;
        }
        if d <= 0.015 {
            exact_bg_px += 1;
        }
        if d > 0.06 {
            edited_px += 1;
        }
    }
    let matching_px_ratio = matching_px as f32 / total_px as f32;
    let exact_bg_ratio = exact_bg_px as f32 / total_px as f32;
    let edited_px_ratio = edited_px as f32 / total_px as f32;
    let unedited_px = total_px.saturating_sub(edited_px).max(1);
    let bg_matching_ratio = matching_px as f32 / unedited_px as f32;
    let bg_exact_ratio = exact_bg_px as f32 / unedited_px as f32;

    // 8x8 block connected components (4-neighbor BFS)
    let gx = common_w / PATCH_BLOCK_SIZE;
    let gy = common_h / PATCH_BLOCK_SIZE;
    let total_blocks = gx * gy;
    let mut diff_mask = vec![false; total_blocks];
    let mut total_diff_blocks = 0usize;
    for by in 0..gy {
        for bx in 0..gx {
            let mut sum_abs = 0.0f32;
            for py in 0..PATCH_BLOCK_SIZE {
                let row = (by * PATCH_BLOCK_SIZE + py) * common_w + bx * PATCH_BLOCK_SIZE;
                for px in 0..PATCH_BLOCK_SIZE {
                    let va = grid_a[row + px] as f32;
                    let vb = grid_b[row + px] as f32;
                    sum_abs += ((va - vb) - delta_median).abs();
                }
            }
            let mae = sum_abs / ((PATCH_BLOCK_SIZE * PATCH_BLOCK_SIZE) as f32 * 255.0);
            if mae >= 0.04 {
                diff_mask[by * gx + bx] = true;
                total_diff_blocks += 1;
            }
        }
    }

    if total_diff_blocks > 0 {
        let mut visited = vec![false; total_blocks];
        let mut comp_sizes: Vec<usize> = Vec::new();
        let mut queue: Vec<(usize, usize)> = Vec::new();
        for sy in 0..gy {
            for sx in 0..gx {
                let start = sy * gx + sx;
                if !diff_mask[start] || visited[start] {
                    continue;
                }
                visited[start] = true;
                queue.clear();
                queue.push((sx, sy));
                let mut size = 0usize;
                let mut head = 0usize;
                while head < queue.len() {
                    let (cx, cy) = queue[head];
                    head += 1;
                    size += 1;
                    let neighbors = [
                        (cx.wrapping_sub(1), cy),
                        (cx + 1, cy),
                        (cx, cy.wrapping_sub(1)),
                        (cx, cy + 1),
                    ];
                    for (nx, ny) in neighbors {
                        if nx < gx && ny < gy {
                            let ni = ny * gx + nx;
                            if diff_mask[ni] && !visited[ni] {
                                visited[ni] = true;
                                queue.push((nx, ny));
                            }
                        }
                    }
                }
                comp_sizes.push(size);
            }
        }
        comp_sizes.sort_unstable_by(|x, y| y.cmp(x));
        let comp_count = comp_sizes.len();
        let top2: usize = comp_sizes.iter().take(2).sum();
        let top2_share = top2 as f32 / total_diff_blocks as f32;
        let diff_block_ratio = total_diff_blocks as f32 / total_blocks.max(1) as f32;

        if matching_px_ratio >= 0.76
            && bg_matching_ratio >= 0.95
            && bg_exact_ratio >= 0.94
            && (0.002..=0.22).contains(&edited_px_ratio)
            && (1..=3).contains(&comp_count)
            && top2_share >= 0.85
            && diff_block_ratio <= 0.30
        {
            return Some(format!(
                "부분 편집·가림 의심 (배경 {:.1}% 일치 · 국소 변경 {}개 영역, {:.1}%)",
                matching_px_ratio * 100.0,
                comp_count,
                edited_px_ratio * 100.0
            ));
        }
        if matching_px_ratio >= 0.97
            && exact_bg_ratio >= 0.95
            && sim.p98_luma_diff <= 0.015
            && sim.max_patch_mae >= 0.04
            && (1..=3).contains(&comp_count)
            && diff_block_ratio <= 0.08
        {
            return Some(format!(
                "부분 편집·가림 의심 (배경 {:.1}% 일치 · 국소 마스킹 {}개 영역, 최대패치 {:.1}%)",
                matching_px_ratio * 100.0,
                comp_count,
                sim.max_patch_mae * 100.0
            ));
        }
    }

    if matching_px_ratio >= 0.90
        && bg_exact_ratio >= 0.92
        && sim.chroma_mae <= 0.03
        && sim.max_patch_chroma_mae >= 0.10
    {
        return Some(format!(
            "부분 색상 편집·마킹 의심 (배경 {:.1}% 일치 · 국소 색차 {:.2})",
            matching_px_ratio * 100.0,
            sim.max_patch_chroma_mae
        ));
    }

    None
}

/// Ultra-strict pixel-identity verifier used ONLY on 2nd-pass high-resolution (`size=preview`)
/// signatures to safely override a metadata-only burst warning (e.g. messenger re-saves with
/// sequential filenames, app re-exports minutes later, or camera EXIF timestamp drift on the
/// exact same photograph). Any subtle handheld shake, blink, or pose shift exceeds these limits.
pub fn verify_ultra_strict_burst_override(
    sim: &VisualSimilarity,
) -> std::result::Result<(), String> {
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
            if abs_diff > VIDEO_MAX_DURATION_ABS_DIFF_SECS && rel_diff > VIDEO_MAX_DURATION_REL_DIFF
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

/// Strict video duration parity check used by Smart Merge to close short-clip relative-gap
/// holes (e.g. 2.95s vs 2.32s = 21.5% diff) and long-clip truncation holes (3600s vs 3565s)
/// while still tolerating AAC priming padding (<= 0.25s) and normal rounding (<= 2.0s AND <= 5%).
pub fn is_strict_video_duration_compatible(dw: f64, dl: f64) -> bool {
    if !dw.is_finite() || !dl.is_finite() || dw <= 0.0 || dl <= 0.0 {
        return false;
    }
    let abs_diff = (dw - dl).abs();
    let rel_diff = abs_diff / dw.max(dl).max(1e-6);
    abs_diff <= VIDEO_STRICT_ROUNDING_SECS
        || (abs_diff <= VIDEO_MAX_DURATION_ABS_DIFF_SECS && rel_diff <= VIDEO_MAX_DURATION_REL_DIFF)
}

pub fn is_aspect_ratio_compatible(a: &ImageSignature, b: &ImageSignature) -> bool {
    let max_ar = a.aspect_ratio.max(b.aspect_ratio).max(1e-9);
    let diff = ((a.aspect_ratio - b.aspect_ratio).abs() / max_ar).clamp(0.0, 1.0);
    diff <= SAFE_MAX_ASPECT_RATIO_DIFF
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
    fn test_uniform_exposure_shift_is_rejected_by_brightness_guard() {
        // Exposure-bracketed / brightness-edited frame: identical structure, +12 luma on every channel.
        let base = make_colorful_pattern(320, 240);
        let brighter = shift_channels(&base, 12, 12, 12);
        let hi_a = decode_high_res_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let hi_b =
            decode_high_res_image_signature(&encode_rgb(&brighter, ImageFormat::Png)).unwrap();

        let (sim, err) = verify_visual_duplicate_pair(&hi_a, &hi_b)
            .expect_err("uniform exposure shift must not be treated as an identical duplicate");
        assert!(
            err.contains("밝기·노출 차이"),
            "reason={} sim={:?}",
            err,
            sim
        );
    }

    #[test]
    fn test_white_balance_shift_is_rejected_by_chroma_guard() {
        // Warm white-balance / filter edit: R +10, B -10 (brightness change stays small).
        let base = make_colorful_pattern(320, 240);
        let warmer = shift_channels(&base, 10, 0, -10);
        let hi_a = decode_high_res_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let hi_b = decode_high_res_image_signature(&encode_rgb(&warmer, ImageFormat::Png)).unwrap();

        let (sim, err) = verify_visual_duplicate_pair(&hi_a, &hi_b)
            .expect_err("white-balance shifted copy must not be treated as an identical duplicate");
        assert!(
            err.contains("색상·채도 차이"),
            "reason={} sim={:?}",
            err,
            sim
        );
    }

    #[test]
    fn test_minor_tone_drift_from_reencode_still_passes() {
        // Small tone drift typical of re-encoding / colour-management rounding must keep passing.
        let base = make_colorful_pattern(320, 240);
        let drifted = shift_channels(&base, 4, 2, 1);
        let hi_a = decode_high_res_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let hi_b =
            decode_high_res_image_signature(&encode_rgb(&drifted, ImageFormat::Jpeg)).unwrap();

        verify_visual_duplicate_pair(&hi_a, &hi_b)
            .expect("minor tone drift on a re-encoded copy must still pass");
    }

    #[test]
    fn test_burst_metadata_detects_same_second_filename_counters() {
        // Same-second camera timestamp with trailing burst counter (`_001` / `_002`)
        let res = detect_burst_metadata_mismatch(
            "20231007_130359_001.jpg",
            None,
            "20231007_130359_002.jpg",
            None,
        );
        assert!(
            res.as_deref().unwrap_or("").contains("연번 파일명"),
            "got {:?}",
            res
        );

        // 1-digit trailing counter (`_1` / `_2`) is ignored by `split_trailing_counter`
        assert!(detect_burst_metadata_mismatch(
            "20231007_130359_1.jpg",
            None,
            "20231007_130359_2.jpg",
            None,
        )
        .is_none());

        // Copy suffix `(1)` is stripped before comparison -> identical stems -> no signal
        assert!(detect_burst_metadata_mismatch(
            "20231007_130359_001(1).jpg",
            None,
            "20231007_130359_001.jpg",
            None,
        )
        .is_none());

        // Mismatched prefix (`20231007_130359` vs `20231007_130359_001`) -> no signal
        assert!(detect_burst_metadata_mismatch(
            "20231007_130359.jpg",
            None,
            "20231007_130359_001.jpg",
            None,
        )
        .is_none());
    }

    #[test]
    fn test_burst_metadata_detects_sub_second_exif_delta_when_both_have_subsec() {
        // Both EXIF timestamps carry sub-second precision and differ by 0.4s -> burst signal
        let res = detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.120Z"),
            true,
            "holiday_b.jpg",
            Some("2025-05-01T10:00:00.520Z"),
            true,
        );
        assert!(
            res.as_deref().unwrap_or("").contains("촬영시각"),
            "got {:?}",
            res
        );

        // Sub-second boundary: 99ms -> None, 100ms -> Some("촬영시각 0.10초 차이")
        assert!(detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.100Z"),
            true,
            "holiday_b.jpg",
            Some("2025-05-01T10:00:00.199Z"),
            true,
        )
        .is_none());
        let edge_100ms = detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.100Z"),
            true,
            "holiday_b.jpg",
            Some("2025-05-01T10:00:00.200Z"),
            true,
        );
        assert!(
            edge_100ms
                .as_deref()
                .unwrap_or("")
                .contains("촬영시각 0.10초 차이"),
            "got {:?}",
            edge_100ms
        );

        // Exact integer-second delta when both carry sub-second precision keeps integer formatting
        let exact_1s = detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.250Z"),
            true,
            "holiday_b.jpg",
            Some("2025-05-01T10:00:01.250Z"),
            true,
        );
        assert!(
            exact_1s
                .as_deref()
                .unwrap_or("")
                .contains("촬영시각 1초 차이"),
            "got {:?}",
            exact_1s
        );

        // Same unique camera stem skips sub-second EXIF delta
        assert!(detect_burst_metadata_mismatch_with_exif(
            "IMG_6369.heic",
            Some("2025-05-01T10:00:00.120Z"),
            true,
            "IMG_6369.jpg",
            Some("2025-05-01T10:00:00.520Z"),
            true,
        )
        .is_none());

        // One side lost sub-second precision (.000) -> keep the 2s tolerance (no signal)
        assert!(detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.367Z"),
            true,
            "holiday_copy.jpg",
            Some("2025-05-01T10:00:00.000Z"),
            true,
        )
        .is_none());

        // Identical sub-second timestamps on differently named copies -> no signal
        assert!(detect_burst_metadata_mismatch_with_exif(
            "holiday_a.jpg",
            Some("2025-05-01T10:00:00.367Z"),
            true,
            "holiday_export.jpg",
            Some("2025-05-01T10:00:00.367Z"),
            true,
        )
        .is_none());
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
        let ok =
            verify_visual_duplicate_video_pair(Some(&sig_a), Some(&sig_b), Some(60.0), Some(59.5));
        assert!(ok.is_ok());

        // 5. Strict duration parity helper for Smart Merge Policy v9
        assert!(is_strict_video_duration_compatible(211.33, 211.394));
        assert!(is_strict_video_duration_compatible(1.136, 1.207));
        assert!(is_strict_video_duration_compatible(60.0, 59.5));
        assert!(!is_strict_video_duration_compatible(2.952, 2.318));
        assert!(!is_strict_video_duration_compatible(10.913, 9.845));
        assert!(!is_strict_video_duration_compatible(3600.0, 3565.0));
        assert!(!is_strict_video_duration_compatible(0.0, 1.0));
        assert!(!is_strict_video_duration_compatible(-1.0, 1.0));
        assert!(!is_strict_video_duration_compatible(f64::NAN, 10.0));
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
    fn test_evaluate_burst_sequence_candidate_accepts_continuous_burst_and_rejects_copies_or_non_bursts(
    ) {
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

        // 4. Cropped/aspect-ratio-changed photo is accepted for non-screenshot camera pairs,
        //    while screenshots keep the strict aspect-ratio gate.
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
            evaluate_burst_sequence_candidate(&frames_crop, &HashMap::new()).is_some(),
            "non-screenshot camera ratio change should be accepted under relaxed photo gate"
        );
        let frames_ss_crop = vec![
            BurstFrameInput {
                asset_id: "ss-crop-1",
                file_name: "Screenshot_20250501-100000.png",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ss-crop-2",
                file_name: "Screenshot_20250501-100002.png",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_crop,
            },
        ];
        assert!(
            evaluate_burst_sequence_candidate(&frames_ss_crop, &HashMap::new()).is_none(),
            "screenshot aspect-ratio mismatch must stay rejected under strict gate"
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
        // ...but the same 2-minute retake qualifies for the separate similar-scene tier.
        let (kind, reason) =
            evaluate_stack_sequence_candidate(&frames_far_apart, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene);
        assert!(reason.contains("유사 장면"));
        // A genuine burst is still classified in the burst tier.
        let (kind_burst, _) =
            evaluate_stack_sequence_candidate(&frames_3, &HashMap::new()).unwrap();
        assert_eq!(kind_burst, StackCandidateKind::Burst);
        // A 20-minute retake qualifies for the extended 30-minute similar-scene tier.
        let frames_20m = vec![
            BurstFrameInput {
                asset_id: "m20-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "m20-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:20:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let (kind_20m, _) =
            evaluate_stack_sequence_candidate(&frames_20m, &HashMap::new()).unwrap();
        assert_eq!(kind_20m, StackCandidateKind::SimilarScene);
        // Beyond 30 minutes neither tier applies and the reject reason names the gap.
        let frames_too_far = vec![
            BurstFrameInput {
                asset_id: "tf-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "tf-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:35:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let reject =
            evaluate_stack_sequence_candidate(&frames_too_far, &HashMap::new()).unwrap_err();
        assert!(
            reject.contains("초과"),
            "reject reason should explain the gap: {reject}"
        );
        // Identical copies are rejected with an explicit reason.
        let reject_copy =
            evaluate_stack_sequence_candidate(&frames_identical, &HashMap::new()).unwrap_err();
        assert!(
            reject_copy.contains("동일 사본"),
            "unexpected reason: {reject_copy}"
        );

        // Partial-stack diagnostic: a 15s burst pair plus a third shot 40 minutes later (> 30m cap).
        let frames_partial = vec![
            BurstFrameInput {
                asset_id: "pt-1",
                file_name: "IMG_6369.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "pt-3",
                file_name: "IMG_6371.HEIC",
                exif_capture_iso: Some("2025-05-01T10:40:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig3,
            },
            BurstFrameInput {
                asset_id: "pt-2",
                file_name: "IMG_6370.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:02Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&frames_partial, &HashMap::new()).is_err());
        let hint = find_longest_stackable_subrun(&frames_partial, &HashMap::new(), 3)
            .expect("contiguous burst pair should be reported");
        assert_eq!(hint.frame_count, 2);
        assert_eq!(hint.total_frames, 3);
        assert_eq!(hint.kind, StackCandidateKind::Burst);
        assert_eq!(hint.file_names, vec!["IMG_6369.HEIC", "IMG_6370.HEIC"]);
        // An ineligible extra asset (excluded from frames) still makes the run a strict subset.
        let two_frames = &frames_partial[..1]
            .iter()
            .chain(frames_partial[2..].iter())
            .map(|f| BurstFrameInput { ..*f })
            .collect::<Vec<_>>();
        assert!(find_longest_stackable_subrun(two_frames, &HashMap::new(), 3).is_some());
        assert!(find_longest_stackable_subrun(two_frames, &HashMap::new(), 2).is_none());
        // A fully qualifying group is not a partial hint.
        assert!(find_longest_stackable_subrun(&frames_3, &HashMap::new(), 3).is_none());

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
    fn test_stack_scene_gate_is_loose_for_camera_pairs_and_strict_for_screenshots() {
        // Real handheld burst metrics observed on held groups (same scene, camera moved).
        let moving_burst = VisualSimilarity {
            dhash_distance: 23,
            rgb_correlation: 0.44,
            color_mae: 0.26,
            chroma_mae: 0.03,
            max_patch_chroma_mae: 0.2,
            max_patch_mae: 0.4,
            p98_luma_diff: 0.5,
            aspect_ratio_diff: 0.0,
            low_variance_warning: false,
        };
        // Non-screenshot photos (`strict_screenshot = false`) accept rotation, ratio, pan/zoom, and tone shifts.
        for ok in [
            moving_burst,
            VisualSimilarity {
                dhash_distance: 37,
                ..moving_burst
            },
            VisualSimilarity {
                color_mae: 0.35,
                ..moving_burst
            },
            VisualSimilarity {
                aspect_ratio_diff: 0.44,
                ..moving_burst
            },
            VisualSimilarity {
                chroma_mae: 0.2,
                ..moving_burst
            },
        ] {
            assert!(passes_stack_scene_continuity(&ok, false), "{ok:?}");
            assert!(
                !passes_stack_scene_continuity(&ok, true),
                "screenshots must keep the strict gate: {ok:?}"
            );
        }
        // Sanity floor still blocks opposite/inverted or low-variance frames even for photos.
        for bad in [
            VisualSimilarity {
                dhash_distance: 52,
                ..moving_burst
            },
            VisualSimilarity {
                rgb_correlation: -0.5,
                ..moving_burst
            },
            VisualSimilarity {
                low_variance_warning: true,
                ..moving_burst
            },
        ] {
            assert!(!passes_stack_scene_continuity(&bad, false), "{bad:?}");
        }
    }

    #[test]
    fn test_screenshot_like_filename_detection() {
        assert!(is_screenshot_like_filename("IMG_0736.PNG"));
        assert!(is_screenshot_like_filename(
            "Screenshot_20190116-231818_KakaoTalk.jpg"
        ));
        assert!(is_screenshot_like_filename("스크린샷 2022-07-03.jpg"));
        assert!(is_screenshot_like_filename(
            "\u{1109}\u{1173}\u{110f}\u{1173}\u{1105}\u{1175}\u{11ab}\u{1109}\u{1163}\u{11ba} 2026-10-04.jpg"
        ));
        assert!(is_screenshot_like_filename("화면 캡처 1.jpg"));
        assert!(!is_screenshot_like_filename("IMG_2890.JPG"));
        assert!(!is_screenshot_like_filename("20190108_155536.jpg"));
        assert!(!is_screenshot_like_filename("IMG_8491.heic"));
    }

    #[test]
    fn test_sub_100ms_and_epoch_ms_filename_bursts_and_dash_dates() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // 1. Sub-100ms filename burst (23ms apart) qualifies as Burst for stacking,
        //    while merge-guard detect_burst_metadata_mismatch_with_exif keeps its 100ms threshold.
        let sub100 = vec![
            BurstFrameInput {
                asset_id: "ms-1",
                file_name: "P20210413_020255009_5E91BE83.JPG",
                exif_capture_iso: Some("2021-04-12T17:02:55Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ms-2",
                file_name: "P20210413_020255032_A5911D5C.JPG",
                exif_capture_iso: Some("2021-04-12T17:02:55Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let (kind, reason) = evaluate_stack_sequence_candidate(&sub100, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::Burst);
        assert!(reason.contains("0.023초"), "{reason}");
        assert!(detect_burst_metadata_mismatch_with_exif(
            "P20210413_020255009_5E91BE83.JPG",
            Some("2021-04-12T17:02:55Z"),
            true,
            "P20210413_020255032_A5911D5C.JPG",
            Some("2021-04-12T17:02:55Z"),
            true,
        )
        .is_none());

        // 2. 13-digit Unix epoch ms filenames (KakaoTalk / Android exports)
        let epoch_ms = vec![
            BurstFrameInput {
                asset_id: "ep-1",
                file_name: "1549248850980.JPG",
                exif_capture_iso: Some("2019-02-01T06:30:48Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ep-2",
                file_name: "1549248855034.JPG",
                exif_capture_iso: Some("2019-02-01T06:30:48Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        let (kind_ep, reason_ep) =
            evaluate_stack_sequence_candidate(&epoch_ms, &HashMap::new()).unwrap();
        assert_eq!(kind_ep, StackCandidateKind::Burst);
        assert!(reason_ep.contains("4.05초"), "{reason_ep}");

        let epoch_seq = vec![
            BurstFrameInput {
                asset_id: "eps-1",
                file_name: "1549250897754-2.JPG",
                exif_capture_iso: Some("2019-02-03T18:28:18Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "eps-2",
                file_name: "1549250897754-3.JPG",
                exif_capture_iso: Some("2019-02-03T18:28:18Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        let (kind_eps, reason_eps) =
            evaluate_stack_sequence_candidate(&epoch_seq, &HashMap::new()).unwrap();
        assert_eq!(kind_eps, StackCandidateKind::Burst);
        assert!(reason_eps.contains("연번 파일명"), "{reason_eps}");

        // 19-digit ID prefix must NOT match as a 13-digit epoch ms timestamp.
        assert!(
            parse_filename_capture_timestamp_ms("3472392193379624237_20231225155639119").is_none()
        );

        // Dash-separated YYYYMMDD-HHMMSS rejects months-apart photos via gap check,
        // and Policy v7 rejects Screenshot_* immediately as GraphicOrDocument.
        let dash_photo = vec![
            BurstFrameInput {
                asset_id: "dp-1",
                file_name: "IMG_20180330-225921.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "dp-2",
                file_name: "IMG_20180712-175305.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let err_photo =
            evaluate_stack_sequence_candidate(&dash_photo, &HashMap::new()).unwrap_err();
        assert!(err_photo.contains("초과"), "{err_photo}");

        let dash_ss = vec![
            BurstFrameInput {
                asset_id: "ds-1",
                file_name: "Screenshot_20180330-225921.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ds-2",
                file_name: "Screenshot_20180712-175305.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        let err_ss = evaluate_stack_sequence_candidate(&dash_ss, &HashMap::new()).unwrap_err();
        assert!(err_ss.contains("스택 후보에서 제외"), "{err_ss}");
    }

    #[test]
    fn test_same_instant_derivative_and_multiframe_internal_copy() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let frame3 = shift_image_horizontal(&frame1, 6);
        let cropped = make_colorful_pattern(160, 100);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();
        let sig3 = decode_image_signature(&encode_rgb(&frame3, ImageFormat::Png)).unwrap();
        let sig_crop = decode_image_signature(&encode_rgb(&cropped, ImageFormat::Png)).unwrap();

        // 1. Same EXIF instant, distinct non-screenshot stems, visually different (cropped):
        //    NOT Burst, accepted as SimilarScene.
        let same_instant = vec![
            BurstFrameInput {
                asset_id: "si-1",
                file_name: "IMG_4895.heic",
                exif_capture_iso: Some("2021-04-19T11:58:29.208Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "si-2",
                file_name: "P20210419_205828803_BC548B2F.HEIC",
                exif_capture_iso: Some("2021-04-19T11:58:29.208Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_crop,
            },
        ];
        assert!(evaluate_burst_sequence_candidate(&same_instant, &HashMap::new()).is_none());
        let (kind_si, reason_si) =
            evaluate_stack_sequence_candidate(&same_instant, &HashMap::new()).unwrap();
        assert_eq!(kind_si, StackCandidateKind::SimilarScene);
        assert!(reason_si.contains("동일 시각 파생본"), "{reason_si}");

        // Visually identical same-instant pair must still be rejected as a copy.
        let same_instant_copy = vec![
            BurstFrameInput {
                asset_id: "sic-1",
                file_name: "IMG_4895.heic",
                exif_capture_iso: Some("2021-04-19T11:58:29.208Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "sic-2",
                file_name: "P20210419_205828803_BC548B2F.HEIC",
                exif_capture_iso: Some("2021-04-19T11:58:29.208Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
        ];
        let err_copy =
            evaluate_stack_sequence_candidate(&same_instant_copy, &HashMap::new()).unwrap_err();
        assert!(err_copy.contains("동일 사본"), "{err_copy}");

        // 2. Multi-frame burst containing an internal duplicate copy pair:
        //    NOT Burst, accepted as SimilarScene with internal-copy note.
        let with_copy = vec![
            BurstFrameInput {
                asset_id: "mc-1",
                file_name: "IMG_8491.heic",
                exif_capture_iso: Some("2023-08-12T11:08:16Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "mc-1b",
                file_name: "IMG_8491.jpg",
                exif_capture_iso: Some("2023-08-12T11:08:16Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "mc-2",
                file_name: "IMG_8492.heic",
                exif_capture_iso: Some("2023-08-12T11:08:21Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
            BurstFrameInput {
                asset_id: "mc-3",
                file_name: "IMG_8493.heic",
                exif_capture_iso: Some("2023-08-12T11:08:24Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig3,
            },
        ];
        assert!(evaluate_burst_sequence_candidate(&with_copy, &HashMap::new()).is_none());
        let (kind_mc, reason_mc) =
            evaluate_stack_sequence_candidate(&with_copy, &HashMap::new()).unwrap();
        assert_eq!(kind_mc, StackCandidateKind::SimilarScene);
        assert!(reason_mc.contains("내부 사본 1쌍 포함"), "{reason_mc}");

        // Pure same-stem copy group must still be rejected.
        let pure_copy = vec![
            BurstFrameInput {
                asset_id: "pc-1",
                file_name: "IMG_0328.JPG",
                exif_capture_iso: Some("2019-05-22T04:22:07Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "pc-2",
                file_name: "IMG_0328(1).JPG",
                exif_capture_iso: Some("2019-05-22T04:22:07Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig1,
            },
        ];
        let err_pure = evaluate_stack_sequence_candidate(&pure_copy, &HashMap::new()).unwrap_err();
        assert!(err_pure.contains("동일 파일명 사본"), "{err_pure}");
    }

    #[test]
    fn test_edit_variant_stem_pair_detection() {
        assert!(is_edit_variant_stem_pair("img_8442", "img_8442-수정됨"));
        assert!(is_edit_variant_stem_pair("photo_edited", "photo"));
        assert!(is_edit_variant_stem_pair("dsc_0001", "dsc_0001 (edited)"));
        assert!(!is_edit_variant_stem_pair("img_8442", "img_8442"));
        assert!(!is_edit_variant_stem_pair("img_844", "img_8442"));
        assert!(!is_edit_variant_stem_pair("img_8442", "img_8442_copy"));
        // Same capture instant + edit suffix yields a stack metadata signal.
        let sig = detect_tight_burst_pair_metadata(
            "IMG_8442.heic",
            Some("2023-07-19T03:41:11.453Z"),
            true,
            "IMG_8442-수정됨.HEIC",
            Some("2023-07-19T03:41:11.453Z"),
            true,
            BURST_STACK_MAX_CAPTURE_DIFF_MS,
            false,
        )
        .unwrap();
        assert!(sig.contains("원본·편집본"), "{sig}");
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

    #[test]
    fn test_cross_kind_filename_timestamps_do_not_create_fake_tz_gap() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // `IMG_20150819_033240.jpg` (LocalWallClock KST) vs `1439922664863.jpeg` (UtcUnixEpoch)
        // have EXIF 97s apart -> must NOT subtract across timezone kinds into a fake 9h gap.
        let frames = vec![
            BurstFrameInput {
                asset_id: "ck-1",
                file_name: "IMG_20150819_033240.jpg",
                exif_capture_iso: Some("2015-08-18T18:32:41Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ck-2",
                file_name: "1439922664863.jpeg",
                exif_capture_iso: Some("2015-08-18T18:31:04Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let (kind, reason) = evaluate_stack_sequence_candidate(&frames, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene, "{reason}");
    }

    #[test]
    fn test_sequential_filename_with_9h_exif_tz_offset_and_nonseq_rejection() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let frame3 = shift_image_horizontal(&frame1, 6);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();
        let sig3 = decode_image_signature(&encode_rgb(&frame3, ImageFormat::Png)).unwrap();

        let frames = vec![
            BurstFrameInput {
                asset_id: "tz-1",
                file_name: "IMG_1391.JPG",
                exif_capture_iso: Some("2020-10-25T05:54:28Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "tz-2",
                file_name: "IMG_1392.JPG",
                exif_capture_iso: Some("2020-10-25T14:54:27Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
            BurstFrameInput {
                asset_id: "tz-3",
                file_name: "IMG_1393.JPG",
                exif_capture_iso: Some("2020-10-25T05:54:26Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig3,
            },
        ];
        let (kind, reason) = evaluate_stack_sequence_candidate(&frames, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::Burst, "{reason}");
        assert!(reason.contains("인접 2쌍"), "{reason}");

        // Directly verify the TZ-shifted pair itself emits the TZ-adjustment signal once.
        let (_, pair_reason) =
            evaluate_stack_sequence_candidate(&frames[..2], &HashMap::new()).unwrap();
        assert!(pair_reason.contains("타임존 보정"), "{pair_reason}");
        assert_eq!(
            pair_reason.matches("연번 파일명").count(),
            1,
            "reason string must not duplicate 연번 파일명: {pair_reason}"
        );

        // Non-sequential filenames with 9h EXIF gap must stay rejected.
        let non_seq = vec![
            BurstFrameInput {
                asset_id: "ns-1",
                file_name: "IMG_1300.JPG",
                exif_capture_iso: Some("2020-10-25T05:54:28Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ns-2",
                file_name: "IMG_1392.JPG",
                exif_capture_iso: Some("2020-10-25T14:54:27Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let err = evaluate_stack_sequence_candidate(&non_seq, &HashMap::new()).unwrap_err();
        assert!(err.contains("초과"), "{err}");
    }

    #[test]
    fn test_same_prefix_filename_timestamp_overrides_corrupted_exif() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 3);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        let frames = vec![
            BurstFrameInput {
                asset_id: "ce-1",
                file_name: "IMG_20150801_190649.jpg",
                exif_capture_iso: Some("2015-08-01T10:06:49Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ce-2",
                file_name: "IMG_20150801_190655.jpg",
                exif_capture_iso: Some("2015-08-05T16:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let (kind, reason) = evaluate_stack_sequence_candidate(&frames, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::Burst, "{reason}");
        assert!(reason.contains("6.00초"), "{reason}");
    }

    #[test]
    fn test_asymmetric_exif_derivative_rules() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 1);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // Within 3h, non-screenshot, visually close (not identical) -> SimilarScene only
        let asym_ok = vec![
            BurstFrameInput {
                asset_id: "ae-1",
                file_name: "IMG_6977.HEIC",
                exif_capture_iso: Some("2022-08-20T07:00:00Z"),
                fallback_capture_iso: Some("2022-08-20T07:00:00Z"),
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "ae-2",
                file_name: "DF55A41B.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2022-08-20T08:15:00Z"),
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        assert!(evaluate_burst_sequence_candidate(&asym_ok, &HashMap::new()).is_none());
        let (kind, reason) = evaluate_stack_sequence_candidate(&asym_ok, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene, "{reason}");
        assert!(reason.contains("EXIF 미보유 파생본"), "{reason}");

        // Moderate-similarity shifted pair (0.65 <= sim < 0.94, dH <= 10): still enforces 3h limit
        let frame_mod = shift_image_horizontal(&frame1, 10);
        let sig_mod = decode_image_signature(&encode_rgb(&frame_mod, ImageFormat::Png)).unwrap();
        let sim_mod = compare_signatures(&sig1, &sig_mod);
        assert!(
            sim_mod.rgb_correlation >= 0.65
                && sim_mod.rgb_correlation < 0.94
                && sim_mod.dhash_distance <= 10,
            "expected moderate similarity fixture: corr={}, dH={}",
            sim_mod.rgb_correlation,
            sim_mod.dhash_distance
        );
        let asym_mod_within_3h = vec![
            asym_ok[0],
            BurstFrameInput {
                sig: &sig_mod,
                ..asym_ok[1]
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&asym_mod_within_3h, &HashMap::new()).is_ok());

        // > 3h apart with moderate similarity -> rejected
        let asym_late = vec![
            BurstFrameInput {
                fallback_capture_iso: Some("2022-08-20T07:00:00Z"),
                ..asym_ok[0]
            },
            BurstFrameInput {
                fallback_capture_iso: Some("2022-08-20T12:00:00Z"),
                sig: &sig_mod,
                ..asym_ok[1]
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&asym_late, &HashMap::new()).is_err());

        // > 96h apart even with high-similarity sig2 -> rejected
        let asym_over_96h = vec![
            BurstFrameInput {
                fallback_capture_iso: Some("2022-08-20T07:00:00Z"),
                ..asym_ok[0]
            },
            BurstFrameInput {
                fallback_capture_iso: Some("2022-08-25T07:00:00Z"),
                ..asym_ok[1]
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&asym_over_96h, &HashMap::new()).is_err());

        // Screenshot (.png) -> rejected
        let asym_ss = vec![
            BurstFrameInput {
                file_name: "IMG_6977.PNG",
                ..asym_ok[0]
            },
            BurstFrameInput {
                file_name: "DF55A41B.PNG",
                ..asym_ok[1]
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&asym_ss, &HashMap::new()).is_err());
    }

    #[test]
    fn test_same_unique_stem_merge_verifier_allows_1px_crop_and_solid_but_blocks_localized_edit() {
        // 1. Sharp-edge 1px-shifted copy (128x128) MUST fail 0-shift guard unconditionally,
        //    pass with `same_unique_stem = true`, and stay rejected when `same_unique_stem = false`.
        let mut sharp = RgbImage::new(128, 128);
        for y in 0..128 {
            for x in 0..128 {
                let r = (x * 2).min(255) as u8;
                let g = (y * 2).min(255) as u8;
                let b = 255u8.saturating_sub(((x + y).min(255)) as u8);
                if (60..68).contains(&x) && (48..64).contains(&y) {
                    sharp.put_pixel(x, y, Rgb([250, 250, 250]));
                } else {
                    sharp.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
        }
        let mut sharp_shifted = RgbImage::new(128, 128);
        for y in 0..128 {
            for x in 0..128 {
                sharp_shifted.put_pixel(x, y, *sharp.get_pixel((x + 1).min(127), y));
            }
        }
        let sig_sharp = decode_image_signature(&encode_rgb(&sharp, ImageFormat::Png)).unwrap();
        let sig_sharp_shifted =
            decode_image_signature(&encode_rgb(&sharp_shifted, ImageFormat::Png)).unwrap();
        assert!(
            verify_visual_duplicate_pair(&sig_sharp, &sig_sharp_shifted).is_err(),
            "sharp 1px-shifted pair must unconditionally fail strict 0-shift guard"
        );
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_sharp, &sig_sharp_shifted, true)
                .is_ok(),
            "same-stem 1px-shifted sharp copy should pass"
        );
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_sharp, &sig_sharp_shifted, false)
                .is_err(),
            "distinct filenames must stay rejected on 1px-shifted sharp copy"
        );

        // 2. Identical solid-black copy vs black-vs-grey vs equal-luma colored mark on solid grey
        let black = RgbImage::from_pixel(160, 120, Rgb([0, 0, 0]));
        let grey = RgbImage::from_pixel(160, 120, Rgb([40, 40, 40]));
        let mid_grey = RgbImage::from_pixel(160, 120, Rgb([128, 128, 128]));
        let mut mid_grey_chroma_mark = mid_grey.clone();
        // Equal perceptual luma (~128) but strong chroma so max_patch_chroma_mae > 0.02
        for y in 40..56 {
            for x in 60..76 {
                mid_grey_chroma_mark.put_pixel(x, y, Rgb([190, 108, 108]));
            }
        }
        let sig_black = decode_image_signature(&encode_rgb(&black, ImageFormat::Png)).unwrap();
        let sig_grey = decode_image_signature(&encode_rgb(&grey, ImageFormat::Png)).unwrap();
        let sig_mid_grey =
            decode_image_signature(&encode_rgb(&mid_grey, ImageFormat::Png)).unwrap();
        let sig_chroma_mark =
            decode_image_signature(&encode_rgb(&mid_grey_chroma_mark, ImageFormat::Png)).unwrap();
        assert!(verify_visual_duplicate_pair_with_same_stem(&sig_black, &sig_black, true).is_ok());
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_black, &sig_black, false).is_err()
        );
        assert!(verify_visual_duplicate_pair_with_same_stem(&sig_black, &sig_grey, true).is_err());
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_mid_grey, &sig_chroma_mark, true)
                .is_err(),
            "equal-luma colored mark on low-variance image must stay rejected"
        );

        // 3. Localized 16x16 painted white box (`dup-hires-diff` style) MUST stay rejected
        //    even when `same_unique_stem = true`.
        let mut boxed = make_colorful_pattern(320, 240);
        let sig_full =
            decode_high_res_image_signature(&encode_rgb(&boxed, ImageFormat::Png)).unwrap();
        for y in 108..124 {
            for x in 148..164 {
                boxed.put_pixel(x, y, Rgb([245, 240, 230]));
            }
        }
        let sig_boxed =
            decode_high_res_image_signature(&encode_rgb(&boxed, ImageFormat::Png)).unwrap();
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_full, &sig_boxed, true).is_err(),
            "localized edit must remain rejected even for same unique stem"
        );
    }

    #[test]
    fn test_utc_unix_epoch_filenames_do_not_override_camera_exif_gap() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 2);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        let frames = vec![
            BurstFrameInput {
                asset_id: "unix-1",
                file_name: "1549248850980.jpg",
                exif_capture_iso: Some("2017-01-10T10:00:00Z"),
                fallback_capture_iso: Some("2017-01-10T10:00:00Z"),
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "unix-2",
                file_name: "1549248851200.jpg",
                exif_capture_iso: Some("2019-02-04T10:00:00Z"),
                fallback_capture_iso: Some("2019-02-04T10:00:00Z"),
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let err = evaluate_stack_sequence_candidate(&frames, &HashMap::new()).unwrap_err();
        assert!(err.contains("초과"), "{err}");
    }

    #[test]
    fn test_asymmetric_exif_derivative_with_filename_gap_within_3h() {
        let frame1 = make_colorful_pattern(160, 120);
        let frame2 = shift_image_horizontal(&frame1, 1);
        let sig1 = decode_image_signature(&encode_rgb(&frame1, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // 1h15m filename & fallback timestamp gap -> SimilarScene (EXIF 미보유 파생본)
        let within_3h = vec![
            BurstFrameInput {
                asset_id: "fn-ae-1",
                file_name: "IMG_20220820_160000.jpg",
                exif_capture_iso: Some("2022-08-20T07:00:00Z"),
                fallback_capture_iso: Some("2022-08-20T07:00:00Z"),
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "fn-ae-2",
                file_name: "20220820_171500.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2022-08-20T08:15:00Z"),
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        let (kind, reason) =
            evaluate_stack_sequence_candidate(&within_3h, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene, "{reason}");
        assert!(reason.contains("EXIF 미보유 파생본"), "{reason}");

        // 4h filename gap (> 3h) with moderate similarity (0.65 <= sim < 0.94) -> rejected
        let frame_mod = shift_image_horizontal(&frame1, 10);
        let sig_mod = decode_image_signature(&encode_rgb(&frame_mod, ImageFormat::Png)).unwrap();
        let sim_mod = compare_signatures(&sig1, &sig_mod);
        assert!(
            sim_mod.rgb_correlation >= 0.65
                && sim_mod.rgb_correlation < 0.94
                && sim_mod.dhash_distance <= 10,
            "expected moderate similarity fixture: corr={}, dH={}",
            sim_mod.rgb_correlation,
            sim_mod.dhash_distance
        );
        let over_3h = vec![
            BurstFrameInput {
                asset_id: "fn-ae-1",
                file_name: "IMG_20220820_160000.jpg",
                exif_capture_iso: Some("2022-08-20T07:00:00Z"),
                fallback_capture_iso: Some("2022-08-20T07:00:00Z"),
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "fn-ae-3",
                file_name: "20220820_200000.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2022-08-20T11:00:00Z"),
                has_camera_exif: false,
                sig: &sig_mod,
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&over_3h, &HashMap::new()).is_err());

        // > 96h filename gap even with high-similarity sig2 -> rejected
        let over_96h = vec![
            over_3h[0],
            BurstFrameInput {
                asset_id: "fn-ae-4",
                file_name: "20220825_160000.jpg",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2022-08-25T07:00:00Z"),
                has_camera_exif: false,
                sig: &sig2,
            },
        ];
        assert!(evaluate_stack_sequence_candidate(&over_96h, &HashMap::new()).is_err());
    }

    #[test]
    fn test_same_unique_stem_flat_gradient_ringing_and_tz_internal_copy() {
        // 1. Flat-gradient dHash jitter branch: rgb_corr >= 0.999, patch/p98 <= 0.01,
        //    chroma <= 0.005, but dhash_distance > SAFE_MAX_DHASH_DISTANCE (3).
        let base = make_colorful_pattern(128, 128);
        let sig_a = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let mut sig_jitter = sig_a.clone();
        sig_jitter.dhash = sig_a.dhash ^ 0x0F;
        sig_jitter.dhash_edge_mask = u64::MAX;
        assert!(
            verify_visual_duplicate_pair(&sig_a, &sig_jitter).is_err(),
            "dhash=4 must fail strict verifier"
        );
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_a, &sig_jitter, true).is_ok(),
            "same-stem flat-gradient dhash jitter should pass"
        );
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_a, &sig_jitter, false).is_err(),
            "distinct filenames must stay rejected on dhash jitter"
        );

        // 2. Uniform ringing branch: shifted_pm > SAFE_MAX_PATCH_MAE (0.035),
        //    shifted_pm <= shifted_p98 * 2.5 + 0.02, color_mae <= 0.035, rgb_corr >= 0.998, dhash == 0.
        let mut high_contrast = RgbImage::new(128, 128);
        for y in 0..128 {
            for x in 0..128 {
                let block = ((x / 16) + (y / 16)) % 2;
                let v = if block == 0 { 30u8 } else { 225u8 };
                high_contrast.put_pixel(x, y, Rgb([v, v, v]));
            }
        }
        let mut ringing = high_contrast.clone();
        for y in 0..128 {
            for x in 0..128 {
                let p = ringing.get_pixel(x, y);
                // Uniform ±12 checkerboard luma delta (12/255 ≈ 0.047 > 0.035) cancels out in
                // 16x16 color_mae averaging while raising both shifted_pm and shifted_p98.
                let delta: i16 = if (x + y) % 2 == 0 { 12 } else { -12 };
                let nv = (p[0] as i16 + delta).clamp(0, 255) as u8;
                ringing.put_pixel(x, y, Rgb([nv, nv, nv]));
            }
        }
        let sig_hc = decode_image_signature(&encode_rgb(&high_contrast, ImageFormat::Png)).unwrap();
        let sig_ring = decode_image_signature(&encode_rgb(&ringing, ImageFormat::Png)).unwrap();
        let (shifted_pm, shifted_p98) = compute_min_shifted_patch_metrics(&sig_hc, &sig_ring, 1);
        assert!(
            shifted_pm > SAFE_MAX_PATCH_MAE,
            "test must actually enter uniform ringing branch (shifted_pm={shifted_pm:.4}, p98={shifted_p98:.4})"
        );
        assert!(verify_visual_duplicate_pair(&sig_hc, &sig_ring).is_err());
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_hc, &sig_ring, true).is_ok(),
            "same-stem uniform ringing should pass (shifted_pm={shifted_pm:.4}, p98={shifted_p98:.4})"
        );
        assert!(
            verify_visual_duplicate_pair_with_same_stem(&sig_hc, &sig_ring, false).is_err(),
            "distinct filenames must stay rejected on uniform ringing"
        );

        // 3. `same_unique_stem` TZ-adjusted InternalCopy inside a 3-frame burst sequence.
        // Place IMG_3002.HEIC 2s earlier so chronological sort orders:
        // IMG_3002.HEIC (05:54:24Z) -> IMG_3001.HEIC (05:54:26Z) -> IMG_3001.JPG (14:54:26Z).
        let frame_next = shift_image_horizontal(&base, 3);
        let sig_next = decode_image_signature(&encode_rgb(&frame_next, ImageFormat::Png)).unwrap();
        let frames = vec![
            BurstFrameInput {
                asset_id: "ic-1",
                file_name: "IMG_3001.HEIC",
                exif_capture_iso: Some("2020-10-25T05:54:26Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_a,
            },
            BurstFrameInput {
                asset_id: "ic-2",
                file_name: "IMG_3001.JPG",
                exif_capture_iso: Some("2020-10-25T14:54:26Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_a,
            },
            BurstFrameInput {
                asset_id: "ic-3",
                file_name: "IMG_3002.HEIC",
                exif_capture_iso: Some("2020-10-25T05:54:24Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_next,
            },
        ];
        let (kind, reason) = evaluate_stack_sequence_candidate(&frames, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene, "{reason}");
        assert!(reason.contains("내부 사본 1쌍 포함"), "{reason}");
    }

    #[test]
    fn test_content_domain_separates_natural_photos_from_ui_and_gifticons() {
        // Flat white background + sharp black barcode-like vertical stripes, no camera EXIF -> GraphicOrDocument
        let mut gifticon = RgbImage::from_pixel(160, 160, Rgb([255, 255, 255]));
        for y in 110..145 {
            for x in 20..140 {
                if (x / 4) % 2 == 0 {
                    gifticon.put_pixel(x, y, Rgb([0, 0, 0]));
                }
            }
        }
        let sig_ui = decode_image_signature(&encode_rgb(&gifticon, ImageFormat::Png)).unwrap();
        assert_eq!(
            classify_content_domain("1525668613687.jpg", false, &sig_ui),
            ContentDomain::GraphicOrDocument
        );
        // Tall mobile aspect ratio without camera EXIF -> GraphicOrDocument
        let tall = make_colorful_pattern(120, 260);
        let sig_tall = decode_image_signature(&encode_rgb(&tall, ImageFormat::Jpeg)).unwrap();
        assert_eq!(
            classify_content_domain("photo.jpg", false, &sig_tall),
            ContentDomain::GraphicOrDocument
        );
        // Natural textured pattern -> NaturalPhoto
        let nat = make_colorful_pattern(240, 180);
        let sig_nat = decode_image_signature(&encode_rgb(&nat, ImageFormat::Jpeg)).unwrap();
        assert_eq!(
            classify_content_domain("DSC_0001.JPG", false, &sig_nat),
            ContentDomain::NaturalPhoto
        );
        // Screenshot filename always -> GraphicOrDocument even with camera EXIF flag
        assert_eq!(
            classify_content_domain("IMG_0001.PNG", true, &sig_nat),
            ContentDomain::GraphicOrDocument
        );
    }

    #[test]
    fn test_advanced_verifier_color_profile_heic_gamma_lowvar_and_uniform_ringing() {
        let base = make_colorful_pattern(200, 150);
        let sig_base = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();

        // 1. P3<->sRGB uniform chroma shift on same unique stem passes; localized highlight rejected
        let mut p3_shift = base.clone();
        for p in p3_shift.pixels_mut() {
            // Shift chroma uniformly while keeping luma nearly unchanged
            let r = (p[0] as i16 + 18).clamp(0, 255) as u8;
            let g = (p[1] as i16 - 9).clamp(0, 255) as u8;
            let b = (p[2] as i16 - 9).clamp(0, 255) as u8;
            *p = Rgb([r, g, b]);
        }
        let sig_p3 = decode_image_signature(&encode_rgb(&p3_shift, ImageFormat::Png)).unwrap();
        let same_ctx = DuplicatePairContext {
            same_unique_stem: true,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::NaturalPhoto,
            domain_b: ContentDomain::NaturalPhoto,
        };
        let distinct_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::NaturalPhoto,
            domain_b: ContentDomain::NaturalPhoto,
        };
        assert!(verify_visual_duplicate_pair(&sig_base, &sig_p3).is_err());
        let (_, tag) = verify_duplicate_pair_advanced(&sig_base, &sig_p3, same_ctx).unwrap();
        assert_eq!(tag, Some("색공간 변환 사본"));

        // 2. HEIC gamma shift (color_mae ~ 0.039) on same unique stem passes
        let mut gamma = base.clone();
        for p in gamma.pixels_mut() {
            *p = Rgb([
                p[0].saturating_add(10),
                p[1].saturating_add(10),
                p[2].saturating_add(10),
            ]);
        }
        let sig_gamma = decode_image_signature(&encode_rgb(&gamma, ImageFormat::Png)).unwrap();
        assert!(verify_visual_duplicate_pair(&sig_base, &sig_gamma).is_err());
        assert!(verify_duplicate_pair_advanced(&sig_base, &sig_gamma, same_ctx).is_ok());

        // 3. Same subsec EXIF + identical dims allows low-variance copy even on distinct filenames
        let black = RgbImage::from_pixel(160, 120, Rgb([0, 0, 0]));
        let sig_black = decode_image_signature(&encode_rgb(&black, ImageFormat::Png)).unwrap();
        let subsec_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: true,
            same_sec_exif_and_dims: true,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::NaturalPhoto,
            domain_b: ContentDomain::NaturalPhoto,
        };
        assert!(verify_duplicate_pair_advanced(&sig_black, &sig_black, distinct_ctx).is_err());
        let (_, lv_tag) =
            verify_duplicate_pair_advanced(&sig_black, &sig_black, subsec_ctx).unwrap();
        assert_eq!(lv_tag, Some("동일 촬영시각 저대비 사본"));

        // 4. Distinct-filename uniform downscale ringing (pm <= p98*1.2) passes while localized
        //    gifticon barcode diff (pm=5.3%, p98=0.8%) stays rejected
        let mut hc = RgbImage::new(128, 128);
        for y in 0..128 {
            for x in 0..128 {
                let v = if ((x / 16) + (y / 16)) % 2 == 0 {
                    30u8
                } else {
                    225u8
                };
                hc.put_pixel(x, y, Rgb([v, v, v]));
            }
        }
        let mut hc_ring = hc.clone();
        for y in 0..128 {
            for x in 0..128 {
                let p = hc_ring.get_pixel(x, y);
                let delta: i16 = if (x + y) % 2 == 0 { 11 } else { -11 };
                let nv = (p[0] as i16 + delta).clamp(0, 255) as u8;
                hc_ring.put_pixel(x, y, Rgb([nv, nv, nv]));
            }
        }
        let sig_hc = decode_image_signature(&encode_rgb(&hc, ImageFormat::Png)).unwrap();
        let sig_hc_ring = decode_image_signature(&encode_rgb(&hc_ring, ImageFormat::Png)).unwrap();
        assert!(verify_visual_duplicate_pair(&sig_hc, &sig_hc_ring).is_err());
        let (_, ring_tag) =
            verify_duplicate_pair_advanced(&sig_hc, &sig_hc_ring, distinct_ctx).unwrap();
        assert_eq!(ring_tag, Some("균일 재압축 사본"));

        // Localized small barcode-like diff (high pm, near-zero p98) on distinct filenames stays rejected
        let mut barcode_diff = hc.clone();
        for y in 56..64 {
            for x in 56..64 {
                barcode_diff.put_pixel(x, y, Rgb([120, 120, 120]));
            }
        }
        let sig_bc = decode_image_signature(&encode_rgb(&barcode_diff, ImageFormat::Png)).unwrap();
        assert!(verify_duplicate_pair_advanced(&sig_hc, &sig_bc, distinct_ctx).is_err());
    }

    #[test]
    fn test_advanced_verifier_rotated_and_cropped_natural_photos_block_ui_and_reverse_crop() {
        let nat = make_colorful_pattern(240, 180);
        let rot90 = image::imageops::rotate90(&nat);
        let rot180 = image::imageops::rotate180(&nat);
        let crop_sq = image::imageops::crop_imm(&nat, 30, 0, 180, 180).to_image();

        let sig_nat = decode_image_signature(&encode_rgb(&nat, ImageFormat::Png)).unwrap();
        let sig_r90 = decode_image_signature(&encode_rgb(&rot90, ImageFormat::Png)).unwrap();
        let sig_r180 = decode_image_signature(&encode_rgb(&rot180, ImageFormat::Png)).unwrap();
        let sig_crop = decode_image_signature(&encode_rgb(&crop_sq, ImageFormat::Png)).unwrap();

        let nat_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::NaturalPhoto,
            domain_b: ContentDomain::NaturalPhoto,
        };
        let ui_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::GraphicOrDocument,
            domain_b: ContentDomain::GraphicOrDocument,
        };

        let rot270 = image::imageops::rotate270(&nat);
        let sig_r270 = decode_image_signature(&encode_rgb(&rot270, ImageFormat::Png)).unwrap();
        let (_, tag90) = verify_duplicate_pair_advanced(&sig_nat, &sig_r90, nat_ctx).unwrap();
        assert_eq!(tag90, Some("회전 사본"));
        let (_, tag180) = verify_duplicate_pair_advanced(&sig_nat, &sig_r180, nat_ctx).unwrap();
        assert_eq!(tag180, Some("회전 사본"));
        let (_, tag270) = verify_duplicate_pair_advanced(&sig_nat, &sig_r270, nat_ctx).unwrap();
        assert_eq!(tag270, Some("회전 사본"));
        let (_, tag_crop) = verify_duplicate_pair_advanced(&sig_nat, &sig_crop, nat_ctx).unwrap();
        assert_eq!(tag_crop, Some("크롭·테두리 잘림 사본"));

        // High-res 2nd-pass preview signatures (256x256 / 512x128) must also pass via area downsampling
        let hi_nat = decode_high_res_image_signature(&encode_rgb(&nat, ImageFormat::Png)).unwrap();
        let hi_crop =
            decode_high_res_image_signature(&encode_rgb(&crop_sq, ImageFormat::Png)).unwrap();
        let (_, hi_crop_tag) = verify_duplicate_pair_advanced(&hi_nat, &hi_crop, nat_ctx).unwrap();
        assert_eq!(hi_crop_tag, Some("크롭·테두리 잘림 사본"));

        // Reversed direction (cropped winner, uncropped loser) MUST be rejected to preserve uncropped original
        assert!(verify_duplicate_pair_advanced(&sig_crop, &sig_nat, nat_ctx).is_err());
        // GraphicOrDocument NEVER gets rotation/crop registration
        assert!(verify_duplicate_pair_advanced(&sig_nat, &sig_r90, ui_ctx).is_err());
        assert!(verify_duplicate_pair_advanced(&sig_nat, &sig_crop, ui_ctx).is_err());

        // Localized equal-luma chroma highlight (highlighter/sticker) MUST be rejected on rotated & cropped copies
        let mut tinted = nat.clone();
        for y in 60..110 {
            for x in 90..150 {
                let p = tinted.get_pixel(x, y);
                let r = (p[0] as i16 + 70).clamp(0, 255) as u8;
                let g = (p[1] as i16 - 35).clamp(0, 255) as u8;
                let b = (p[2] as i16 - 35).clamp(0, 255) as u8;
                tinted.put_pixel(x, y, Rgb([r, g, b]));
            }
        }
        let tinted_r90 = image::imageops::rotate90(&tinted);
        let tinted_crop = image::imageops::crop_imm(&tinted, 30, 0, 180, 180).to_image();
        let sig_tinted_r90 =
            decode_image_signature(&encode_rgb(&tinted_r90, ImageFormat::Png)).unwrap();
        let sig_tinted_crop =
            decode_image_signature(&encode_rgb(&tinted_crop, ImageFormat::Png)).unwrap();
        assert!(
            verify_duplicate_pair_advanced(&sig_nat, &sig_tinted_r90, nat_ctx).is_err(),
            "localized chroma edit on rotated photo must be rejected"
        );
        assert!(
            verify_duplicate_pair_advanced(&sig_nat, &sig_tinted_crop, nat_ctx).is_err(),
            "localized chroma edit on cropped photo must be rejected"
        );
    }

    #[test]
    fn test_detect_partial_edit_pair_flags_localized_natural_photo_edit_and_ignores_ui_and_bursts()
    {
        let mut boxed = make_colorful_pattern(320, 240);
        let sig_orig =
            decode_high_res_image_signature(&encode_rgb(&boxed, ImageFormat::Png)).unwrap();
        for y in 108..124 {
            for x in 148..164 {
                boxed.put_pixel(x, y, Rgb([245, 240, 230]));
            }
        }
        let sig_boxed =
            decode_high_res_image_signature(&encode_rgb(&boxed, ImageFormat::Png)).unwrap();

        let msg = detect_partial_edit_pair(
            &sig_orig,
            &sig_boxed,
            ContentDomain::NaturalPhoto,
            ContentDomain::NaturalPhoto,
        )
        .expect("localized white-box edit on natural photo must be flagged");
        assert!(msg.contains("부분 편집·가림 의심"), "{msg}");

        // Ignored on GraphicOrDocument
        assert!(detect_partial_edit_pair(
            &sig_orig,
            &sig_boxed,
            ContentDomain::GraphicOrDocument,
            ContentDomain::GraphicOrDocument,
        )
        .is_none());

        // Ignored on globally shifted burst frames
        let shifted = shift_image_horizontal(&make_colorful_pattern(320, 240), 12);
        let sig_shifted =
            decode_high_res_image_signature(&encode_rgb(&shifted, ImageFormat::Png)).unwrap();
        assert!(detect_partial_edit_pair(
            &sig_orig,
            &sig_shifted,
            ContentDomain::NaturalPhoto,
            ContentDomain::NaturalPhoto,
        )
        .is_none());
    }

    #[test]
    fn test_stack_pre_dedup_internal_copies_with_25h_mtime_and_filter_derivative() {
        let base = make_colorful_pattern(240, 180);
        let frame2 = shift_image_horizontal(&base, 6);
        let sig1 = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();
        let sig2 = decode_image_signature(&encode_rgb(&frame2, ImageFormat::Png)).unwrap();

        // 4-frame burst with +25h backup copies on both unique stems -> pre-dedup collapses copies cleanly
        let frames_25h = vec![
            BurstFrameInput {
                asset_id: "pd-1",
                file_name: "IMG_2824.JPG",
                exif_capture_iso: Some("2021-04-11T13:12:14Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "pd-2",
                file_name: "IMG_2824.JPG",
                exif_capture_iso: Some("2021-04-12T14:27:47Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "pd-3",
                file_name: "IMG_2825.JPG",
                exif_capture_iso: Some("2021-04-11T13:12:14Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
            BurstFrameInput {
                asset_id: "pd-4",
                file_name: "IMG_2825.JPG",
                exif_capture_iso: Some("2021-04-12T14:27:47Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig2,
            },
        ];
        let (kind, reason) =
            evaluate_stack_sequence_candidate(&frames_25h, &HashMap::new()).unwrap();
        assert_eq!(kind, StackCandidateKind::SimilarScene, "{reason}");
        assert!(reason.contains("내부 사본 2쌍 포함"), "{reason}");

        // Color-filtered derivative saved 48h later -> SimilarScene
        let mut filtered = base.clone();
        for p in filtered.pixels_mut() {
            *p = Rgb([
                p[0].saturating_add(10),
                p[1].saturating_add(4),
                p[2].saturating_sub(8),
            ]);
        }
        let sig_filt = decode_image_signature(&encode_rgb(&filtered, ImageFormat::Png)).unwrap();
        let deriv_48h = vec![
            BurstFrameInput {
                asset_id: "cf-1",
                file_name: "IMG_1001.JPG",
                exif_capture_iso: Some("2020-01-10T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig1,
            },
            BurstFrameInput {
                asset_id: "cf-2",
                file_name: "FILTERED_1001.JPG",
                exif_capture_iso: Some("2020-01-12T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_filt,
            },
        ];
        let (dkind, dreason) =
            evaluate_stack_sequence_candidate(&deriv_48h, &HashMap::new()).unwrap();
        assert_eq!(dkind, StackCandidateKind::SimilarScene, "{dreason}");
        assert!(dreason.contains("색감·필터 보정 파생본"), "{dreason}");
    }

    #[test]
    fn test_policy_v6_low_var_flat_gradient_and_near_dims_resize() {
        let base_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: ContentDomain::NaturalPhoto,
            domain_b: ContentDomain::NaturalPhoto,
        };

        // 1. Low-variance same-subsec with dH=8 and tiny pm/p98 passes; different-day fails
        let mut dark_a = RgbImage::from_pixel(128, 128, Rgb([10, 10, 10]));
        let mut dark_b = dark_a.clone();
        for y in 0..8 {
            for x in 0..9 {
                let d: u8 = if x % 2 == 0 { 1 } else { 0 };
                dark_a.put_pixel(x * 14, y * 15, Rgb([10 + d, 10 + d, 10 + d]));
                dark_b.put_pixel(x * 14, y * 15, Rgb([11 - d, 11 - d, 11 - d]));
            }
        }
        let mut sig_da = decode_image_signature(&encode_rgb(&dark_a, ImageFormat::Png)).unwrap();
        let mut sig_db = decode_image_signature(&encode_rgb(&dark_b, ImageFormat::Png)).unwrap();
        sig_da.dhash = 0;
        sig_da.dhash_edge_mask = 0xFFFF;
        sig_db.dhash = 0x00FF; // 8 bits flipped
        sig_db.dhash_edge_mask = 0xFFFF;
        let subsec_ctx = DuplicatePairContext {
            same_subsec_exif_and_dims: true,
            same_sec_exif_and_dims: true,
            ..base_ctx
        };
        let (_, tag_subsec) = verify_duplicate_pair_advanced(&sig_da, &sig_db, subsec_ctx).unwrap();
        assert_eq!(tag_subsec, Some("동일 촬영시각 저대비 사본"));
        assert!(verify_duplicate_pair_advanced(&sig_da, &sig_db, base_ctx).is_err());

        // 2. Low-variance same-sec (.000) with dH=0 passes; different-day fails
        let mut sig_db0 = sig_db.clone();
        sig_db0.dhash = 0;
        let same_sec_ctx = DuplicatePairContext {
            same_sec_exif_and_dims: true,
            ..base_ctx
        };
        let (_, tag_sec) = verify_duplicate_pair_advanced(&sig_da, &sig_db0, same_sec_ctx).unwrap();
        assert_eq!(tag_sec, Some("동일 촬영시각 저대비 사본"));
        assert!(verify_duplicate_pair_advanced(&sig_da, &sig_db0, base_ctx).is_err());

        // 3. Same-unique-stem flat-gradient jitter with dH=4 and rgb_corr in [0.995, 0.999)
        let mut grad = RgbImage::new(160, 160);
        for y in 0..160 {
            for x in 0..160 {
                let v = (20 + (x * 40 / 160) + (y * 20 / 160)) as u8;
                grad.put_pixel(x, y, Rgb([v, v, v]));
            }
        }
        let mut sig_ga = decode_image_signature(&encode_rgb(&grad, ImageFormat::Png)).unwrap();
        let mut sig_gb = sig_ga.clone();
        // Force a small uniform luma perturbation yielding corr ~ 0.997 and dH=4
        sig_gb.dhash ^= 0b1111;
        sig_ga.dhash_edge_mask = 0xFFFF;
        sig_gb.dhash_edge_mask = 0xFFFF;
        // Inject minor orthogonal energy on rgb_norm so correlation is ~0.997
        for i in 0..sig_gb.rgb_norm.len() {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            sig_gb.rgb_norm[i] += sign * 0.003;
        }
        let norm: f32 = sig_gb.rgb_norm.iter().map(|v| v * v).sum::<f32>().sqrt();
        for v in &mut sig_gb.rgb_norm {
            *v /= norm;
        }
        let sim_g = compare_signatures(&sig_ga, &sig_gb);
        assert!(
            (0.995..0.999).contains(&sim_g.rgb_correlation),
            "expected corr in [0.995, 0.999), got {}",
            sim_g.rgb_correlation
        );
        let same_stem_ctx = DuplicatePairContext {
            same_unique_stem: true,
            ..base_ctx
        };
        let (_, tag_flat) =
            verify_duplicate_pair_advanced(&sig_ga, &sig_gb, same_stem_ctx).unwrap();
        assert_eq!(tag_flat, Some("동일 파일명 평탄 그라디언트 사본"));
        assert!(verify_duplicate_pair_advanced(&sig_ga, &sig_gb, base_ctx).is_err());

        // 4. NaturalPhoto-only same-second 1–2px backup resize: fails strict 0-shift, passes Section 2.5
        // Smooth grayscale gradient + 1px fine vertical detail lines every 8px so a 1px shift keeps
        // dH == 0, corr >= 0.999, chroma == 0.0, fails strict 0-shift `max_patch_mae`, and aligns at ±1px.
        let mut pat = RgbImage::new(128, 128);
        for y in 0..128u32 {
            for x in 0..128u32 {
                let base_v = (40 + x * 24 / 128 + y * 150 / 128) as u8;
                let v = if (16..112).contains(&x) && (16..112).contains(&y) {
                    if x % 16 == 0 {
                        base_v.saturating_add(45)
                    } else if x % 16 == 1 {
                        base_v.saturating_sub(45)
                    } else {
                        base_v
                    }
                } else {
                    base_v
                };
                pat.put_pixel(x, y, Rgb([v, v, v]));
            }
        }
        let pat_shift = shift_image_horizontal(&pat, 1);
        let sig_225 = decode_image_signature(&encode_rgb(&pat, ImageFormat::Png)).unwrap();
        let sig_shift = decode_image_signature(&encode_rgb(&pat_shift, ImageFormat::Png)).unwrap();
        assert!(
            verify_visual_duplicate_pair(&sig_225, &sig_shift).is_err(),
            "1px shift fixture must fail strict 0-shift verifier to exercise Section 2.5"
        );
        let near_ctx = DuplicatePairContext {
            same_sec_capture_and_near_dims: true,
            ..base_ctx
        };
        let near_ui_ctx = DuplicatePairContext {
            same_sec_capture_and_near_dims: true,
            domain_a: ContentDomain::GraphicOrDocument,
            domain_b: ContentDomain::GraphicOrDocument,
            ..base_ctx
        };
        let (_, tag_near) = verify_duplicate_pair_advanced(&sig_225, &sig_shift, near_ctx).unwrap();
        assert_eq!(tag_near, Some("동일 시각 미세 리사이즈 사본"));
        assert!(
            verify_duplicate_pair_advanced(&sig_225, &sig_shift, base_ctx).is_err(),
            "without near-dims context, 1px shift on distinct filename must stay rejected"
        );
        assert!(
            verify_duplicate_pair_advanced(&sig_225, &sig_shift, near_ui_ctx).is_err(),
            "GraphicOrDocument must NEVER enter Section 2.5 ±1px shift bypass"
        );

        // Localized small barcode-like edit (high pm, tiny p98) MUST be rejected on near-dims path
        let mut pat_bc = pat.clone();
        for y in 58..70 {
            for x in 58..70 {
                pat_bc.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let sig_bc = decode_image_signature(&encode_rgb(&pat_bc, ImageFormat::Png)).unwrap();
        assert!(verify_duplicate_pair_advanced(&sig_225, &sig_bc, near_ctx).is_err());
    }

    #[test]
    fn test_policy_v6_stack_rules_and_partial_edit_small_mask() {
        let base = make_colorful_pattern(240, 180);
        let sig_base = decode_image_signature(&encode_rgb(&base, ImageFormat::Png)).unwrap();

        // 1. 72h color-filter derivative with asymmetric EXIF (NoSignal) and dH<=1 passes
        let mut filtered = base.clone();
        for p in filtered.pixels_mut() {
            *p = Rgb([
                p[0].saturating_add(12),
                p[1].saturating_add(5),
                p[2].saturating_sub(9),
            ]);
        }
        let mut sig_filt =
            decode_image_signature(&encode_rgb(&filtered, ImageFormat::Png)).unwrap();
        sig_filt.dhash = sig_base.dhash ^ 1;
        let nosig_72h = vec![
            BurstFrameInput {
                asset_id: "ns-1",
                file_name: "IMG_1384.JPG",
                exif_capture_iso: Some("2020-10-25T05:55:19Z"),
                fallback_capture_iso: Some("2020-10-25T05:55:19Z"),
                has_camera_exif: true,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "ns-2",
                file_name: "P20201026_134646634_TEST.JPG",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2020-10-26T04:46:46Z"),
                has_camera_exif: false,
                sig: &sig_filt,
            },
        ];
        let (kind_ns, reason_ns) =
            evaluate_stack_sequence_candidate(&nosig_72h, &HashMap::new()).unwrap();
        assert_eq!(kind_ns, StackCandidateKind::SimilarScene, "{reason_ns}");
        assert!(reason_ns.contains("색감·필터 보정 파생본"), "{reason_ns}");

        // 2. Localized serial masking (high pm, near-zero p98) MUST be rejected from 72h stacking
        //    AND detected by detect_partial_edit_pair across (NaturalPhoto, GraphicOrDocument)
        let mut masked = base.clone();
        for y in 84..94 {
            for x in 110..120 {
                masked.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let sig_masked = decode_image_signature(&encode_rgb(&masked, ImageFormat::Png)).unwrap();
        let sim_mask = compare_signatures(&sig_base, &sig_masked);
        assert!(
            sim_mask.max_patch_mae >= 0.04 && sim_mask.p98_luma_diff <= 0.015,
            "fixture check: pm={}, p98={}",
            sim_mask.max_patch_mae,
            sim_mask.p98_luma_diff
        );
        let masked_72h = vec![
            BurstFrameInput {
                asset_id: "mk-1",
                file_name: "IMG_6835.HEIC",
                exif_capture_iso: Some("2022-07-03T08:49:57Z"),
                fallback_capture_iso: Some("2022-07-03T08:49:57Z"),
                has_camera_exif: true,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "mk-2",
                file_name: "IMG_6859_MASK.JPG",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2022-07-06T03:39:16Z"),
                has_camera_exif: false,
                sig: &sig_masked,
            },
        ];
        assert!(
            evaluate_stack_sequence_candidate(&masked_72h, &HashMap::new()).is_err(),
            "localized serial masking must NOT be auto-stacked by 72h filter derivative rule"
        );

        let pe_msg = detect_partial_edit_pair(
            &sig_base,
            &sig_masked,
            ContentDomain::NaturalPhoto,
            ContentDomain::GraphicOrDocument,
        )
        .expect("small-area masking on HEIC+PNG pair must be flagged");
        assert!(pe_msg.contains("부분 편집·가림 의심"), "{pe_msg}");
        assert!(
            detect_partial_edit_pair(
                &sig_base,
                &sig_masked,
                ContentDomain::GraphicOrDocument,
                ContentDomain::GraphicOrDocument,
            )
            .is_none(),
            "GraphicOrDocument+GraphicOrDocument must never trigger partial-edit detection"
        );

        // 3. 25h same-camera-prefix backup drift passes SimilarScene; Screenshot PNG at 25h stays rejected
        let shifted = shift_image_horizontal(&base, 6);
        let sig_shifted = decode_image_signature(&encode_rgb(&shifted, ImageFormat::Png)).unwrap();
        let cam_25h = vec![
            BurstFrameInput {
                asset_id: "cd-1",
                file_name: "IMG_3117.JPG",
                exif_capture_iso: Some("2021-04-11T13:15:46Z"),
                fallback_capture_iso: Some("2021-04-11T13:15:46Z"),
                has_camera_exif: false,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "cd-2",
                file_name: "IMG_3118.JPG",
                exif_capture_iso: Some("2021-04-12T14:29:34Z"),
                fallback_capture_iso: Some("2021-04-12T14:29:34Z"),
                has_camera_exif: false,
                sig: &sig_shifted,
            },
        ];
        let (kind_cd, reason_cd) =
            evaluate_stack_sequence_candidate(&cam_25h, &HashMap::new()).unwrap();
        assert_eq!(kind_cd, StackCandidateKind::SimilarScene, "{reason_cd}");
        assert!(
            reason_cd.contains("동일 카메라 백업 시각 보정"),
            "{reason_cd}"
        );

        let cam_25h_both_exif = vec![
            BurstFrameInput {
                has_camera_exif: true,
                ..cam_25h[0]
            },
            BurstFrameInput {
                has_camera_exif: true,
                ..cam_25h[1]
            },
        ];
        assert!(
            evaluate_stack_sequence_candidate(&cam_25h_both_exif, &HashMap::new()).is_err(),
            "two trusted camera-EXIF frames 25h apart (non-TZ-aligned) must stay rejected"
        );

        let scr_25h = vec![
            BurstFrameInput {
                asset_id: "sc-1",
                file_name: "IMG_3117.PNG",
                exif_capture_iso: Some("2021-04-11T13:15:46Z"),
                fallback_capture_iso: Some("2021-04-11T13:15:46Z"),
                has_camera_exif: false,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "sc-2",
                file_name: "IMG_3118.PNG",
                exif_capture_iso: Some("2021-04-12T14:29:34Z"),
                fallback_capture_iso: Some("2021-04-12T14:29:34Z"),
                has_camera_exif: false,
                sig: &sig_shifted,
            },
        ];
        assert!(
            evaluate_stack_sequence_candidate(&scr_25h, &HashMap::new()).is_err(),
            "screenshot PNGs 25h apart must stay rejected"
        );

        // 4. 79h high-visual-continuity NaturalPhoto passes SimilarScene (Rule B)
        let mut mild_shift = base.clone();
        for p in mild_shift.pixels_mut() {
            *p = Rgb([
                p[0].saturating_add(16),
                p[1].saturating_add(14),
                p[2].saturating_add(10),
            ]);
        }
        // Add a real localized contrast change so p98 >= 0.05 (not identical copy)
        for y in 40..70 {
            for x in 40..70 {
                let p = mild_shift.get_pixel(x, y);
                mild_shift.put_pixel(
                    x,
                    y,
                    Rgb([
                        p[0].saturating_sub(35),
                        p[1].saturating_sub(35),
                        p[2].saturating_sub(35),
                    ]),
                );
            }
        }
        let sig_mild = decode_image_signature(&encode_rgb(&mild_shift, ImageFormat::Png)).unwrap();
        let high_sim_79h = vec![
            BurstFrameInput {
                asset_id: "hs-1",
                file_name: "IMG_4149.JPG",
                exif_capture_iso: Some("2021-04-09T09:57:16Z"),
                fallback_capture_iso: Some("2021-04-09T09:57:16Z"),
                has_camera_exif: true,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "hs-2",
                file_name: "REEXPORT_4652.JPG",
                exif_capture_iso: None,
                fallback_capture_iso: Some("2021-04-12T17:13:24Z"),
                has_camera_exif: false,
                sig: &sig_mild,
            },
        ];
        let (kind_hs, reason_hs) =
            evaluate_stack_sequence_candidate(&high_sim_79h, &HashMap::new()).unwrap();
        assert_eq!(kind_hs, StackCandidateKind::SimilarScene, "{reason_hs}");
        assert!(
            reason_hs.contains("고유사 자연 사진 백업 시각 보정"),
            "{reason_hs}"
        );

        // 5. Partial edit rejects low exact_bg_ratio (< 0.92) handheld/wave burst noise
        let mut noisy = base.clone();
        for y in 0..180 {
            for x in 0..240 {
                let p = noisy.get_pixel(x, y);
                let delta: i16 = if ((x / 4) + (y / 4)) % 2 == 0 {
                    12
                } else {
                    -12
                };
                noisy.put_pixel(
                    x,
                    y,
                    Rgb([
                        (p[0] as i16 + delta).clamp(0, 255) as u8,
                        (p[1] as i16 + delta).clamp(0, 255) as u8,
                        (p[2] as i16 + delta).clamp(0, 255) as u8,
                    ]),
                );
            }
        }
        for y in 108..124 {
            for x in 148..164 {
                noisy.put_pixel(x, y, Rgb([245, 240, 230]));
            }
        }
        let sig_noisy = decode_image_signature(&encode_rgb(&noisy, ImageFormat::Png)).unwrap();
        assert!(
            detect_partial_edit_pair(
                &sig_base,
                &sig_noisy,
                ContentDomain::NaturalPhoto,
                ContentDomain::NaturalPhoto,
            )
            .is_none(),
            "burst-like background noise with exact_bg_ratio < 0.92 must not trigger partial edit"
        );

        // 6. Medium-sized (~7.5% area) bright white-box mask MUST be detected via median shift
        let mut med_mask = base.clone();
        for y in 68..122 {
            for x in 20..80 {
                med_mask.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let sig_med_mask =
            decode_image_signature(&encode_rgb(&med_mask, ImageFormat::Png)).unwrap();
        let sim_med = compare_signatures(&sig_base, &sig_med_mask);
        let med_msg = detect_partial_edit_pair(
            &sig_base,
            &sig_med_mask,
            ContentDomain::NaturalPhoto,
            ContentDomain::NaturalPhoto,
        )
        .unwrap_or_else(|| {
            panic!(
                "medium ~7.5% white-box mask must be detected (dH={}, corr={}, pm={}, p98={})",
                sim_med.dhash_distance,
                sim_med.rgb_correlation,
                sim_med.max_patch_mae,
                sim_med.p98_luma_diff
            )
        });
        assert!(med_msg.contains("부분 편집·가림 의심"), "{med_msg}");

        // 7. Rule A rejects large counter delta (e.g. IMG_3117 vs IMG_3490, 25h apart)
        // Use a moderate-similarity frame (0.78 <= corr < 0.94) so Rule B cannot match instead of Rule A.
        let mod_shifted = shift_image_horizontal(&base, 18);
        let sig_mod_shifted =
            decode_image_signature(&encode_rgb(&mod_shifted, ImageFormat::Png)).unwrap();
        let sim_mod_shifted = compare_signatures(&sig_base, &sig_mod_shifted);
        assert!(
            sim_mod_shifted.rgb_correlation >= 0.78
                && sim_mod_shifted.rgb_correlation < 0.94
                && sim_mod_shifted.dhash_distance <= 10,
            "expected Rule-A-only moderate similarity fixture: corr={}, dH={}",
            sim_mod_shifted.rgb_correlation,
            sim_mod_shifted.dhash_distance
        );
        let large_delta_25h = vec![
            BurstFrameInput {
                asset_id: "ld-1",
                file_name: "IMG_3117.JPG",
                exif_capture_iso: Some("2021-04-11T13:15:46Z"),
                fallback_capture_iso: Some("2021-04-11T13:15:46Z"),
                has_camera_exif: false,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "ld-2",
                file_name: "IMG_3490.JPG",
                exif_capture_iso: Some("2021-04-12T14:29:34Z"),
                fallback_capture_iso: Some("2021-04-12T14:29:34Z"),
                has_camera_exif: false,
                sig: &sig_mod_shifted,
            },
        ];
        assert!(
            evaluate_stack_sequence_candidate(&large_delta_25h, &HashMap::new()).is_err(),
            "large camera counter delta (373) must NOT be stacked by Rule A"
        );

        // 8. Large filename timestamp gap (1 year) must NOT be bypassed by close EXIF in Rules A/B/72h
        let fn_gap_override = vec![
            BurstFrameInput {
                asset_id: "fg-1",
                file_name: "IMG_20210411_131546.JPG",
                exif_capture_iso: Some("2021-04-11T13:15:46Z"),
                fallback_capture_iso: Some("2021-04-11T13:15:46Z"),
                has_camera_exif: false,
                sig: &sig_base,
            },
            BurstFrameInput {
                asset_id: "fg-2",
                file_name: "IMG_20220411_131546.JPG",
                exif_capture_iso: Some("2021-04-12T13:15:46Z"),
                fallback_capture_iso: Some("2021-04-12T13:15:46Z"),
                has_camera_exif: false,
                sig: &sig_filt,
            },
        ];
        assert!(
            evaluate_stack_sequence_candidate(&fn_gap_override, &HashMap::new()).is_err(),
            "1-year filename timestamp gap must NOT be bypassed by close EXIF"
        );
    }

    #[test]
    fn test_policy_v7_screenshot_blocked_from_stack_and_distinct_candidates() {
        let base_ss = make_colorful_pattern(120, 240);
        let mut diff_ss = base_ss.clone();
        // Create a clear UI/text block difference (max_patch_mae >= 0.12) while keeping high global corr.
        for y in 20..56 {
            for x in 10..110 {
                diff_ss.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let sig_ss_a = decode_image_signature(&encode_rgb(&base_ss, ImageFormat::Png)).unwrap();
        let sig_ss_b = decode_image_signature(&encode_rgb(&diff_ss, ImageFormat::Png)).unwrap();

        // 1. Two UI screenshots 30s apart with similar layout: blocked from stack, accepted as Distinct (Track A)
        let ss_pair = vec![
            BurstFrameInput {
                asset_id: "ss-a",
                file_name: "Screenshot_20250501-100000.png",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_ss_a,
            },
            BurstFrameInput {
                asset_id: "ss-b",
                file_name: "Screenshot_20250501-100030.png",
                exif_capture_iso: Some("2025-05-01T10:00:30Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_ss_b,
            },
        ];
        let stack_res = evaluate_stack_sequence_candidate(&ss_pair, &HashMap::new());
        assert!(
            stack_res.is_err(),
            "GraphicOrDocument pair must NOT enter stack candidates: {stack_res:?}"
        );
        let distinct_res = evaluate_distinct_group_candidate(&ss_pair, &HashMap::new());
        assert!(
            distinct_res
                .as_deref()
                .is_some_and(|r| r.contains("스크린샷·그래픽")),
            "expected Track A distinct screenshot classification, got {distinct_res:?}"
        );

        // 2. Real 1px-shifted high-contrast text/grid PNG screenshot with different filenames:
        // unshifted max_patch_mae >= 0.12, yet ±1px shifted max_patch_mae stays < 0.12 -> HeldBack
        let mut grid_ss = RgbImage::from_pixel(128, 256, Rgb([245, 245, 245]));
        for y in (20..236).step_by(6) {
            for x in 12..116 {
                if (x / 2) % 2 == 0 {
                    grid_ss.put_pixel(x, y, Rgb([20, 20, 20]));
                    grid_ss.put_pixel(x, y + 1, Rgb([20, 20, 20]));
                }
            }
        }
        // In `sig` patch space (64x256 for tall portraits), 1 patch col = 2px in 128px-wide image.
        let grid_ss_shifted = shift_image_horizontal(&grid_ss, 2);
        let sig_grid_a = decode_image_signature(&encode_rgb(&grid_ss, ImageFormat::Png)).unwrap();
        let sig_grid_b =
            decode_image_signature(&encode_rgb(&grid_ss_shifted, ImageFormat::Png)).unwrap();
        let sim_grid = compare_signatures(&sig_grid_a, &sig_grid_b);
        let (shifted_grid_pm, _) = compute_min_shifted_patch_metrics(&sig_grid_a, &sig_grid_b, 1);
        assert!(
            sim_grid.max_patch_mae >= 0.12 && shifted_grid_pm < 0.12,
            "expected real 1px-shifted grid fixture: unshifted_pm={}, shifted_pm={}, corr={}, dH={}",
            sim_grid.max_patch_mae,
            shifted_grid_pm,
            sim_grid.rgb_correlation,
            sim_grid.dhash_distance
        );
        let shifted_ss_pair = vec![
            BurstFrameInput {
                asset_id: "ss-sh1",
                file_name: "Screenshot_20250501-100000.png",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_grid_a,
            },
            BurstFrameInput {
                asset_id: "ss-sh2",
                file_name: "KakaoTalk_20250501_100500.png",
                exif_capture_iso: Some("2025-05-01T10:05:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_grid_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&shifted_ss_pair, &HashMap::new()).is_none(),
            "real ±1px-shifted screenshot must stay HeldBack"
        );

        // 3. Different-day (>= 24h) barcode/gifticon graphics with real local diff (0.045 <= shifted_pm < 0.12)
        let mut barcode_b = base_ss.clone();
        for y in 180..192 {
            for x in 20..60 {
                barcode_b.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let sig_barcode_b =
            decode_image_signature(&encode_rgb(&barcode_b, ImageFormat::Png)).unwrap();
        let sim_barcode = compare_signatures(&sig_ss_a, &sig_barcode_b);
        let (shifted_bc_pm, _) = compute_min_shifted_patch_metrics(&sig_ss_a, &sig_barcode_b, 1);
        assert!(
            shifted_bc_pm >= 0.045,
            "barcode fixture must have real shifted diff >= 0.045, got {shifted_bc_pm}"
        );
        let mut sim_map = HashMap::new();
        sim_map.insert(
            ("bc-1".to_string(), "bc-2".to_string()),
            VisualSimilarity {
                max_patch_mae: 0.06,
                rgb_correlation: 0.99,
                dhash_distance: 0,
                ..sim_barcode
            },
        );
        let barcode_pair = vec![
            BurstFrameInput {
                asset_id: "bc-1",
                file_name: "Screenshot_20250501-100000.png",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_ss_a,
            },
            BurstFrameInput {
                asset_id: "bc-2",
                file_name: "Screenshot_20250503-100000.png",
                exif_capture_iso: Some("2025-05-03T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_barcode_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&barcode_pair, &sim_map)
                .as_deref()
                .is_some_and(|r| r.contains("다른 날 캡처된 그래픽·바코드")),
            "different-day barcode diff must be classified as distinct"
        );

        // 4. Mixed (NaturalPhoto, GraphicOrDocument) pair: must stay protected (None)
        let photo_a = make_colorful_pattern(160, 120);
        let sig_photo_a = decode_image_signature(&encode_rgb(&photo_a, ImageFormat::Jpeg)).unwrap();
        let mixed_pair = vec![
            BurstFrameInput {
                asset_id: "mix-p",
                file_name: "IMG_6835.HEIC",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "mix-g",
                file_name: "IMG_6859.PNG",
                exif_capture_iso: Some("2025-05-04T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_ss_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&mixed_pair, &HashMap::new()).is_none(),
            "mixed NaturalPhoto + GraphicOrDocument pair must never be auto-dismissed"
        );

        // 5. Two unrelated NaturalPhoto images 10 days apart with dHash >= 10 -> accepted by Track B
        let mut photo_b = RgbImage::new(160, 120);
        for y in 0..120u32 {
            for x in 0..160u32 {
                photo_b.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((159 - x) * 5 % 256) as u8,
                        ((y * 9 + x * 2) % 256) as u8,
                        (((119 - y) * 7 + (159 - x) * 3) % 256) as u8,
                    ]),
                );
            }
        }
        let sig_photo_b = decode_image_signature(&encode_rgb(&photo_b, ImageFormat::Jpeg)).unwrap();
        let sim_photos = compare_signatures(&sig_photo_a, &sig_photo_b);
        assert!(sim_photos.dhash_distance >= 10);
        let far_photos = vec![
            BurstFrameInput {
                asset_id: "np-1",
                file_name: "IMG_1001.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "np-2",
                file_name: "IMG_2005.JPG",
                exif_capture_iso: Some("2025-05-11T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&far_photos, &HashMap::new())
                .as_deref()
                .is_some_and(|r| r.contains("다른 시기·다른 장면 사진")),
            "unrelated natural photos 10 days apart must be distinct"
        );

        // 6. Two NaturalPhoto images 25h apart with same camera prefix (e.g. IMG_2841 vs IMG_2782) -> rejected by Track B
        let cam_drift_25h = vec![
            BurstFrameInput {
                asset_id: "cd-1",
                file_name: "IMG_2841.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "cd-2",
                file_name: "IMG_2782.JPG",
                exif_capture_iso: Some("2025-05-02T11:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_photo_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&cam_drift_25h, &HashMap::new()).is_none(),
            "same camera prefix within 7 days (25h) must NOT be dismissed by Track B"
        );

        // 7. Low-variance blank images -> rejected
        let blank = RgbImage::from_pixel(120, 120, Rgb([240, 240, 240]));
        let sig_blank = decode_image_signature(&encode_rgb(&blank, ImageFormat::Png)).unwrap();
        let blank_pair = vec![
            BurstFrameInput {
                asset_id: "bl-1",
                file_name: "Screenshot_20250501-100000.png",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_blank,
            },
            BurstFrameInput {
                asset_id: "bl-2",
                file_name: "Screenshot_20250510-100000.png",
                exif_capture_iso: Some("2025-05-10T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: false,
                sig: &sig_blank,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&blank_pair, &HashMap::new()).is_none(),
            "low-variance blank images must stay HeldBack"
        );

        // 8. Track B rejects 90°-rotated copy saved 10 days later
        let mut rot90 = RgbImage::new(120, 160);
        for y in 0..120u32 {
            for x in 0..160u32 {
                rot90.put_pixel(119 - y, x, *photo_a.get_pixel(x, y));
            }
        }
        let sig_rot90 = decode_image_signature(&encode_rgb(&rot90, ImageFormat::Jpeg)).unwrap();
        let rot_pair = vec![
            BurstFrameInput {
                asset_id: "rot-1",
                file_name: "IMG_1010.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "rot-2",
                file_name: "IMG_2020.JPG",
                exif_capture_iso: Some("2025-05-11T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_rot90,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&rot_pair, &HashMap::new()).is_none(),
            "90-degree rotated copy saved 10 days later must NOT be classified as distinct"
        );

        // 9. Track B rejects cropped copy saved 10 days later
        let mut cropped = RgbImage::new(128, 96);
        for y in 0..96u32 {
            for x in 0..128u32 {
                cropped.put_pixel(x, y, *photo_a.get_pixel(x + 16, y + 12));
            }
        }
        let sig_cropped = decode_image_signature(&encode_rgb(&cropped, ImageFormat::Jpeg)).unwrap();
        let crop_pair = vec![
            BurstFrameInput {
                asset_id: "cr-1",
                file_name: "IMG_1011.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "cr-2",
                file_name: "IMG_2021.JPG",
                exif_capture_iso: Some("2025-05-11T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_cropped,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&crop_pair, &HashMap::new()).is_none(),
            "cropped copy saved 10 days later must NOT be classified as distinct"
        );

        // 10. Track B rejects grayscale/B&W copy & 4-sticker localized edit saved 10 days later
        let mut bw = RgbImage::new(160, 120);
        for y in 0..120u32 {
            for x in 0..160u32 {
                let p = *photo_a.get_pixel(x, y);
                let l = (0.299 * p[0] as f32 + 0.587 * p[1] as f32 + 0.114 * p[2] as f32) as u8;
                bw.put_pixel(x, y, Rgb([l, l, l]));
            }
        }
        let sig_bw = decode_image_signature(&encode_rgb(&bw, ImageFormat::Jpeg)).unwrap();
        let bw_pair = vec![
            BurstFrameInput {
                asset_id: "bw-1",
                file_name: "IMG_1012.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "bw-2",
                file_name: "IMG_2022.JPG",
                exif_capture_iso: Some("2025-05-11T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_bw,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&bw_pair, &HashMap::new()).is_none(),
            "grayscale/color-filtered copy saved 10 days later must NOT be distinct"
        );

        let mut stickers = photo_a.clone();
        for (ox, oy) in [(10u32, 10u32), (120, 10), (10, 90), (120, 90)] {
            for dy in 0..12u32 {
                for dx in 0..12u32 {
                    stickers.put_pixel(ox + dx, oy + dy, Rgb([255, 255, 255]));
                }
            }
        }
        let sig_stickers =
            decode_image_signature(&encode_rgb(&stickers, ImageFormat::Jpeg)).unwrap();
        let sim_stickers = compare_signatures(&sig_photo_a, &sig_stickers);
        let mut st_map = HashMap::new();
        st_map.insert(
            ("st-1".to_string(), "st-2".to_string()),
            VisualSimilarity {
                p98_luma_diff: 0.45,
                chroma_mae: 0.12,
                dhash_distance: 2,
                rgb_correlation: 0.95,
                ..sim_stickers
            },
        );
        let sticker_pair = vec![
            BurstFrameInput {
                asset_id: "st-1",
                file_name: "IMG_1013.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "st-2",
                file_name: "IMG_2023.JPG",
                exif_capture_iso: Some("2025-05-11T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_stickers,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&sticker_pair, &st_map).is_none(),
            "4-sticker localized edit must NOT be classified as distinct solely by chroma/p98"
        );

        // 11. Conflicting EXIF (0s gap) vs export filename (14d gap) uses conservative min -> None
        let conflict_ts = vec![
            BurstFrameInput {
                asset_id: "cf-1",
                file_name: "IMG_20250501_100000.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "cf-2",
                file_name: "KakaoTalk_20250515_180000.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&conflict_ts, &HashMap::new()).is_none(),
            "conflicting 0s EXIF vs 14d export filename must use min and stay HeldBack"
        );

        // 12. UTC EXIF vs LocalWallClock filename 20h apart -> 6h after 14h TZ margin -> None
        let tz_mixed = vec![
            BurstFrameInput {
                asset_id: "tz-1",
                file_name: "photo_a.jpg",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "tz-2",
                file_name: "IMG_20250502_060000.JPG",
                exif_capture_iso: None,
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&tz_mixed, &HashMap::new()).is_none(),
            "UTC EXIF vs LocalWallClock filename 20h apart must apply 14h TZ margin and stay HeldBack"
        );

        // 13. 3-asset group containing [photo_a, partial_edit_of_a, photo_b] -> None
        let three_with_pe = vec![
            BurstFrameInput {
                asset_id: "t3-1",
                file_name: "IMG_1001.JPG",
                exif_capture_iso: Some("2025-05-01T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_a,
            },
            BurstFrameInput {
                asset_id: "t3-2",
                file_name: "IMG_1500.JPG",
                exif_capture_iso: Some("2025-05-05T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_stickers,
            },
            BurstFrameInput {
                asset_id: "t3-3",
                file_name: "IMG_2005.JPG",
                exif_capture_iso: Some("2025-05-15T10:00:00Z"),
                fallback_capture_iso: None,
                has_camera_exif: true,
                sig: &sig_photo_b,
            },
        ];
        assert!(
            evaluate_distinct_group_candidate(&three_with_pe, &HashMap::new()).is_none(),
            "3-asset group containing an edited pair must NOT enter DistinctCandidate"
        );
    }
}
