use super::dto::*;
use crate::router::{
    extract_timestamp_from_filename, extract_timestamp_from_filename_detailed, inspect_file_path,
    replace_or_append_extension, DetectedFileKind, TargetRouter,
};
use base64::Engine as _;
use chrono::{DateTime, FixedOffset};
use std::collections::{HashMap, HashSet};
use std::path::Path;

pub fn is_utc_or_empty_tz(tz: Option<&str>) -> bool {
    let Some(s) = tz.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    matches!(
        s.to_ascii_lowercase().as_str(),
        "utc"
            | "utc+0"
            | "utc-0"
            | "utc+00:00"
            | "utc-00:00"
            | "gmt"
            | "etc/utc"
            | "+00:00"
            | "-00:00"
            | "z"
    )
}

pub fn decode_immich_checksum_to_hex(checksum: Option<&str>) -> Option<String> {
    let raw = checksum?.trim();
    if raw.is_empty() {
        return None;
    }
    if raw.len() == 40 && raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Some(raw.to_ascii_lowercase());
    }
    if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(raw) {
        if decoded.len() == 20 {
            return Some(hex::encode(decoded));
        }
    }
    None
}

pub fn format_quality_tier(filename: &str) -> u8 {
    let ext = Path::new(filename.trim())
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "dng" | "cr2" | "cr3" | "nef" | "arw" | "orf" | "rw2" | "pef" | "raf" => 4,
        "heic" | "heif" | "avif" => 3,
        "png" | "tif" | "tiff" | "bmp" => 2,
        "jpg" | "jpeg" | "webp" | "gif" => 1,
        _ => 0,
    }
}

fn extract_basename(filename: &str) -> &str {
    filename
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim()
}

fn is_valid_alnum_extension(ext: &str) -> bool {
    !ext.is_empty()
        && !ext.eq_ignore_ascii_case("null")
        && ext.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Returns true if `stem` matches Apple's canonical iPhone camera stem `IMG_<4..=5 digits>` (case-insensitive).
pub fn is_iphone_original_stem(stem: &str) -> bool {
    let Some(prefix) = stem.get(..4) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case("IMG_") {
        return false;
    }
    let digits = &stem[4..];
    (4..=5).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Extracts and normalizes a canonical `IMG_<4..=5 digits>` stem from a filename or stem-only string.
pub fn extract_canonical_iphone_stem(filename: &str) -> Option<String> {
    let name = extract_basename(filename);
    if name.is_empty() {
        return None;
    }
    let stem = match name.split_once('.') {
        Some((s, ext)) => {
            if !is_valid_alnum_extension(ext) {
                return None;
            }
            s
        }
        None => name,
    };
    if is_iphone_original_stem(stem) {
        Some(format!("IMG_{}", &stem[4..]))
    } else {
        None
    }
}

/// Returns true if `ext` (case-insensitive, without leading dot) is a recognized photo/video media extension.
pub fn is_known_media_extension(ext: &str) -> bool {
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "dng"
            | "cr2"
            | "cr3"
            | "nef"
            | "arw"
            | "orf"
            | "rw2"
            | "pef"
            | "raf"
            | "heic"
            | "heif"
            | "heics"
            | "avif"
            | "jxl"
            | "png"
            | "tif"
            | "tiff"
            | "bmp"
            | "jpg"
            | "jpeg"
            | "webp"
            | "gif"
            | "mov"
            | "mp4"
            | "m4v"
            | "3gp"
            | "mkv"
            | "avi"
            | "webm"
            | "mts"
            | "m2ts"
            | "mpg"
            | "mpeg"
            | "wmv"
            | "flv"
    )
}

/// Returns true if two extensions represent the same media format (case-insensitive, e.g. `jpg`/`jpeg`).
pub fn extensions_equivalent(a: &str, b: &str) -> bool {
    let la = a.to_ascii_lowercase();
    let lb = b.to_ascii_lowercase();
    la == lb
        || matches!(
            (la.as_str(), lb.as_str()),
            ("jpg", "jpeg")
                | ("jpeg", "jpg")
                | ("tif", "tiff")
                | ("tiff", "tif")
                | ("heic", "heif")
                | ("heif", "heic")
        )
}

/// Validates and extracts the Winner's filename extension, guarding against non-extension dot tokens
/// and mismatches against `original_path`.
pub fn resolve_winner_extension(winner: &ImmichDuplicateAssetDto) -> Option<String> {
    let name = extract_basename(&winner.original_file_name);
    let (_, ext) = name.rsplit_once('.')?;
    if !is_valid_alnum_extension(ext) {
        return None;
    }

    if let Some(path_ext) = winner
        .original_path
        .as_deref()
        .map(extract_basename)
        .and_then(|base| base.rsplit_once('.'))
        .map(|(_, e)| e.trim())
        .filter(|e| !e.is_empty() && e.bytes().all(|b| b.is_ascii_alphanumeric()))
    {
        if !extensions_equivalent(ext, path_ext) {
            return None;
        }
    } else if !is_known_media_extension(ext) {
        return None;
    }

    Some(ext.to_string())
}

/// Computes the absorbed canonical iPhone `originalFileName` for a merge plan, preserving the Winner's
/// extension when present and returning `None` if the Winner already has a canonical iPhone name or
/// no verified Loser carries one.
pub fn resolve_absorbed_iphone_filename(
    winner: &ImmichDuplicateAssetDto,
    losers: &[ImmichDuplicateAssetDto],
) -> Option<String> {
    if extract_canonical_iphone_stem(&winner.original_file_name).is_some() {
        return None;
    }
    let loser_stem = losers
        .iter()
        .find_map(|l| extract_canonical_iphone_stem(&l.original_file_name))?;

    let winner_base = extract_basename(&winner.original_file_name);

    let candidate = if winner_base.contains('.') {
        let winner_ext = resolve_winner_extension(winner)?;
        format!("{}.{}", loser_stem, winner_ext)
    } else {
        loser_stem
    };

    if candidate == winner_base {
        None
    } else {
        Some(candidate)
    }
}

/// Returns true if `filename` matches Apple's canonical iPhone camera naming format:
/// `IMG_<4..=5 digits>.<ext>` (case-insensitive, e.g. `IMG_9112.HEIC`, `img_0480.mov`).
/// Excludes cloud-suffixed duplicates (`IMG_9112+1.heic`, `IMG_9112 (1).heic`), edited copies
/// (`IMG_E9112.heic`), and date/timestamp tokens (`IMG_20231025.jpg`, `20231025_141230.heic`).
pub fn is_iphone_original_filename(filename: &str) -> bool {
    let name = extract_basename(filename);
    let Some((stem, ext)) = name.split_once('.') else {
        return false;
    };
    is_valid_alnum_extension(ext) && is_iphone_original_stem(stem)
}

fn is_exact_hour_tz_offset(diff_secs: i64) -> bool {
    (3540..=14 * 3600 + 60).contains(&diff_secs) && ((diff_secs + 60) % 3600) <= 120
}

fn is_plausible_capture_dt(dt: &DateTime<FixedOffset>) -> bool {
    let ts = dt.timestamp();
    // Reject <= 1980-01-02
    if ts <= 315_619_200 {
        return false;
    }
    // Reject bogus 1999-11-30 and 2000-01-01T00:00:00Z default placeholders
    if (943_920_000..=944_006_400).contains(&ts) || ts == 946_684_800 {
        return false;
    }
    true
}

fn parse_plausible_dt(raw: Option<&str>) -> Option<(String, DateTime<FixedOffset>)> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let dt = DateTime::parse_from_rfc3339(s).ok()?;
    if !is_plausible_capture_dt(&dt) {
        return None;
    }
    Some((s.to_string(), dt))
}

fn asset_primary_capture_dt(
    asset: &ImmichDuplicateAssetDto,
) -> Option<(String, DateTime<FixedOffset>)> {
    if let Some(parsed) = asset
        .exif_info
        .as_ref()
        .and_then(|e| parse_plausible_dt(e.date_time_original.as_deref()))
    {
        return Some(parsed);
    }
    if let Some(fn_iso) = extract_timestamp_from_filename(&asset.original_file_name) {
        if let Some(parsed) = parse_plausible_dt(Some(&fn_iso)) {
            return Some(parsed);
        }
    }
    if let Some(parsed) = parse_plausible_dt(asset.file_created_at.as_deref()) {
        return Some(parsed);
    }
    parse_plausible_dt(asset.file_modified_at.as_deref())
}

pub fn has_camera_exif(asset: &ImmichDuplicateAssetDto) -> bool {
    let Some(exif) = asset.exif_info.as_ref() else {
        return false;
    };
    exif.make
        .as_deref()
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
        || exif
            .model
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
        || exif
            .lens_model
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
}

pub fn asset_pixel_count(asset: &ImmichDuplicateAssetDto) -> u128 {
    let Some(exif) = asset.exif_info.as_ref() else {
        return 0;
    };
    match (exif.exif_image_width, exif.exif_image_height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => (w as u128).saturating_mul(h as u128),
        _ => 0,
    }
}

pub fn parse_immich_duration_secs(raw: Option<&str>) -> Option<f64> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let parts: Vec<&str> = s.split(':').collect();
    let secs = match parts.len() {
        1 => parts[0].parse::<f64>().ok()?,
        2 => {
            let m = parts[0].parse::<f64>().ok()?;
            let sec = parts[1].parse::<f64>().ok()?;
            m * 60.0 + sec
        }
        3 => {
            let h = parts[0].parse::<f64>().ok()?;
            let m = parts[1].parse::<f64>().ok()?;
            let sec = parts[2].parse::<f64>().ok()?;
            h * 3600.0 + m * 60.0 + sec
        }
        _ => return None,
    };
    if secs.is_finite() && secs > 0.0 {
        Some(secs)
    } else {
        None
    }
}

pub fn is_locked_asset(asset: &ImmichDuplicateAssetDto) -> bool {
    asset
        .visibility
        .as_deref()
        .map(|v| v.trim().eq_ignore_ascii_case("locked"))
        .unwrap_or(false)
}

pub fn asset_stack_id(asset: &ImmichDuplicateAssetDto) -> Option<&str> {
    asset
        .stack
        .as_ref()
        .map(|s| s.id.trim())
        .filter(|s| !s.is_empty())
}

fn has_non_empty_thumbhash(asset: &ImmichDuplicateAssetDto) -> bool {
    asset
        .thumbhash
        .as_deref()
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
}

pub fn evaluate_duplicate_group(group: &ImmichDuplicateGroupDto) -> DuplicateGroupEvaluation {
    let active_assets: Vec<ImmichDuplicateAssetDto> = group
        .assets
        .iter()
        .filter(|a| {
            !a.is_trashed && !a.id.trim().is_empty() && !is_hidden_asset(a) && !is_locked_asset(a)
        })
        .cloned()
        .collect();

    if active_assets.len() < 2 {
        return DuplicateGroupEvaluation::SkippedInsufficientAssets;
    }

    let group_max_px: u128 = active_assets
        .iter()
        .filter(|a| !a.is_offline)
        .map(asset_pixel_count)
        .max()
        .unwrap_or(0);
    let effective_max_px = if group_max_px > 0 {
        group_max_px
    } else {
        active_assets
            .iter()
            .map(asset_pixel_count)
            .max()
            .unwrap_or(0)
    };

    let group_max_dur: f64 = active_assets
        .iter()
        .filter(|a| !a.is_offline)
        .filter_map(|a| parse_immich_duration_secs(a.duration.as_deref()))
        .fold(0.0f64, f64::max);
    let effective_max_dur = if group_max_dur > 0.0 {
        group_max_dur
    } else {
        active_assets
            .iter()
            .filter_map(|a| parse_immich_duration_secs(a.duration.as_deref()))
            .fold(0.0f64, f64::max)
    };

    let asset_file_size = |a: &ImmichDuplicateAssetDto| -> i64 {
        a.exif_info
            .as_ref()
            .and_then(|e| e.file_size_in_byte)
            .unwrap_or(0)
            .max(0)
    };

    let quality_key = |a: &ImmichDuplicateAssetDto| {
        let online = !a.is_offline;
        let px = asset_pixel_count(a);
        let tier = format_quality_tier(&a.original_file_name);
        let is_raw = tier == 4;
        // Protect RAW originals when EXIF dimensions are missing (0) or within 15% of group max pixels
        let raw_priority = is_raw
            && (px == 0
                || effective_max_px == 0
                || px.saturating_mul(100) >= effective_max_px.saturating_mul(85));
        // Treat pixel counts within 5% of group max as equivalent so format quality tier breaks ties
        let near_max_res = px > 0
            && (effective_max_px == 0
                || px.saturating_mul(100) >= effective_max_px.saturating_mul(95));
        let tier_if_near = if near_max_res { tier } else { 0 };
        // Treat AAC-padded duration differences (<=0.25s, or <=0.5s & <=5%) as equivalent so
        // compressed cloud re-encodes (+0.05..+0.07s) never beat higher-bitrate originals on duration.
        let dur_opt = parse_immich_duration_secs(a.duration.as_deref());
        let near_max_duration = match dur_opt {
            Some(d) if effective_max_dur > 0.0 => {
                let gap = (effective_max_dur - d).max(0.0);
                gap <= 0.25 || (gap <= 0.5 && (gap / effective_max_dur) <= 0.05)
            }
            _ => effective_max_dur == 0.0,
        };
        let cam = has_camera_exif(a);
        (
            online,
            raw_priority,
            near_max_res,
            tier_if_near,
            px,
            near_max_duration,
            tier,
            cam,
        )
    };

    let quality_keys: Vec<_> = active_assets.iter().map(&quality_key).collect();
    // Aggregate `(peer_max_size, peer_has_thumb)` per quality bucket in O(n) so lower-tier
    // larger files (e.g. bloated JPGs) never skew HEIC peer thresholds, and a `thumbhash: None`
    // candidate cannot beat a healthy thumbnailed peer via filename priority.
    let mut peer_stats: HashMap<_, (i64, bool)> = HashMap::with_capacity(active_assets.len());
    for (asset, qk) in active_assets.iter().zip(quality_keys.iter()) {
        let size = asset_file_size(asset);
        let has_thumb = has_non_empty_thumbhash(asset);
        let entry = peer_stats.entry(*qk).or_insert((0, false));
        if size > entry.0 {
            entry.0 = size;
        }
        entry.1 |= has_thumb;
    }

    let keys: Vec<_> = active_assets
        .iter()
        .zip(quality_keys.into_iter())
        .map(|(a, qk)| {
            let size = asset_file_size(a);
            let duration_ds =
                (parse_immich_duration_secs(a.duration.as_deref()).unwrap_or(0.0) * 10.0).round()
                    as u64;
            let has_thumb = has_non_empty_thumbhash(a);
            let (peer_max_size, peer_has_thumb) =
                peer_stats.get(&qk).copied().unwrap_or((0, false));
            // Among peer assets tied on quality/format/EXIF, treat file sizes within 5% of the peer
            // maximum as equivalent so canonical iPhone filenames (`IMG_1234.HEIC`) win over renamed
            // copies with minor metadata-only size drift, without letting heavily recompressed or
            // broken (`thumbhash: None`) files override healthy originals.
            let near_max_size = peer_max_size == 0
                || (size as u128).saturating_mul(100) >= (peer_max_size as u128).saturating_mul(95);
            let thumb_ok = !peer_has_thumb || has_thumb;
            let iphone_if_near_size =
                thumb_ok && near_max_size && is_iphone_original_filename(&a.original_file_name);
            let live = a
                .live_photo_video_id
                .as_deref()
                .map(|s| !s.trim().is_empty())
                .unwrap_or(false);
            // Keep `has_thumb` as a late tiebreaker so temporary `thumbhash: null` on healthy RAW/hi-res
            // originals never demotes them below low-res copies.
            (
                qk,
                iphone_if_near_size,
                size,
                duration_ds,
                has_thumb,
                live,
                a.is_favorite,
            )
        })
        .collect();
    let mut keyed: Vec<_> = keys.into_iter().zip(active_assets).collect();
    keyed.sort_by(|(ka, a), (kb, b)| kb.cmp(ka).then_with(|| a.id.cmp(&b.id)));

    let mut sorted: Vec<ImmichDuplicateAssetDto> = keyed.into_iter().map(|(_, a)| a).collect();
    let winner = sorted.remove(0);
    let losers = sorted;
    build_duplicate_merge_plan_with_winner(group.duplicate_id.clone(), winner, losers)
}

/// Builds a merge plan for a pre-selected `winner` and filtered `losers` without re-ranking the winner.
/// Used for partial-hold groups so dropping held-back losers can never flip the winner.
pub fn build_duplicate_merge_plan_with_winner(
    duplicate_id: String,
    winner: ImmichDuplicateAssetDto,
    losers: Vec<ImmichDuplicateAssetDto>,
) -> DuplicateGroupEvaluation {
    if winner.is_trashed
        || winner.id.trim().is_empty()
        || is_hidden_asset(&winner)
        || is_locked_asset(&winner)
    {
        return DuplicateGroupEvaluation::SkippedInsufficientAssets;
    }

    let losers: Vec<ImmichDuplicateAssetDto> = losers
        .into_iter()
        .filter(|a| {
            !a.is_trashed
                && !a.id.trim().is_empty()
                && a.id != winner.id
                && !is_hidden_asset(a)
                && !is_locked_asset(a)
        })
        .collect();

    if losers.is_empty() {
        return DuplicateGroupEvaluation::SkippedInsufficientAssets;
    }

    // 1. Collect candidate timestamps across 3 tiers:
    // Tier 1: EXIF dateTimeOriginal (paired with asset's non-UTC timeZone and camera-EXIF flag)
    // Tier 2: Filename embedded timestamp (always tz = None since filename parser outputs UTC Z, plus has_time flag)
    // Tier 3: fileCreatedAt / fileModifiedAt
    let mut tier1_exif: Vec<(String, DateTime<FixedOffset>, Option<String>, bool)> = Vec::new();
    let mut tier2_filename: Vec<(String, DateTime<FixedOffset>, bool)> = Vec::new();
    let mut tier3_file: Vec<(String, DateTime<FixedOffset>, Option<String>)> = Vec::new();

    for asset in std::iter::once(&winner).chain(losers.iter()) {
        let non_utc_tz = asset
            .exif_info
            .as_ref()
            .and_then(|e| e.time_zone.as_deref())
            .map(str::trim)
            .filter(|s| !is_utc_or_empty_tz(Some(s)))
            .map(str::to_string);
        let asset_has_cam = has_camera_exif(asset);

        if let Some(exif) = asset.exif_info.as_ref() {
            if let Some((iso, dt)) = parse_plausible_dt(exif.date_time_original.as_deref()) {
                tier1_exif.push((iso, dt, non_utc_tz.clone(), asset_has_cam));
            }
        }
        if let Some((fn_iso, has_time)) =
            extract_timestamp_from_filename_detailed(&asset.original_file_name)
        {
            if let Some((iso, dt)) = parse_plausible_dt(Some(&fn_iso)) {
                tier2_filename.push((iso, dt, has_time));
            }
        }
        if let Some((iso, dt)) = parse_plausible_dt(asset.file_created_at.as_deref()) {
            tier3_file.push((iso, dt, non_utc_tz.clone()));
        }
        if let Some((iso, dt)) = parse_plausible_dt(asset.file_modified_at.as_deref()) {
            tier3_file.push((iso, dt, non_utc_tz));
        }
    }

    let min_t1 = tier1_exif
        .iter()
        .min_by_key(|(_, dt, _, _)| dt.timestamp())
        .cloned();
    let min_t2_with_time = tier2_filename
        .iter()
        .filter(|(_, _, has_time)| *has_time)
        .min_by_key(|(_, dt, _)| dt.timestamp())
        .cloned();
    let min_t2_any = tier2_filename
        .iter()
        .min_by_key(|(_, dt, _)| dt.timestamp())
        .cloned();
    let min_t3 = tier3_file
        .iter()
        .min_by_key(|(_, dt, _)| dt.timestamp())
        .cloned();

    // Prefer Tier 1 EXIF timestamp unless Tier 2/Tier 3 is > 24 hours older (rescuing a backup-date-corrupted EXIF).
    // Guard: do not allow a date-only 8-digit filename token (no HHMMSS) to override a real camera EXIF timestamp,
    // while still allowing a full YYYYMMDD_HHMMSS filename token to rescue a corrupted camera EXIF.
    let best_from_camera_exif = min_t1.as_ref().map(|(_, _, _, cam)| *cam).unwrap_or(false);
    let mut best_date_candidate: Option<(String, DateTime<FixedOffset>, Option<String>)> = min_t1
        .map(|(iso, dt, tz, _)| (iso, dt, tz))
        .or_else(|| {
            min_t2_with_time
                .as_ref()
                .or(min_t2_any.as_ref())
                .map(|(iso, dt, _)| (iso.clone(), *dt, None))
        })
        .or_else(|| min_t3.clone());

    let t2_override_candidate = if best_from_camera_exif {
        min_t2_with_time
    } else {
        min_t2_any
    };
    if let Some((t2_iso, t2_dt, _)) = t2_override_candidate {
        if let Some((_, ref current_best_dt, _)) = best_date_candidate {
            if current_best_dt.timestamp() - t2_dt.timestamp() > 86_400 {
                best_date_candidate = Some((t2_iso, t2_dt, None));
            }
        }
    }
    if let Some((t3_iso, t3_dt, t3_tz)) = min_t3 {
        if let Some((_, ref current_best_dt, _)) = best_date_candidate {
            if current_best_dt.timestamp() - t3_dt.timestamp() > 86_400 {
                best_date_candidate = Some((t3_iso, t3_dt, t3_tz));
            }
        }
    }

    let winner_current_dt = asset_primary_capture_dt(&winner);
    let winner_has_exif_dt = winner
        .exif_info
        .as_ref()
        .and_then(|e| parse_plausible_dt(e.date_time_original.as_deref()))
        .is_some();
    let winner_tz = winner
        .exif_info
        .as_ref()
        .and_then(|e| e.time_zone.as_deref())
        .map(str::trim)
        .filter(|s| !is_utc_or_empty_tz(Some(s)))
        .map(str::to_string);

    let mut merged_date_time_original: Option<String> = None;
    let mut merged_time_zone: Option<String> = None;

    if let Some((best_iso, best_dt, best_tz)) = best_date_candidate {
        let should_update = match winner_current_dt {
            None => true,
            Some((_, ref w_dt)) => {
                let diff_secs = (w_dt.timestamp() - best_dt.timestamp()).abs();
                let is_older = w_dt.timestamp() - best_dt.timestamp() > 1;
                // 9-hour (or 1..=14h exact hour) UTC timezone shift guard
                let best_tz_missing_or_utc = is_utc_or_empty_tz(best_tz.as_deref())
                    && best_dt.offset().local_minus_utc() == 0;
                let winner_has_non_utc_tz =
                    winner_tz.is_some() || w_dt.offset().local_minus_utc() != 0;
                let is_tz_offset_artifact = (winner_has_non_utc_tz
                    || (has_camera_exif(&winner) && winner_has_exif_dt))
                    && best_tz_missing_or_utc
                    && is_exact_hour_tz_offset(diff_secs);

                is_older && !is_tz_offset_artifact
            }
        };

        if should_update {
            merged_date_time_original = Some(best_iso);
            if let Some(tz) = best_tz.filter(|s| !is_utc_or_empty_tz(Some(s))) {
                merged_time_zone = Some(tz);
            }
        }
    }

    if merged_time_zone.is_none() && winner_tz.is_none() {
        merged_time_zone = losers.iter().find_map(|l| {
            l.exif_info
                .as_ref()
                .and_then(|e| e.time_zone.as_deref())
                .map(str::trim)
                .filter(|s| !is_utc_or_empty_tz(Some(s)))
                .map(str::to_string)
        });
    }

    let merged_is_favorite = if !winner.is_favorite && losers.iter().any(|l| l.is_favorite) {
        Some(true)
    } else {
        None
    };

    // Timeline-first policy: never push an active timeline Winner into archive because a Loser was archived.
    let merged_visibility: Option<String> = None;

    let has_valid_gps = |asset: &ImmichDuplicateAssetDto| -> Option<(f64, f64)> {
        let exif = asset.exif_info.as_ref()?;
        let lat = exif.latitude?;
        let lon = exif.longitude?;
        if !lat.is_finite() || !lon.is_finite() {
            return None;
        }
        if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
            return None;
        }
        if lat.abs() < 1e-6 && lon.abs() < 1e-6 {
            return None;
        }
        Some((lat, lon))
    };

    let (merged_lat, merged_lon) = if has_valid_gps(&winner).is_none() {
        losers
            .iter()
            .find_map(has_valid_gps)
            .map(|(lat, lon)| (Some(lat), Some(lon)))
            .unwrap_or((None, None))
    } else {
        (None, None)
    };

    let winner_desc = winner
        .exif_info
        .as_ref()
        .and_then(|e| e.description.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut extra_descs: Vec<String> = Vec::new();
    for loser in &losers {
        if let Some(ld) = loser
            .exif_info
            .as_ref()
            .and_then(|e| e.description.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let already_in_winner = winner_desc.map(|wd| wd.contains(ld)).unwrap_or(false);
            let already_added = extra_descs.iter().any(|d| d == ld || d.contains(ld));
            if !already_in_winner && !already_added {
                extra_descs.push(ld.to_string());
            }
        }
    }
    let merged_description = if extra_descs.is_empty() {
        None
    } else if let Some(wd) = winner_desc {
        Some(format!("{}\n\n{}", wd, extra_descs.join("\n\n")))
    } else {
        Some(extra_descs.join("\n\n"))
    };

    let winner_rating = winner
        .exif_info
        .as_ref()
        .and_then(|e| e.rating)
        .unwrap_or(0);
    let max_loser_rating = losers
        .iter()
        .filter_map(|l| l.exif_info.as_ref().and_then(|e| e.rating))
        .max()
        .unwrap_or(0);
    let merged_rating = if max_loser_rating > winner_rating && max_loser_rating > 0 {
        Some(max_loser_rating)
    } else {
        None
    };

    let winner_live_id = winner
        .live_photo_video_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let merged_live_photo_video_id = if winner_live_id.is_none() {
        losers.iter().find_map(|l| {
            l.live_photo_video_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
    } else {
        None
    };

    let protected_live_video_id = winner_live_id
        .as_deref()
        .or(merged_live_photo_video_id.as_deref());

    let mut loser_ids: Vec<String> = Vec::new();
    let mut loser_ids_to_unlink_live_video: Vec<String> = Vec::new();
    let mut seen_trash_ids: HashSet<String> = HashSet::new();
    seen_trash_ids.insert(winner.id.clone());
    if let Some(vid) = protected_live_video_id {
        seen_trash_ids.insert(vid.to_string());
    }

    for loser in &losers {
        if seen_trash_ids.insert(loser.id.clone()) {
            loser_ids.push(loser.id.clone());
        }
        if let Some(l_vid) = loser
            .live_photo_video_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if Some(l_vid) == protected_live_video_id {
                loser_ids_to_unlink_live_video.push(loser.id.clone());
            } else if seen_trash_ids.insert(l_vid.to_string()) {
                loser_ids.push(l_vid.to_string());
            }
        }
    }

    let existing_winner_tags: HashSet<String> = winner
        .tags
        .iter()
        .map(|t| t.id.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let mut tag_ids_to_add = Vec::new();
    let mut seen_tags = existing_winner_tags;
    for loser in &losers {
        for tag in &loser.tags {
            let tid = tag.id.trim();
            if !tid.is_empty() && seen_tags.insert(tid.to_string()) {
                tag_ids_to_add.push(tid.to_string());
            }
        }
    }

    let metadata_update = AssetMetadataUpdateRequest {
        ids: vec![winner.id.clone()],
        date_time_original: merged_date_time_original,
        time_zone: merged_time_zone,
        is_favorite: merged_is_favorite,
        visibility: merged_visibility,
        latitude: merged_lat,
        longitude: merged_lon,
        description: merged_description,
        rating: merged_rating,
    };

    let merged_original_file_name = resolve_absorbed_iphone_filename(&winner, &losers);

    DuplicateGroupEvaluation::Merge(Box::new(DuplicateMergePlan {
        duplicate_id,
        winner,
        losers,
        loser_ids,
        loser_ids_to_unlink_live_video,
        metadata_update,
        merged_live_photo_video_id,
        merged_original_file_name,
        tag_ids_to_add,
    }))
}

pub fn resolve_upload_filename_and_mime(
    file_path: &Path,
    filename: &str,
) -> (String, Option<&'static str>) {
    let Ok(Some(DetectedFileKind::Media { ext, mime, .. })) = inspect_file_path(file_path) else {
        return (filename.to_string(), None);
    };

    if TargetRouter::has_null_extension(filename)
        || TargetRouter::is_livephoto_archive_name(filename)
    {
        return (replace_or_append_extension(filename, ext), Some(mime));
    }

    let current_ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();

    let is_equivalent_ext = current_ext == ext
        || (ext == "jpg" && current_ext == "jpeg")
        || (ext == "tif" && current_ext == "tiff")
        || (ext == "heic" && current_ext == "heif");

    let final_name = if is_equivalent_ext {
        filename.to_string()
    } else {
        replace_or_append_extension(filename, ext)
    };

    (final_name, Some(mime))
}

pub fn is_valid_immich_asset_id_candidate(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed == "existing_immich_asset"
        || trimmed == "immich_uploaded_id"
        || trimmed.starts_with('/')
    {
        return None;
    }
    Some(trimmed)
}

pub fn normalized_asset_media_kind(asset: &ImmichDuplicateAssetDto) -> &'static str {
    if let Some(ref t) = asset.asset_type {
        let upper = t.trim().to_ascii_uppercase();
        if upper == "VIDEO" {
            return "VIDEO";
        }
        if upper == "IMAGE" {
            return "IMAGE";
        }
        if upper == "AUDIO" {
            return "AUDIO";
        }
    }
    let ext = Path::new(asset.original_file_name.trim())
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default();
    if TargetRouter::is_video_extension(ext) {
        "VIDEO"
    } else {
        "IMAGE"
    }
}

pub fn is_hidden_asset(asset: &ImmichDuplicateAssetDto) -> bool {
    asset
        .visibility
        .as_deref()
        .map(|v| v.trim().eq_ignore_ascii_case("hidden"))
        .unwrap_or(false)
        || asset.is_visible == Some(false)
}

pub fn is_broken_asset_candidate(asset: &ImmichDuplicateAssetDto) -> bool {
    if asset.is_trashed || asset.id.trim().is_empty() || is_hidden_asset(asset) {
        return false;
    }
    if asset.is_offline {
        return true;
    }
    if asset
        .thumbhash
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .is_empty()
    {
        return true;
    }
    if normalized_asset_media_kind(asset) == "IMAGE" {
        let missing_dims = asset
            .exif_info
            .as_ref()
            .map(|e| e.exif_image_width.unwrap_or(0) <= 0 || e.exif_image_height.unwrap_or(0) <= 0)
            .unwrap_or(true);
        if missing_dims {
            return true;
        }
    }
    false
}

pub fn is_restorable_trashed_livephoto_mov(asset: &ImmichDuplicateAssetDto) -> bool {
    asset.is_trashed
        && !asset.id.trim().is_empty()
        && normalized_asset_media_kind(asset) == "VIDEO"
        && asset
            .original_file_name
            .trim()
            .to_ascii_lowercase()
            .ends_with(".mov")
}

pub fn normalize_filename_stem(filename: &str) -> String {
    let trimmed = filename.trim();
    let raw_stem = Path::new(trimmed)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(trimmed);
    let mut stem = raw_stem.trim().to_ascii_lowercase();
    loop {
        if let Some(pos) = stem.rfind('+') {
            let digits = &stem[pos + 1..];
            if pos > 0 && !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                stem.truncate(pos);
                continue;
            }
        }
        if stem.ends_with(')') {
            if let Some(pos) = stem.rfind('(') {
                let digits = &stem[pos + 1..stem.len() - 1];
                let prefix_trimmed = stem[..pos].trim_end();
                if !prefix_trimmed.is_empty()
                    && (1..=3).contains(&digits.len())
                    && !digits.starts_with('0')
                    && digits.bytes().all(|b| b.is_ascii_digit())
                {
                    let new_len = prefix_trimmed.len();
                    stem.truncate(new_len);
                    continue;
                }
            }
        }
        break;
    }
    stem.trim().to_string()
}

pub fn asset_capture_epoch_secs(asset: &ImmichDuplicateAssetDto) -> Option<i64> {
    asset_primary_capture_dt(asset).map(|(_, dt)| dt.timestamp())
}

pub fn asset_capture_iso(asset: &ImmichDuplicateAssetDto) -> Option<String> {
    asset_primary_capture_dt(asset).map(|(iso, _)| iso)
}

/// Returns strictly the EXIF `dateTimeOriginal` timestamp without falling back to filename or
/// `fileCreatedAt`/`fileModifiedAt` (which reflect cloud upload or save timestamps on EXIF-stripped copies).
pub fn asset_exif_capture_iso(asset: &ImmichDuplicateAssetDto) -> Option<String> {
    asset
        .exif_info
        .as_ref()
        .and_then(|e| parse_plausible_dt(e.date_time_original.as_deref()))
        .map(|(iso, _)| iso)
}

pub fn find_healthy_duplicate<'a>(
    broken: &ImmichDuplicateAssetDto,
    healthy_by_stem: &'a HashMap<String, Vec<HealthyAssetRef>>,
) -> Option<&'a HealthyAssetRef> {
    let stem = normalize_filename_stem(&broken.original_file_name);
    if stem.len() < 4 {
        return None;
    }
    let candidates = healthy_by_stem.get(&stem)?;
    let broken_ts = asset_capture_epoch_secs(broken);
    let broken_kind = normalized_asset_media_kind(broken);

    if let Some(ts_hit) = candidates.iter().find(|h| {
        h.id != broken.id
            && h.media_kind == broken_kind
            && matches!(
                (broken_ts, h.capture_ts),
                (Some(b), Some(ht)) if (b - ht).abs() <= 86_400
            )
    }) {
        return Some(ts_hit);
    }

    if stem.len() >= 16 {
        return candidates
            .iter()
            .find(|h| h.id != broken.id && h.media_kind == broken_kind);
    }

    None
}
