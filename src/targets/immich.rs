use crate::config::normalize_base_url;
use crate::db::FileRecord;
use crate::limiter::RateLimiter;
use crate::router::{
    extract_timestamp_from_filename, extract_timestamp_from_filename_detailed, inspect_file_path,
    replace_or_append_extension, DetectedFileKind, SyncResultKind, TargetRouter, TargetType,
};
use crate::sources::{
    build_target_http_client, stream_response_to_temp, DownloadedSourceFile, ExtractedLivePhoto,
    SidecarAssetMetadata, IO_STREAM_BUFFER_SIZE,
};
use crate::targets::{TargetProvider, UploadContext, UploadOutcome, VerifyStatus};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use base64::Engine as _;
use chrono::{DateTime, FixedOffset};
use futures::stream::{self, StreamExt};
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::path::Path;

const ENDPOINT_PING: &str = "/api/server/ping";
const ENDPOINT_BULK_CHECK: &str = "/api/assets/bulk-upload-check";
const ENDPOINT_ASSETS: &str = "/api/assets";
const ENDPOINT_ALBUMS: &str = "/api/albums";
const ENDPOINT_DUPLICATES: &str = "/api/duplicates";
const ENDPOINT_STACKS: &str = "/api/stacks";
const ENDPOINT_TAGS: &str = "/api/tags";
const ENDPOINT_SEARCH_METADATA: &str = "/api/search/metadata";
const ENDPOINT_SEARCH_SMART: &str = "/api/search/smart";
const ENDPOINT_TRASH_RESTORE_ASSETS: &str = "/api/trash/restore/assets";
const ENDPOINT_TIMELINE_BUCKETS: &str = "/api/timeline/buckets";
const ENDPOINT_TIMELINE_BUCKET: &str = "/api/timeline/bucket";
const HEADER_API_KEY: &str = "x-api-key";
pub const IMMICH_SYNC_DEVICE_ID: &str = "mybox-immich-sync";
const DEVICE_ID: &str = IMMICH_SYNC_DEVICE_ID;

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    let opt = Option::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

fn deserialize_vec_skip_nulls<'de, D, T>(deserializer: D) -> std::result::Result<Vec<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    let opt = Option::<Vec<Option<T>>>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default().into_iter().flatten().collect())
}

fn deserialize_opt_i64_lossy<'de, D>(deserializer: D) -> std::result::Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    Ok(match v {
        serde_json::Value::Number(n) => n.as_i64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite() && *f >= i64::MIN as f64 && *f <= i64::MAX as f64)
                .map(|f| f.round() as i64)
        }),
        serde_json::Value::String(s) => {
            let t = s.trim();
            t.parse::<i64>().ok().or_else(|| {
                t.parse::<f64>()
                    .ok()
                    .filter(|f| f.is_finite() && *f >= i64::MIN as f64 && *f <= i64::MAX as f64)
                    .map(|f| f.round() as i64)
            })
        }
        _ => None,
    })
}

fn deserialize_opt_i32_lossy<'de, D>(deserializer: D) -> std::result::Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = deserialize_opt_i64_lossy(deserializer)?;
    Ok(opt.and_then(|v| i32::try_from(v).ok()))
}

fn deserialize_opt_f64_lossy<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    Ok(match v {
        serde_json::Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    })
}

fn deserialize_usize_lossy<'de, D>(deserializer: D) -> std::result::Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    Ok(match v {
        serde_json::Value::Number(n) => n
            .as_u64()
            .and_then(|u| usize::try_from(u).ok())
            .or_else(|| {
                n.as_f64()
                    .filter(|f| f.is_finite() && *f >= 0.0 && *f <= usize::MAX as f64)
                    .map(|f| f.round() as usize)
            })
            .unwrap_or(0),
        serde_json::Value::String(s) => {
            let t = s.trim();
            t.parse::<usize>()
                .ok()
                .or_else(|| {
                    t.parse::<f64>()
                        .ok()
                        .filter(|f| f.is_finite() && *f >= 0.0 && *f <= usize::MAX as f64)
                        .map(|f| f.round() as usize)
                })
                .unwrap_or(0)
        }
        _ => 0,
    })
}

/// Fault-tolerant deserializer for Immich `duration`:
/// - Immich v1/v2 returns formatted strings like `"0:01:23.500000"` or `"0:00:00.00000"`.
/// - Immich v3+ returns integer/float milliseconds (`number | null`, e.g. `83500`, `0`, `null`).
///
/// Numeric milliseconds are normalized into canonical decimal seconds string so
/// `parse_immich_duration_secs` and round-trip JSON serialization remain consistent.
fn deserialize_immich_duration_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    match v {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        serde_json::Value::Number(n) => {
            if let Some(ms) = n.as_f64() {
                if ms.is_finite() && ms > 0.0 {
                    return Ok(Some(format!("{:.6}", ms / 1000.0)));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Fault-tolerant deserializer for Immich `stack`:
/// - Immich v2/v3 object `{ id, assetCount, primaryAssetId }` (tolerating numeric/float/string `assetCount`)
/// - Legacy Immich v1 array `[]` or `[AssetResponseDto, ...]`
/// - String UUID or `null`
fn deserialize_immich_stack_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<ImmichAssetStackDto>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    match v {
        serde_json::Value::Object(map) => {
            let id = map
                .get("id")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .unwrap_or_default()
                .to_string();
            if id.is_empty() {
                return Ok(None);
            }
            let asset_count = map
                .get("assetCount")
                .and_then(|x| match x {
                    serde_json::Value::Number(n) => n
                        .as_u64()
                        .and_then(|u| usize::try_from(u).ok())
                        .or_else(|| {
                            n.as_f64()
                                .filter(|f| f.is_finite() && *f >= 0.0 && *f <= usize::MAX as f64)
                                .map(|f| f.round() as usize)
                        }),
                    serde_json::Value::String(s) => s.trim().parse::<usize>().ok(),
                    _ => None,
                })
                .unwrap_or(0);
            let primary_asset_id = map
                .get("primaryAssetId")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            Ok(Some(ImmichAssetStackDto {
                id,
                asset_count,
                primary_asset_id,
            }))
        }
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(ImmichAssetStackDto {
                    id: trimmed.to_string(),
                    asset_count: 0,
                    primary_asset_id: None,
                }))
            }
        }
        serde_json::Value::Array(arr) => {
            if arr.is_empty() {
                Ok(None)
            } else {
                let first_id = arr
                    .first()
                    .and_then(|x| x.get("id"))
                    .and_then(|x| x.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("legacy-stack");
                Ok(Some(ImmichAssetStackDto {
                    id: first_id.to_string(),
                    asset_count: arr.len(),
                    primary_asset_id: None,
                }))
            }
        }
        _ => Ok(None),
    }
}

fn deserialize_opt_string_lossy<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    Ok(match v {
        serde_json::Value::String(s) => Some(s),
        serde_json::Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

fn json_error_snippet(body: &[u8], column: usize) -> String {
    let text = String::from_utf8_lossy(body);
    if text.is_empty() {
        return String::new();
    }
    let center = column.saturating_sub(1).min(text.len());
    let mut start = center.saturating_sub(60);
    while start > 0 && !text.is_char_boundary(start) {
        start -= 1;
    }
    let mut end = (center + 60).min(text.len());
    while end < text.len() && !text.is_char_boundary(end) {
        end += 1;
    }
    text[start..end].replace(['\r', '\n'], " ")
}

async fn decode_json_response<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
    label: &str,
) -> Result<T> {
    let body = resp.bytes().await.map_err(|e| {
        anyhow!(
            "{} 응답 본문 수신 실패: {}",
            label,
            crate::limiter::format_error_chain(&e)
        )
    })?;
    serde_json::from_slice(&body).map_err(|e| {
        let snippet = json_error_snippet(&body, e.column());
        anyhow!("{} JSON 파싱 실패: {} (근처: {:?})", label, e, snippet)
    })
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAlbumSummaryDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub album_name: String,
    #[serde(default, deserialize_with = "deserialize_usize_lossy")]
    pub asset_count: usize,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAlbumDetailDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub album_name: String,
    #[serde(default, deserialize_with = "deserialize_usize_lossy")]
    pub asset_count: usize,
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    pub assets: Vec<ImmichAlbumAsset>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAlbumAsset {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub device_asset_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub original_file_name: String,
    #[serde(default)]
    pub file_created_at: Option<String>,
    #[serde(default)]
    pub file_modified_at: Option<String>,
    #[serde(default)]
    pub checksum: Option<String>,
    #[serde(default)]
    pub live_photo_video_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichSearchMetadataResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    assets: ImmichSearchAssetPage,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichSearchAssetPage {
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    items: Vec<ImmichAlbumAsset>,
    #[serde(default)]
    next_page: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichFullSearchMetadataResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    assets: ImmichFullSearchAssetPage,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichFullSearchAssetPage {
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    items: Vec<ImmichDuplicateAssetDto>,
    #[serde(default)]
    next_page: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichTimeBucketSummary {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    time_bucket: String,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImmichTagDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub name: String,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImmichCreatedStackDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default)]
    pub primary_asset_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichExifInfoDto {
    #[serde(default, deserialize_with = "deserialize_opt_i64_lossy")]
    pub file_size_in_byte: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_opt_i64_lossy")]
    pub exif_image_width: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_opt_i64_lossy")]
    pub exif_image_height: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub make: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub lens_model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub date_time_original: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub modify_date: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub time_zone: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_f64_lossy")]
    pub latitude: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64_lossy")]
    pub longitude: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub description: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_i32_lossy")]
    pub rating: Option<i32>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAssetStackDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_usize_lossy")]
    pub asset_count: usize,
    #[serde(default)]
    pub primary_asset_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichDuplicateAssetDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub device_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_lossy")]
    pub device_asset_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub original_file_name: String,
    #[serde(default)]
    pub original_path: Option<String>,
    #[serde(default)]
    pub file_created_at: Option<String>,
    #[serde(default)]
    pub file_modified_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_favorite: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_archived: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_trashed: bool,
    #[serde(default)]
    pub visibility: Option<String>,
    #[serde(default)]
    pub is_visible: Option<bool>,
    #[serde(default)]
    pub duplicate_id: Option<String>,
    #[serde(default)]
    pub checksum: Option<String>,
    #[serde(default)]
    pub live_photo_video_id: Option<String>,
    #[serde(default)]
    pub thumbhash: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_offline: bool,
    #[serde(default, rename = "type")]
    pub asset_type: Option<String>,
    #[serde(default)]
    pub original_mime_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_immich_duration_opt")]
    pub duration: Option<String>,
    #[serde(default, deserialize_with = "deserialize_immich_stack_opt")]
    pub stack: Option<ImmichAssetStackDto>,
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    pub tags: Vec<ImmichTagDto>,
    #[serde(default)]
    pub exif_info: Option<ImmichExifInfoDto>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichDuplicateGroupDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub duplicate_id: String,
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    pub assets: Vec<ImmichDuplicateAssetDto>,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataUpdateRequest {
    pub ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_time_original: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_favorite: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latitude: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub longitude: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rating: Option<i32>,
}

impl AssetMetadataUpdateRequest {
    pub fn has_updates(&self) -> bool {
        self.date_time_original.is_some()
            || self.time_zone.is_some()
            || self.is_favorite.is_some()
            || self.visibility.is_some()
            || (self.latitude.is_some() && self.longitude.is_some())
            || self.description.is_some()
            || self.rating.is_some()
    }
}

#[derive(Debug, Clone)]
pub struct DuplicateMergePlan {
    pub duplicate_id: String,
    pub winner: ImmichDuplicateAssetDto,
    pub losers: Vec<ImmichDuplicateAssetDto>,
    pub loser_ids: Vec<String>,
    pub loser_ids_to_unlink_live_video: Vec<String>,
    pub metadata_update: AssetMetadataUpdateRequest,
    pub merged_live_photo_video_id: Option<String>,
    pub merged_original_file_name: Option<String>,
    pub tag_ids_to_add: Vec<String>,
}

#[derive(Debug, Clone)]
pub enum DuplicateGroupEvaluation {
    Merge(Box<DuplicateMergePlan>),
    SkippedInsufficientAssets,
}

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
        let duration_ds = (parse_immich_duration_secs(a.duration.as_deref()).unwrap_or(0.0) * 10.0)
            .round() as u64;
        let cam = has_camera_exif(a);
        (
            online,
            raw_priority,
            near_max_res,
            tier_if_near,
            px,
            duration_ds,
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

#[derive(Debug, Serialize)]
struct BulkUploadCheckRequest<'a> {
    assets: Vec<BulkUploadCheckItem<'a>>,
}

#[derive(Debug, Serialize)]
struct BulkUploadCheckItem<'a> {
    id: &'a str,
    checksum: &'a str,
}

#[derive(Debug, Default, Deserialize)]
struct BulkUploadCheckResponse {
    #[serde(default)]
    results: Vec<BulkUploadCheckResultDto>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BulkUploadCheckResultDto {
    #[serde(default)]
    id: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    asset_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct AssetUploadResponse {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    status: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImmichAssetStatusDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    is_trashed: bool,
    #[serde(default)]
    checksum: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThumbnailHealth {
    Healthy,
    Broken { status: u16, reason: String },
    TransientError(String),
}

#[derive(Debug, Clone)]
pub struct HealthyAssetRef {
    pub id: String,
    pub original_file_name: String,
    pub capture_ts: Option<i64>,
    pub media_kind: &'static str,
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

#[derive(Debug, Clone)]
pub enum SmartSearchOutcome {
    Hits(Vec<ImmichDuplicateAssetDto>),
    UnsupportedOrEmpty,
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

pub struct ImmichTarget {
    base_url: String,
    api_key: String,
    client: reqwest::Client,
    limiter: RateLimiter,
}

impl ImmichTarget {
    pub fn new(base_url: String, api_key: String, limiter: RateLimiter) -> Self {
        Self::new_with_client(base_url, api_key, build_target_http_client(true), limiter)
    }

    pub fn new_with_client(
        base_url: String,
        api_key: String,
        client: reqwest::Client,
        limiter: RateLimiter,
    ) -> Self {
        Self {
            base_url: normalize_base_url(&base_url),
            api_key,
            client,
            limiter,
        }
    }

    fn endpoint(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    /// Calls `POST /api/assets/bulk-upload-check` with `(id, sha1_checksum)`.
    /// Returns a map from `id` to `Some(existing_asset_id)` if already present (`action == "reject"`),
    /// or `None` if it needs to be uploaded (`action == "accept"`).
    pub async fn check_bulk_hashes(
        &self,
        items: &[(String, String)],
    ) -> Result<HashMap<String, Option<String>>> {
        let mut out = HashMap::new();
        if items.is_empty() {
            return Ok(out);
        }

        let url = self.endpoint(ENDPOINT_BULK_CHECK);
        let payload = BulkUploadCheckRequest {
            assets: items
                .iter()
                .map(|(id, checksum)| BulkUploadCheckItem { id, checksum })
                .collect(),
        };

        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            return Err(anyhow!(
                "Immich bulk-upload-check 실패: HTTP {}",
                resp.status()
            ));
        }

        let dto: BulkUploadCheckResponse = resp.json().await?;
        for r in dto.results {
            if r.action == "reject" {
                let asset_id = r
                    .asset_id
                    .unwrap_or_else(|| "existing_immich_asset".to_string());
                out.insert(r.id, Some(asset_id));
            } else {
                out.insert(r.id, None);
            }
        }

        Ok(out)
    }

    pub async fn verify_hash_exists(&self, resource_id: &str, sha1_hash: &str) -> Result<bool> {
        Ok(self
            .precheck_duplicate(resource_id, sha1_hash)
            .await?
            .is_some())
    }

    pub async fn upload_asset(
        &self,
        file_path: &Path,
        filename: &str,
        device_asset_id: &str,
        created_at: &str,
        modified_at: &str,
    ) -> Result<(String, SyncResultKind)> {
        self.upload_asset_with_options(
            file_path,
            filename,
            device_asset_id,
            created_at,
            modified_at,
            None,
        )
        .await
    }

    pub async fn upload_asset_with_options(
        &self,
        file_path: &Path,
        filename: &str,
        device_asset_id: &str,
        created_at: &str,
        modified_at: &str,
        live_photo_video_id: Option<&str>,
    ) -> Result<(String, SyncResultKind)> {
        let url = self.endpoint(ENDPOINT_ASSETS);
        let file_len = tokio::fs::metadata(file_path).await?.len();
        let (effective_filename, detected_mime) =
            resolve_upload_filename_and_mime(file_path, filename);
        let live_vid_opt = live_photo_video_id.map(str::to_string);

        let resp = self
            .limiter
            .send_with_retry(|| {
                let std_file =
                    std::fs::File::open(file_path).expect("temp file must exist during upload");
                let async_file = tokio::fs::File::from_std(std_file);
                let reader_stream =
                    tokio_util::io::ReaderStream::with_capacity(async_file, IO_STREAM_BUFFER_SIZE);
                let body = reqwest::Body::wrap_stream(reader_stream);
                let mut part =
                    Part::stream_with_length(body, file_len).file_name(effective_filename.clone());
                if let Some(mime_str) = detected_mime {
                    part = part
                        .mime_str(mime_str)
                        .expect("DetectedFileKind mime must be a valid MIME string");
                }
                let mut form = Form::new()
                    .text("deviceAssetId", device_asset_id.to_string())
                    .text("deviceId", DEVICE_ID)
                    .text("fileCreatedAt", created_at.to_string())
                    .text("fileModifiedAt", modified_at.to_string());
                if let Some(ref vid_id) = live_vid_opt {
                    form = form.text("livePhotoVideoId", vid_id.clone());
                }
                form = form.part("assetData", part);
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .multipart(form)
            })
            .await
            .map_err(|e| anyhow!("Immich 업로드 전송 오류: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 자산 업로드 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let dto: AssetUploadResponse = resp.json().await.unwrap_or_default();
        let id = dto.id.unwrap_or_else(|| "immich_uploaded_id".to_string());
        let kind = match dto.status.as_deref() {
            Some("duplicate") => SyncResultKind::Duplicate,
            _ => SyncResultKind::Created,
        };

        Ok((id, kind))
    }

    pub async fn link_live_photo_video(
        &self,
        photo_asset_id: &str,
        video_asset_id: &str,
    ) -> Result<()> {
        let url = format!("{}/{}", self.endpoint(ENDPOINT_ASSETS), photo_asset_id);
        let payload = json!({ "livePhotoVideoId": video_asset_id });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .put(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 라이브포토 비디오 연결 실패 (HTTP {}): {}",
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn upload_live_photo(
        &self,
        extracted: &ExtractedLivePhoto,
        resource_id: &str,
        created_at: &str,
        modified_at: &str,
    ) -> Result<UploadOutcome> {
        let mut video_asset_id: Option<String> = None;
        if let Some(ref v_guard) = extracted.video_guard {
            let vid_name = extracted
                .video_filename
                .as_deref()
                .unwrap_or("livephoto.mov");
            let vid_device_id = format!("{}#livevideo", resource_id);
            let (vid_id, _) = self
                .upload_asset_with_options(
                    v_guard.path(),
                    vid_name,
                    &vid_device_id,
                    created_at,
                    modified_at,
                    None,
                )
                .await?;
            video_asset_id = Some(vid_id);
        }

        let (photo_id, sync_result) = self
            .upload_asset_with_options(
                extracted.image_guard.path(),
                &extracted.image_filename,
                resource_id,
                created_at,
                modified_at,
                video_asset_id.as_deref(),
            )
            .await?;

        if sync_result == SyncResultKind::Duplicate {
            if let Some(ref vid_id) = video_asset_id {
                let _ = self.link_live_photo_video(&photo_id, vid_id).await;
            }
        }

        Ok(UploadOutcome {
            remote_target_id: photo_asset_id_or_default(&photo_id),
            sync_result,
        })
    }

    pub async fn get_album_assets_by_name(
        &self,
        album_name: &str,
    ) -> Result<Option<(String, Vec<ImmichAlbumAsset>)>> {
        let list_url = self.endpoint(ENDPOINT_ALBUMS);
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&list_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 앨범 목록 조회 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let mut albums: Vec<ImmichAlbumSummaryDto> =
            decode_json_response(resp, "Immich 앨범 목록 조회").await?;
        let target_lower = album_name.trim().to_lowercase();

        let mut matched_albums: Vec<ImmichAlbumSummaryDto> = albums
            .iter()
            .filter(|a| a.album_name.trim().to_lowercase() == target_lower)
            .cloned()
            .collect();

        if matched_albums.is_empty() {
            let shared_url = format!("{}?shared=true", self.endpoint(ENDPOINT_ALBUMS));
            if let Ok(shared_resp) = self
                .limiter
                .send_with_retry(|| {
                    self.client
                        .get(&shared_url)
                        .header(HEADER_API_KEY, &self.api_key)
                })
                .await
            {
                if shared_resp.status().is_success() {
                    if let Ok(shared_list) = shared_resp.json::<Vec<ImmichAlbumSummaryDto>>().await
                    {
                        for sa in shared_list {
                            if sa.album_name.trim().to_lowercase() == target_lower {
                                matched_albums.push(sa.clone());
                            }
                            albums.push(sa);
                        }
                    }
                }
            }
        }

        if matched_albums.is_empty() {
            return Ok(None);
        }

        // Prioritize albums with the highest reported asset_count
        matched_albums.sort_by(|a, b| b.asset_count.cmp(&a.asset_count));
        let primary_id = matched_albums[0].id.clone();
        let mut collected: Vec<ImmichAlbumAsset> = Vec::new();
        let mut seen_ids = std::collections::HashSet::new();

        for matched in matched_albums {
            let album_assets = self.get_album_assets(&matched.id).await?;
            for asset in album_assets {
                if !asset.id.is_empty() && seen_ids.insert(asset.id.clone()) {
                    collected.push(asset);
                }
            }
        }

        Ok(Some((primary_id, collected)))
    }

    pub async fn get_album_assets(&self, album_id: &str) -> Result<Vec<ImmichAlbumAsset>> {
        let detail_url = format!("{}/{}", self.endpoint(ENDPOINT_ALBUMS), album_id);
        let detail_resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&detail_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await?;

        if !detail_resp.status().is_success() {
            let status = detail_resp.status();
            let text = detail_resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 앨범 상세 조회 실패 ({} / HTTP {}): {}",
                album_id,
                status,
                text
            ));
        }

        let detail: ImmichAlbumDetailDto =
            decode_json_response(detail_resp, &format!("Immich 앨범 상세 조회({})", album_id))
                .await?;
        let mut album_assets = detail.assets;
        let mut search_fallback_err: Option<anyhow::Error> = None;

        if album_assets.is_empty() {
            match self.fetch_album_assets_via_search(album_id).await {
                Ok(search_assets) => {
                    if !search_assets.is_empty() {
                        album_assets = search_assets;
                    }
                }
                Err(err) => {
                    search_fallback_err = Some(err);
                }
            }
        }

        if album_assets.is_empty() {
            if let Ok(tl_assets) = self.fetch_album_assets_via_timeline(album_id).await {
                if !tl_assets.is_empty() {
                    album_assets = tl_assets;
                }
            }
        }

        // In Immich v3+, `GET /api/albums/:id` omits `assets` and relies on search fallback.
        // Never silently return an empty list for a non-empty album when the search fallback errored.
        if album_assets.is_empty() && detail.asset_count > 0 {
            if let Some(err) = search_fallback_err {
                return Err(err);
            }
        }

        Ok(album_assets)
    }

    async fn fetch_album_assets_via_search(&self, album_id: &str) -> Result<Vec<ImmichAlbumAsset>> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let mut all_items = Vec::new();
        let mut page: u32 = 1;

        loop {
            let payload = json!({
                "albumIds": [album_id],
                "size": 500,
                "page": page
            });
            let resp = self
                .limiter
                .send_with_retry(|| {
                    self.client
                        .post(&url)
                        .header(HEADER_API_KEY, &self.api_key)
                        .json(&payload)
                })
                .await?;

            if !resp.status().is_success() {
                break;
            }

            let dto: ImmichSearchMetadataResponse = decode_json_response(
                resp,
                &format!("Immich 앨범 자산 검색({}, page={})", album_id, page),
            )
            .await?;
            let count = dto.assets.items.len();
            all_items.extend(dto.assets.items);

            let next_page = dto.assets.next_page.and_then(|v| match v {
                serde_json::Value::String(s) => s.parse::<u32>().ok(),
                serde_json::Value::Number(n) => n.as_u64().map(|x| x as u32),
                _ => None,
            });
            match next_page {
                Some(np) if np > page && count > 0 => page = np,
                _ => break,
            }
        }

        Ok(all_items)
    }

    async fn fetch_album_assets_via_timeline(
        &self,
        album_id: &str,
    ) -> Result<Vec<ImmichAlbumAsset>> {
        let buckets_url = format!(
            "{}?albumId={}",
            self.endpoint(ENDPOINT_TIMELINE_BUCKETS),
            album_id
        );
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&buckets_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await?;

        if !resp.status().is_success() {
            return Ok(Vec::new());
        }

        let buckets: Vec<ImmichTimeBucketSummary> = resp.json().await.unwrap_or_default();
        let mut all_assets = Vec::new();

        for b in buckets {
            if b.time_bucket.is_empty() {
                continue;
            }
            let bucket_url = format!(
                "{}?albumId={}&timeBucket={}",
                self.endpoint(ENDPOINT_TIMELINE_BUCKET),
                album_id,
                b.time_bucket
            );
            let b_resp = self
                .limiter
                .send_with_retry(|| {
                    self.client
                        .get(&bucket_url)
                        .header(HEADER_API_KEY, &self.api_key)
                })
                .await?;
            if !b_resp.status().is_success() {
                continue;
            }
            let val: serde_json::Value = b_resp.json().await.unwrap_or_default();
            if let Ok(list) = serde_json::from_value::<Vec<ImmichAlbumAsset>>(val.clone()) {
                all_assets.extend(list);
            } else if let Some(ids) = val.get("id").and_then(|v| v.as_array()) {
                // Columnar timeline format in newer Immich versions
                let names = val.get("originalFileName").and_then(|v| v.as_array());
                let live_ids = val.get("livePhotoVideoId").and_then(|v| v.as_array());
                for (i, id_val) in ids.iter().enumerate() {
                    if let Some(id_str) = id_val.as_str() {
                        let orig_name = names
                            .and_then(|arr| arr.get(i))
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        let live_id = live_ids
                            .and_then(|arr| arr.get(i))
                            .and_then(|v| v.as_str())
                            .map(str::to_string);
                        all_assets.push(ImmichAlbumAsset {
                            id: id_str.to_string(),
                            original_file_name: orig_name,
                            live_photo_video_id: live_id,
                            ..Default::default()
                        });
                    }
                }
            }
        }

        Ok(all_assets)
    }

    pub async fn download_asset_to_temp(
        &self,
        asset_id: &str,
        filename: &str,
        tmp_dir: &Path,
    ) -> Result<DownloadedSourceFile> {
        let url = format!("{}/{}/original", self.endpoint(ENDPOINT_ASSETS), asset_id);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        if !resp.status().is_success() {
            return Err(anyhow!(
                "Immich 원본 자산 다운로드 실패 ({}): HTTP {}",
                asset_id,
                resp.status()
            ));
        }

        stream_response_to_temp(resp, "immich", asset_id, filename, tmp_dir).await
    }

    pub async fn download_asset_optional_to_temp(
        &self,
        asset_id: &str,
        filename: &str,
        tmp_dir: &Path,
    ) -> Result<Option<DownloadedSourceFile>> {
        let url = format!("{}/{}/original", self.endpoint(ENDPOINT_ASSETS), asset_id);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(anyhow!(
                "Immich 원본 자산 다운로드 실패 ({}): HTTP {}",
                asset_id,
                resp.status()
            ));
        }

        stream_response_to_temp(resp, "immich", asset_id, filename, tmp_dir)
            .await
            .map(Some)
    }

    pub async fn search_metadata_page(
        &self,
        page: u32,
        size: u32,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let payload = json!({
            "isTrashed": false,
            "withExif": true,
            "size": size,
            "page": page
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 메타데이터 검색 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let dto: ImmichFullSearchMetadataResponse =
            decode_json_response(resp, &format!("Immich 메타데이터 검색(page={})", page)).await?;
        let items = dto.assets.items;
        let next_page = dto
            .assets
            .next_page
            .and_then(|v| match v {
                serde_json::Value::String(s) => s.parse::<u32>().ok(),
                serde_json::Value::Number(n) => n.as_u64().map(|x| x as u32),
                _ => None,
            })
            .filter(|&np| np > page && !items.is_empty());

        Ok((items, next_page))
    }

    /// Fetches a single active (or archived) asset sample via `POST /api/search/metadata`
    /// returning `Some((asset_id, sha1_hex_opt))` for DB cross-verification.
    pub async fn fetch_single_active_asset_sample(
        &self,
    ) -> Result<Option<(String, Option<String>)>> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let payloads = [
            json!({
                "page": 1,
                "size": 1,
                "withArchived": true
            }),
            json!({
                "page": 1,
                "size": 1
            }),
        ];

        for (idx, payload) in payloads.iter().enumerate() {
            let resp = self
                .limiter
                .send_with_retry(|| {
                    self.client
                        .post(&url)
                        .header(HEADER_API_KEY, &self.api_key)
                        .json(payload)
                })
                .await?;

            let status = resp.status();
            if !status.is_success() {
                if idx == 0 && (status.as_u16() == 400 || status.as_u16() == 422) {
                    continue;
                }
                let text = resp.text().await.unwrap_or_default();
                return Err(anyhow!(
                    "Immich 샘플 자산 조회 실패 (HTTP {}): {}",
                    status,
                    text
                ));
            }

            let dto: ImmichSearchMetadataResponse =
                decode_json_response(resp, "Immich 샘플 자산 조회").await?;
            return Ok(dto
                .assets
                .items
                .into_iter()
                .next()
                .filter(|a| !a.id.trim().is_empty())
                .map(|a| (a.id, decode_immich_checksum_to_hex(a.checksum.as_deref()))));
        }

        Ok(None)
    }

    pub async fn search_trashed_videos_page(
        &self,
        page: u32,
        size: u32,
        visibility: Option<&str>,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let mut payload = json!({
            "withDeleted": true,
            "trashedAfter": "1970-01-01T00:00:00.000Z",
            "type": "VIDEO",
            "size": size,
            "page": page
        });
        if let Some(vis) = visibility {
            payload["visibility"] = json!(vis);
        }
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        let status = resp.status();
        if visibility.is_some()
            && (status == reqwest::StatusCode::BAD_REQUEST
                || status == reqwest::StatusCode::UNPROCESSABLE_ENTITY)
        {
            return Ok((Vec::new(), None));
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 휴지통 영상 검색 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let dto: ImmichFullSearchMetadataResponse =
            decode_json_response(resp, &format!("Immich 메타데이터 검색(page={})", page)).await?;
        let items = dto.assets.items;
        let next_page = dto
            .assets
            .next_page
            .and_then(|v| match v {
                serde_json::Value::String(s) => s.parse::<u32>().ok(),
                serde_json::Value::Number(n) => n.as_u64().map(|x| x as u32),
                _ => None,
            })
            .filter(|&np| np > page && !items.is_empty());

        Ok((items, next_page))
    }

    pub async fn search_trashed_assets_page(
        &self,
        page: u32,
        size: u32,
        visibility: Option<&str>,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let mut payload = json!({
            "withDeleted": true,
            "trashedAfter": "1970-01-01T00:00:00.000Z",
            "withExif": true,
            "size": size,
            "page": page
        });
        if let Some(vis) = visibility {
            payload["visibility"] = json!(vis);
        }
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        let status = resp.status();
        if visibility.is_some()
            && (status == reqwest::StatusCode::BAD_REQUEST
                || status == reqwest::StatusCode::UNPROCESSABLE_ENTITY)
        {
            return Ok((Vec::new(), None));
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 휴지통 자산 검색 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let dto: ImmichFullSearchMetadataResponse =
            decode_json_response(resp, &format!("Immich 메타데이터 검색(page={})", page)).await?;
        let items = dto.assets.items;
        let next_page = dto
            .assets
            .next_page
            .and_then(|v| match v {
                serde_json::Value::String(s) => s.parse::<u32>().ok(),
                serde_json::Value::Number(n) => n.as_u64().map(|x| x as u32),
                _ => None,
            })
            .filter(|&np| np > page && !items.is_empty());

        Ok((items, next_page))
    }

    pub async fn search_active_images_page(
        &self,
        page: u32,
        size: u32,
        visibility: Option<&str>,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let mut payload = json!({
            "isTrashed": false,
            "type": "IMAGE",
            "withExif": true,
            "size": size,
            "page": page
        });
        if let Some(vis) = visibility {
            payload["visibility"] = json!(vis);
        }
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        let status = resp.status();
        if visibility.is_some()
            && (status == reqwest::StatusCode::BAD_REQUEST
                || status == reqwest::StatusCode::UNPROCESSABLE_ENTITY)
        {
            return Ok((Vec::new(), None));
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 활성 사진 검색 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let dto: ImmichFullSearchMetadataResponse =
            decode_json_response(resp, &format!("Immich 메타데이터 검색(page={})", page)).await?;
        let items = dto.assets.items;
        let next_page = dto
            .assets
            .next_page
            .and_then(|v| match v {
                serde_json::Value::String(s) => s.parse::<u32>().ok(),
                serde_json::Value::Number(n) => n.as_u64().map(|x| x as u32),
                _ => None,
            })
            .filter(|&np| np > page && !items.is_empty());

        Ok((items, next_page))
    }

    pub async fn search_smart_by_asset_id(
        &self,
        query_asset_id: &str,
        size: u32,
    ) -> Result<SmartSearchOutcome> {
        let url = self.endpoint(ENDPOINT_SEARCH_SMART);
        let payload = json!({
            "queryAssetId": query_asset_id,
            "type": "IMAGE",
            "isTrashed": false,
            "withExif": true,
            "size": size
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        let status = resp.status();
        if matches!(
            status,
            reqwest::StatusCode::BAD_REQUEST
                | reqwest::StatusCode::NOT_FOUND
                | reqwest::StatusCode::UNPROCESSABLE_ENTITY
        ) {
            return Ok(SmartSearchOutcome::UnsupportedOrEmpty);
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich Smart Search 실패 ({} / HTTP {}): {}",
                query_asset_id,
                status,
                text
            ));
        }

        let dto: ImmichFullSearchMetadataResponse =
            decode_json_response(resp, &format!("Immich Smart Search({})", query_asset_id)).await?;
        if dto.assets.items.is_empty() {
            Ok(SmartSearchOutcome::UnsupportedOrEmpty)
        } else {
            Ok(SmartSearchOutcome::Hits(dto.assets.items))
        }
    }

    pub async fn get_asset_detail(
        &self,
        asset_id: &str,
    ) -> Result<Option<ImmichDuplicateAssetDto>> {
        let url = format!("{}/{}", self.endpoint(ENDPOINT_ASSETS), asset_id);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::BAD_REQUEST {
            return Ok(None);
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 자산 상세 조회 실패 ({} / HTTP {}): {}",
                asset_id,
                status,
                text
            ));
        }

        let dto: ImmichDuplicateAssetDto =
            decode_json_response(resp, &format!("Immich 자산 상세 조회({})", asset_id)).await?;
        Ok(Some(dto))
    }

    pub async fn check_thumbnail_health(&self, asset_id: &str) -> ThumbnailHealth {
        let url = format!(
            "{}/{}/thumbnail?size=thumbnail",
            self.endpoint(ENDPOINT_ASSETS),
            asset_id
        );
        self.limiter.acquire().await;
        let resp = match self
            .client
            .get(&url)
            .header(HEADER_API_KEY, &self.api_key)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return ThumbnailHealth::TransientError(crate::limiter::format_error_chain(&e))
            }
        };

        let status = resp.status();
        let code = status.as_u16();
        if matches!(code, 429 | 502 | 503 | 504) {
            return ThumbnailHealth::TransientError(format!("HTTP {}", status));
        }
        if matches!(code, 404 | 400 | 422 | 500) {
            return ThumbnailHealth::Broken {
                status: code,
                reason: format!("HTTP {}", status),
            };
        }
        if !status.is_success() {
            return ThumbnailHealth::TransientError(format!("HTTP {}", status));
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        if content_type.starts_with("text/html") || content_type.starts_with("application/json") {
            return ThumbnailHealth::Broken {
                status: code,
                reason: format!("비정상 썸네일 Content-Type ({})", content_type),
            };
        }

        match resp.bytes().await {
            Ok(bytes) if bytes.is_empty() => ThumbnailHealth::Broken {
                status: code,
                reason: "빈 썸네일 응답(0 bytes)".to_string(),
            },
            Ok(_) => ThumbnailHealth::Healthy,
            Err(e) => ThumbnailHealth::TransientError(crate::limiter::format_error_chain(&e)),
        }
    }

    pub async fn fetch_thumbnail_bytes(&self, asset_id: &str) -> Result<Option<(Vec<u8>, String)>> {
        self.fetch_thumbnail_bytes_with_size(asset_id, "thumbnail")
            .await
    }

    pub async fn fetch_preview_bytes(&self, asset_id: &str) -> Result<Option<(Vec<u8>, String)>> {
        self.fetch_thumbnail_bytes_with_size(asset_id, "preview")
            .await
    }

    async fn fetch_thumbnail_bytes_with_size(
        &self,
        asset_id: &str,
        size: &str,
    ) -> Result<Option<(Vec<u8>, String)>> {
        let url = format!(
            "{}/{}/thumbnail?size={}",
            self.endpoint(ENDPOINT_ASSETS),
            asset_id,
            size
        );
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        let status = resp.status();
        if matches!(
            status,
            reqwest::StatusCode::NOT_FOUND
                | reqwest::StatusCode::BAD_REQUEST
                | reqwest::StatusCode::UNPROCESSABLE_ENTITY
        ) {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(anyhow!(
                "Immich 썸네일 조회 실패 ({} / HTTP {})",
                asset_id,
                status
            ));
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("application/octet-stream")
            .to_string();
        let lower_ct = content_type.to_ascii_lowercase();
        if lower_ct.starts_with("text/html") || lower_ct.starts_with("application/json") {
            return Ok(None);
        }

        let bytes = resp.bytes().await?;
        if bytes.is_empty() {
            return Ok(None);
        }
        Ok(Some((bytes.to_vec(), content_type)))
    }

    pub async fn delete_assets(&self, asset_ids: &[String]) -> Result<()> {
        if asset_ids.is_empty() {
            return Ok(());
        }

        let url = self.endpoint(ENDPOINT_ASSETS);
        let payload = json!({
            "ids": asset_ids,
            "force": true
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .delete(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Immich 자산 삭제 실패 (HTTP {}): {}", status, text));
        }
        Ok(())
    }

    pub async fn trash_assets(&self, asset_ids: &[String]) -> Result<()> {
        if asset_ids.is_empty() {
            return Ok(());
        }

        let url = self.endpoint(ENDPOINT_ASSETS);
        let payload = json!({
            "ids": asset_ids,
            "force": false
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .delete(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 자산 휴지통 이동 실패 (HTTP {}): {}",
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn restore_trashed_assets(&self, asset_ids: &[String]) -> Result<()> {
        if asset_ids.is_empty() {
            return Ok(());
        }

        let url = self.endpoint(ENDPOINT_TRASH_RESTORE_ASSETS);
        let payload = json!({
            "ids": asset_ids
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 휴지통 자산 복원 실패 (HTTP {}): {}",
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn get_duplicates(&self) -> Result<Vec<ImmichDuplicateGroupDto>> {
        let url = self.endpoint(ENDPOINT_DUPLICATES);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 중복 목록 조회 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let groups: Vec<ImmichDuplicateGroupDto> =
            decode_json_response(resp, "Immich 중복 목록 조회").await?;
        Ok(groups)
    }

    pub async fn dismiss_duplicate_group(&self, duplicate_id: &str) -> Result<()> {
        let clean_id = duplicate_id.trim();
        if clean_id.is_empty() {
            return Err(anyhow!("해제할 중복 그룹 ID가 비어 있습니다."));
        }
        let url = format!("{}/{}", self.endpoint(ENDPOINT_DUPLICATES), clean_id);
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .delete(&url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 중복 그룹 해제 실패 ({} / HTTP {}): {}",
                clean_id,
                status,
                text
            ));
        }
        Ok(())
    }

    /// Creates an Immich asset stack via `POST /api/stacks`.
    /// The first asset ID in `asset_ids` becomes the stack's primary (cover) asset.
    pub async fn create_stack(&self, asset_ids: &[String]) -> Result<ImmichCreatedStackDto> {
        let mut deduped: Vec<String> = Vec::with_capacity(asset_ids.len());
        let mut seen: HashSet<String> = HashSet::with_capacity(asset_ids.len());
        for raw_id in asset_ids {
            let clean = raw_id.trim();
            if !clean.is_empty() && seen.insert(clean.to_string()) {
                deduped.push(clean.to_string());
            }
        }
        if deduped.len() < 2 {
            return Err(anyhow!(
                "스택으로 묶으려면 최소 2개 이상의 고유 자산 ID가 필요합니다."
            ));
        }

        let url = self.endpoint(ENDPOINT_STACKS);
        let payload = json!({ "assetIds": deduped });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Immich 스택 생성 실패 (HTTP {}): {}", status, text));
        }

        decode_json_response(resp, "Immich 스택 생성").await
    }

    pub async fn get_albums_for_asset(&self, asset_id: &str) -> Result<Vec<ImmichAlbumSummaryDto>> {
        let url = format!("{}?assetId={}", self.endpoint(ENDPOINT_ALBUMS), asset_id);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 자산 소속 앨범 조회 실패 ({} / HTTP {}): {}",
                asset_id,
                status,
                text
            ));
        }

        let albums: Vec<ImmichAlbumSummaryDto> =
            decode_json_response(resp, &format!("Immich 자산 소속 앨범 조회({})", asset_id))
                .await?;
        Ok(albums)
    }

    pub async fn get_albums_for_asset_with_shared(
        &self,
        asset_id: &str,
    ) -> Result<Vec<ImmichAlbumSummaryDto>> {
        let mut albums = self.get_albums_for_asset(asset_id).await?;
        let mut seen_ids: HashSet<String> = albums.iter().map(|a| a.id.clone()).collect();

        let shared_url = format!(
            "{}?assetId={}&shared=true",
            self.endpoint(ENDPOINT_ALBUMS),
            asset_id
        );
        if let Ok(shared_resp) = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&shared_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await
        {
            if shared_resp.status().is_success() {
                if let Ok(shared_list) = shared_resp.json::<Vec<ImmichAlbumSummaryDto>>().await {
                    for sa in shared_list {
                        if seen_ids.insert(sa.id.clone()) {
                            albums.push(sa);
                        }
                    }
                }
            }
        }

        Ok(albums)
    }

    pub async fn list_all_albums(&self) -> Result<Vec<ImmichAlbumSummaryDto>> {
        let list_url = self.endpoint(ENDPOINT_ALBUMS);
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&list_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 앨범 목록 조회 실패 (HTTP {}): {}",
                status,
                text
            ));
        }

        let mut albums: Vec<ImmichAlbumSummaryDto> =
            decode_json_response(resp, "Immich 앨범 목록 조회").await?;
        let mut seen_ids: std::collections::HashSet<String> =
            albums.iter().map(|a| a.id.clone()).collect();

        let shared_url = format!("{}?shared=true", self.endpoint(ENDPOINT_ALBUMS));
        if let Ok(shared_resp) = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .get(&shared_url)
                    .header(HEADER_API_KEY, &self.api_key)
            })
            .await
        {
            if shared_resp.status().is_success() {
                if let Ok(shared_list) = shared_resp.json::<Vec<ImmichAlbumSummaryDto>>().await {
                    for sa in shared_list {
                        if seen_ids.insert(sa.id.clone()) {
                            albums.push(sa);
                        }
                    }
                }
            }
        }

        Ok(albums)
    }

    pub async fn unlink_live_photo_video(&self, photo_asset_id: &str) -> Result<()> {
        let url = format!("{}/{}", self.endpoint(ENDPOINT_ASSETS), photo_asset_id);
        let payload = json!({ "livePhotoVideoId": serde_json::Value::Null });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .put(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 라이브포토 비디오 연결 해제 실패 ({} / HTTP {}): {}",
                photo_asset_id,
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn ensure_album_by_name(&self, album_name: &str) -> Result<String> {
        let clean_name = album_name.trim();
        if clean_name.is_empty() {
            return Err(anyhow!(
                "생성하거나 조회할 Immich 앨범 이름이 비어 있습니다."
            ));
        }

        let target_lower = clean_name.to_lowercase();
        let albums = self.list_all_albums().await?;
        let mut matched: Vec<ImmichAlbumSummaryDto> = albums
            .into_iter()
            .filter(|a| a.album_name.trim().to_lowercase() == target_lower && !a.id.is_empty())
            .collect();

        if !matched.is_empty() {
            matched.sort_by(|a, b| b.asset_count.cmp(&a.asset_count));
            return Ok(matched[0].id.clone());
        }

        let url = self.endpoint(ENDPOINT_ALBUMS);
        let payload = json!({
            "albumName": clean_name
        });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .post(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 앨범('{}') 생성 실패 (HTTP {}): {}",
                clean_name,
                status,
                text
            ));
        }

        let created: ImmichAlbumSummaryDto =
            decode_json_response(resp, &format!("Immich 앨범('{}') 생성", clean_name)).await?;
        if created.id.trim().is_empty() {
            return Err(anyhow!(
                "Immich 앨범('{}') 생성 응답에 ID가 없습니다.",
                clean_name
            ));
        }
        Ok(created.id)
    }

    pub async fn add_assets_to_album(&self, album_id: &str, asset_ids: &[String]) -> Result<()> {
        if asset_ids.is_empty() {
            return Ok(());
        }
        let url = format!("{}/{}/assets", self.endpoint(ENDPOINT_ALBUMS), album_id);
        let payload = json!({ "ids": asset_ids });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .put(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 앨범 자산 추가 실패 ({} / HTTP {}): {}",
                album_id,
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn add_assets_to_tag(&self, tag_id: &str, asset_ids: &[String]) -> Result<()> {
        if asset_ids.is_empty() {
            return Ok(());
        }
        let url = format!("{}/{}/assets", self.endpoint(ENDPOINT_TAGS), tag_id);
        let payload = json!({ "ids": asset_ids });
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .put(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 태그 자산 추가 실패 ({} / HTTP {}): {}",
                tag_id,
                status,
                text
            ));
        }
        Ok(())
    }

    pub async fn update_asset_metadata(&self, req: &AssetMetadataUpdateRequest) -> Result<()> {
        if req.ids.is_empty() || !req.has_updates() {
            return Ok(());
        }
        let url = self.endpoint(ENDPOINT_ASSETS);
        let resp = self
            .limiter
            .send_with_retry(|| {
                self.client
                    .put(&url)
                    .header(HEADER_API_KEY, &self.api_key)
                    .json(req)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Immich 자산 메타데이터 업데이트 실패 (HTTP {}): {}",
                status,
                text
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct TrashedAssetIndex {
    pub ids: HashSet<String>,
    pub by_sha1: HashMap<String, ImmichDuplicateAssetDto>,
}

impl ImmichTarget {
    pub async fn fetch_trashed_asset_index(&self) -> Result<TrashedAssetIndex> {
        let mut index = TrashedAssetIndex::default();
        for vis in [None, Some("archive")] {
            let mut page: u32 = 1;
            loop {
                let (items, next_page) = self.search_trashed_assets_page(page, 500, vis).await?;
                for item in items {
                    if !item.is_trashed || item.id.trim().is_empty() {
                        continue;
                    }
                    if index.ids.insert(item.id.clone()) {
                        if let Some(sha1) = decode_immich_checksum_to_hex(item.checksum.as_deref())
                        {
                            index.by_sha1.entry(sha1).or_insert(item);
                        }
                    }
                }
                match next_page {
                    Some(np) => page = np,
                    None => break,
                }
            }
        }
        Ok(index)
    }

    /// Non-destructively fills missing GPS, description, or favorite flag from a Takeout sidecar
    /// onto a newly created Immich asset without overwriting existing EXIF date/timezone or GPS.
    pub async fn apply_sidecar_metadata_if_missing(
        &self,
        asset_id: &str,
        meta: &SidecarAssetMetadata,
    ) -> Result<bool> {
        let Some(clean_id) = is_valid_immich_asset_id_candidate(Some(asset_id)) else {
            return Ok(false);
        };
        if !meta.has_any() {
            return Ok(false);
        }

        let Some(detail) = self.get_asset_detail(clean_id).await? else {
            return Ok(false);
        };
        let existing_has_gps = detail
            .exif_info
            .as_ref()
            .and_then(|e| Some((e.latitude?, e.longitude?)))
            .map(|(lat, lon)| lat.abs() >= 1e-6 || lon.abs() >= 1e-6)
            .unwrap_or(false);
        let existing_has_desc = detail
            .exif_info
            .as_ref()
            .and_then(|e| e.description.as_deref())
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false);
        let existing_favorite = detail.is_favorite;

        let mut req = AssetMetadataUpdateRequest {
            ids: vec![clean_id.to_string()],
            ..Default::default()
        };
        if !existing_has_gps {
            if let (Some(lat), Some(lon)) = (meta.latitude, meta.longitude) {
                req.latitude = Some(lat);
                req.longitude = Some(lon);
            }
        }
        if !existing_has_desc {
            if let Some(ref desc) = meta.description {
                req.description = Some(desc.clone());
            }
        }
        if !existing_favorite && meta.is_favorite == Some(true) {
            req.is_favorite = Some(true);
        }

        if !req.has_updates() {
            return Ok(false);
        }

        self.update_asset_metadata(&req).await?;
        Ok(true)
    }

    pub async fn inspect_asset_status(&self, asset_id: &str) -> VerifyStatus {
        let url = format!("{}/{}", self.endpoint(ENDPOINT_ASSETS), asset_id);
        let resp = match self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await
        {
            Ok(r) => r,
            Err(e) => return VerifyStatus::TargetError(e.to_string()),
        };

        let status = resp.status();
        if status.is_success() {
            match resp.json::<ImmichAssetStatusDto>().await {
                Ok(dto) => {
                    if dto.is_trashed {
                        VerifyStatus::TrashedOnTarget
                    } else {
                        let resolved_id = is_valid_immich_asset_id_candidate(Some(&dto.id))
                            .map(str::to_string)
                            .or_else(|| Some(asset_id.to_string()));
                        let resolved_sha1 = decode_immich_checksum_to_hex(dto.checksum.as_deref());
                        VerifyStatus::Present {
                            healed_target_id: resolved_id,
                            healed_sha1: resolved_sha1,
                        }
                    }
                }
                Err(e) => VerifyStatus::TargetError(format!("Immich 자산 응답 파싱 실패: {}", e)),
            }
        } else if status == reqwest::StatusCode::NOT_FOUND
            || status == reqwest::StatusCode::BAD_REQUEST
        {
            VerifyStatus::MissingOnTarget
        } else {
            let text = resp.text().await.unwrap_or_default();
            VerifyStatus::TargetError(format!("HTTP {}: {}", status, text))
        }
    }
}

fn photo_asset_id_or_default(id: &str) -> String {
    if id.trim().is_empty() {
        "immich_uploaded_id".to_string()
    } else {
        id.to_string()
    }
}

#[async_trait]
impl TargetProvider for ImmichTarget {
    fn target_type(&self) -> TargetType {
        TargetType::Immich
    }

    async fn test_connection(&self) -> Result<String> {
        if self.base_url.trim().is_empty() || self.api_key.trim().is_empty() {
            return Err(anyhow!(
                "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
            ));
        }

        let url = self.endpoint(ENDPOINT_PING);
        let resp = self
            .limiter
            .send_with_retry(|| self.client.get(&url).header(HEADER_API_KEY, &self.api_key))
            .await?;

        if !resp.status().is_success() {
            return Err(anyhow!("Immich 서버 연결 실패 (HTTP {})", resp.status()));
        }

        Ok(format!("Immich 연결 성공 ({})", self.base_url))
    }

    async fn precheck_duplicate(
        &self,
        resource_id: &str,
        sha1_hash: &str,
    ) -> Result<Option<String>> {
        let items = vec![(resource_id.to_string(), sha1_hash.to_string())];
        let mut map = self.check_bulk_hashes(&items).await?;
        Ok(map.remove(resource_id).flatten())
    }

    async fn upload(&self, ctx: UploadContext<'_>) -> Result<UploadOutcome> {
        if let Some(existing_asset_id) = self
            .precheck_duplicate(ctx.resource_id, ctx.sha1_hash)
            .await?
        {
            return Ok(UploadOutcome {
                remote_target_id: existing_asset_id,
                sync_result: SyncResultKind::Duplicate,
            });
        }

        let (remote_target_id, sync_result) = self
            .upload_asset(
                ctx.file_path,
                ctx.filename,
                ctx.resource_id,
                ctx.created_at,
                ctx.modified_at,
            )
            .await?;

        Ok(UploadOutcome {
            remote_target_id,
            sync_result,
        })
    }

    async fn verify_exists(&self, file: &FileRecord) -> Result<bool> {
        let Some(ref sha1) = file.sha1_hash else {
            return Ok(false);
        };
        self.verify_hash_exists(&file.resource_id, sha1).await
    }

    async fn inspect_exists_batch(&self, files: &[FileRecord]) -> HashMap<String, VerifyStatus> {
        let mut out = HashMap::with_capacity(files.len());
        if files.is_empty() {
            return out;
        }
        if self.base_url.trim().is_empty() || self.api_key.trim().is_empty() {
            for f in files {
                out.insert(
                    f.resource_id.clone(),
                    VerifyStatus::TargetError(
                        "Immich 서버 URL 또는 API Key가 설정되지 않았습니다.".to_string(),
                    ),
                );
            }
            return out;
        }

        let mut by_id: HashMap<&str, &FileRecord> = HashMap::with_capacity(files.len());
        let mut check_items: Vec<(String, String)> = Vec::new();
        let mut unmatched_candidates: Vec<&FileRecord> = Vec::new();

        for f in files {
            by_id.insert(f.resource_id.as_str(), f);
            if let Some(sha1) = f
                .sha1_hash
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                check_items.push((f.resource_id.clone(), sha1.to_string()));
            } else {
                unmatched_candidates.push(f);
            }
        }

        let trashed_index = self.fetch_trashed_asset_index().await.ok();

        for chunk in check_items.chunks(500) {
            match self.check_bulk_hashes(chunk).await {
                Ok(chunk_res) => {
                    for (res_id, sha1) in chunk {
                        if let Some(Some(asset_id)) = chunk_res.get(res_id) {
                            let sha1_lower = sha1.trim().to_ascii_lowercase();
                            let is_trashed_hit = trashed_index
                                .as_ref()
                                .map(|ti| {
                                    ti.ids.contains(asset_id)
                                        || ti.by_sha1.contains_key(&sha1_lower)
                                })
                                .unwrap_or(false);
                            if is_trashed_hit {
                                out.insert(res_id.clone(), VerifyStatus::TrashedOnTarget);
                                continue;
                            }
                            let existing_rec = by_id.get(res_id.as_str()).copied();
                            let needs_id_heal = existing_rec
                                .map(|rec| {
                                    is_valid_immich_asset_id_candidate(
                                        rec.remote_target_id.as_deref(),
                                    )
                                    .is_none()
                                })
                                .unwrap_or(false);
                            let healed_target_id = if needs_id_heal {
                                is_valid_immich_asset_id_candidate(Some(asset_id))
                                    .map(str::to_string)
                            } else {
                                None
                            };
                            out.insert(
                                res_id.clone(),
                                VerifyStatus::Present {
                                    healed_target_id,
                                    healed_sha1: None,
                                },
                            );
                        } else if let Some(rec) = by_id.get(res_id.as_str()).copied() {
                            unmatched_candidates.push(rec);
                        }
                    }
                }
                Err(err) => {
                    let err_msg = err.to_string();
                    for (res_id, _) in chunk {
                        out.insert(res_id.clone(), VerifyStatus::TargetError(err_msg.clone()));
                    }
                }
            }
        }

        let mut unique_asset_ids: Vec<String> = Vec::new();
        let mut seen_aids: HashSet<String> = HashSet::new();
        for f in &unmatched_candidates {
            if let Some(aid) = is_valid_immich_asset_id_candidate(f.remote_target_id.as_deref()) {
                if seen_aids.insert(aid.to_string()) {
                    unique_asset_ids.push(aid.to_string());
                }
            }
        }

        let asset_statuses: HashMap<String, VerifyStatus> = stream::iter(unique_asset_ids)
            .map(|aid| async move {
                let st = self.inspect_asset_status(&aid).await;
                (aid, st)
            })
            .buffer_unordered(8)
            .collect()
            .await;

        for f in unmatched_candidates {
            if let Some(aid) = is_valid_immich_asset_id_candidate(f.remote_target_id.as_deref()) {
                let status = match asset_statuses.get(aid) {
                    Some(VerifyStatus::Present {
                        healed_target_id,
                        healed_sha1,
                    }) => {
                        let new_tid = healed_target_id
                            .clone()
                            .filter(|tid| f.remote_target_id.as_deref() != Some(tid.as_str()));
                        let new_sha1 = healed_sha1
                            .clone()
                            .filter(|sh| f.sha1_hash.as_deref() != Some(sh.as_str()));
                        VerifyStatus::Present {
                            healed_target_id: new_tid,
                            healed_sha1: new_sha1,
                        }
                    }
                    Some(other) => other.clone(),
                    None => VerifyStatus::TargetError("Immich 자산 상태 조회 누락".to_string()),
                };
                out.insert(f.resource_id.clone(), status);
            } else if f
                .sha1_hash
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some()
            {
                out.insert(f.resource_id.clone(), VerifyStatus::MissingOnTarget);
            } else {
                out.insert(
                    f.resource_id.clone(),
                    VerifyStatus::TargetError(
                        "로컬 DB에 검증 가능한 해시 또는 Immich 자산 ID가 없습니다.".to_string(),
                    ),
                );
            }
        }

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_resolve_upload_filename_and_mime_for_null_and_mismatched_ext() {
        let dir = TempDir::new().unwrap();

        let null_file = dir.path().join("IMG_9999.(null)");
        std::fs::write(&null_file, b"\xFF\xD8\xFF\xE0fake_jpeg").unwrap();
        let (name1, mime1) = resolve_upload_filename_and_mime(&null_file, "IMG_9999.(null)");
        assert_eq!(name1, "IMG_9999.jpg");
        assert_eq!(mime1, Some("image/jpeg"));

        let disguised_heic = dir.path().join("IMG_0001.jpg");
        std::fs::write(&disguised_heic, b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00").unwrap();
        let (name2, mime2) = resolve_upload_filename_and_mime(&disguised_heic, "IMG_0001.jpg");
        assert_eq!(name2, "IMG_0001.heic");
        assert_eq!(mime2, Some("image/heic"));
    }

    #[test]
    fn test_immich_album_dto_deserialization() {
        let raw_detail = r#"{
            "id": "album-uuid-1",
            "albumName": "to-nextcloud",
            "assets": [
                {
                    "id": "asset-uuid-100",
                    "deviceAssetId": "mybox_res_55",
                    "originalFileName": "app_icon.png",
                    "fileCreatedAt": "2025-05-01T10:00:00Z",
                    "fileModifiedAt": "2025-05-01T10:00:00Z",
                    "livePhotoVideoId": null
                }
            ]
        }"#;
        let parsed: ImmichAlbumDetailDto = serde_json::from_str(raw_detail).unwrap();
        assert_eq!(parsed.album_name, "to-nextcloud");
        assert_eq!(parsed.assets.len(), 1);
        assert_eq!(parsed.assets[0].id, "asset-uuid-100");
        assert_eq!(
            parsed.assets[0].device_asset_id.as_deref(),
            Some("mybox_res_55")
        );
        assert_eq!(parsed.assets[0].original_file_name, "app_icon.png");
    }

    #[test]
    fn test_evaluate_duplicate_group_prefers_heic_over_bloated_jpg_and_merges_all_metadata() {
        let raw_group = r#"{
            "duplicateId": "dup-heic-vs-jpg",
            "assets": [
                {
                    "id": "asset-icloud-heic",
                    "originalFileName": "IMG_9112.heic",
                    "fileCreatedAt": "2026-07-02T09:00:00.000Z",
                    "fileModifiedAt": "2026-07-02T09:00:00.000Z",
                    "isFavorite": false,
                    "isArchived": false,
                    "isTrashed": false,
                    "exifInfo": {
                        "fileSizeInByte": 1910000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "make": "Apple",
                        "model": "iPhone 14 Pro",
                        "dateTimeOriginal": "2026-07-02T09:00:00.000Z"
                    }
                },
                {
                    "id": "asset-cloud-bloated-jpg",
                    "originalFileName": "IMG_9112+1.jpg",
                    "fileCreatedAt": "2023-10-25T05:12:30.000Z",
                    "fileModifiedAt": "2023-10-25T05:12:30.000Z",
                    "isFavorite": true,
                    "isArchived": true,
                    "isTrashed": false,
                    "livePhotoVideoId": "video-uuid-99",
                    "tags": [{ "id": "tag-1", "name": "일본여행" }],
                    "exifInfo": {
                        "fileSizeInByte": 2850000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:12:30.000Z",
                        "timeZone": "Asia/Tokyo",
                        "latitude": 35.6895,
                        "longitude": 139.6917,
                        "description": "도쿄 가챠샵",
                        "rating": 5
                    }
                }
            ]
        }"#;

        let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_group).unwrap();
        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };

        assert_eq!(plan.winner.id, "asset-icloud-heic");
        assert_eq!(plan.loser_ids, vec!["asset-cloud-bloated-jpg".to_string()]);
        assert_eq!(
            plan.metadata_update.date_time_original.as_deref(),
            Some("2023-10-25T05:12:30.000Z")
        );
        assert_eq!(
            plan.metadata_update.time_zone.as_deref(),
            Some("Asia/Tokyo")
        );
        assert_eq!(plan.metadata_update.is_favorite, Some(true));
        // Timeline-first policy: archived loser does NOT hide timeline winner in archive
        assert_eq!(plan.metadata_update.visibility, None);
        assert_eq!(plan.metadata_update.latitude, Some(35.6895));
        assert_eq!(plan.metadata_update.longitude, Some(139.6917));
        assert_eq!(
            plan.metadata_update.description.as_deref(),
            Some("도쿄 가챠샵")
        );
        assert_eq!(plan.metadata_update.rating, Some(5));
        assert_eq!(
            plan.merged_live_photo_video_id.as_deref(),
            Some("video-uuid-99")
        );
        assert_eq!(plan.tag_ids_to_add, vec!["tag-1".to_string()]);
    }

    #[test]
    fn test_evaluate_duplicate_group_merges_any_immich_classified_duplicate_group() {
        let raw_burst = r#"{
            "duplicateId": "dup-any-immich-group",
            "assets": [
                {
                    "id": "asset-1",
                    "originalFileName": "IMG_9112.HEIC",
                    "fileCreatedAt": "2023-10-25T05:12:30.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1900000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:12:30.000Z"
                    }
                },
                {
                    "id": "asset-2",
                    "originalFileName": "20231025_141230_02.HEIC",
                    "fileCreatedAt": "2026-07-02T09:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1920000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2026-07-02T09:00:00.000Z"
                    }
                }
            ]
        }"#;

        let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_burst).unwrap();
        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan for Immich-classified duplicate group");
        };
        // Within 5% file size drift (1.90MB vs 1.92MB), canonical iPhone filename (`IMG_9112.HEIC`) wins
        // and already holds the older original timestamp (`2023-10-25T05:12:30.000Z`).
        assert_eq!(plan.winner.id, "asset-1");
        assert_eq!(plan.loser_ids, vec!["asset-2".to_string()]);
        assert_eq!(plan.metadata_update.date_time_original, None);
    }

    #[test]
    fn test_is_iphone_original_filename() {
        assert!(is_iphone_original_filename("IMG_9112.HEIC"));
        assert!(is_iphone_original_filename("img_0480.mov"));
        assert!(is_iphone_original_filename("IMG_0001.JPG"));
        assert!(is_iphone_original_filename("IMG_12345.DNG"));
        assert!(is_iphone_original_filename("2023/10/IMG_0999.png"));
        assert!(is_iphone_original_filename(r"C:\Photos\IMG_9112.HEIC"));

        assert!(!is_iphone_original_filename("IMG_9112+1.HEIC"));
        assert!(!is_iphone_original_filename("IMG_9112 (1).HEIC"));
        assert!(!is_iphone_original_filename("IMG_E9112.HEIC"));
        assert!(!is_iphone_original_filename("IMG_123.HEIC"));
        assert!(!is_iphone_original_filename("IMG_123456.HEIC"));
        assert!(!is_iphone_original_filename("IMG_20231025.JPG"));
        assert!(!is_iphone_original_filename("IMG_0480.null"));
        assert!(!is_iphone_original_filename("IMG_0480.NULL"));
        assert!(!is_iphone_original_filename("사진_1234.heic"));
        assert!(!is_iphone_original_filename("20231025_141230_02.HEIC"));
        assert!(!is_iphone_original_filename(
            "P20200618_235925010_B78EA2DB.heic"
        ));
        assert!(!is_iphone_original_filename("FullSizeRender.jpg"));
        assert!(!is_iphone_original_filename("IMG_9112"));
        assert!(!is_iphone_original_filename("IMG_9112.heic.bak"));
    }

    #[test]
    fn test_evaluate_duplicate_group_prefers_iphone_filename_when_identical_or_near_size() {
        let make_heic =
            |id: &str, name: &str, size: Option<i64>, thumb: Option<&str>, cam: bool| {
                ImmichDuplicateAssetDto {
                    id: id.to_string(),
                    original_file_name: name.to_string(),
                    thumbhash: thumb.map(str::to_string),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: size,
                        make: cam.then(|| "Apple".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
            };

        // 1. Identical size & quality: iPhone filename wins and absorbs favorite + older timestamp
        let exact_same = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-exact".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "aaa-renamed".to_string(),
                    original_file_name: "20231025_141230.HEIC".to_string(),
                    is_favorite: true,
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(2_000_000),
                        date_time_original: Some("2023-10-25T05:12:30.000Z".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "zzz-iphone".to_string(),
                    original_file_name: "IMG_9112.HEIC".to_string(),
                    is_favorite: false,
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(2_000_000),
                        date_time_original: Some("2026-07-02T09:00:00.000Z".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_exact) = evaluate_duplicate_group(&exact_same)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_exact.winner.id, "zzz-iphone");
        assert_eq!(plan_exact.loser_ids, vec!["aaa-renamed".to_string()]);
        assert_eq!(plan_exact.metadata_update.is_favorite, Some(true));
        assert_eq!(
            plan_exact.metadata_update.date_time_original.as_deref(),
            Some("2023-10-25T05:12:30.000Z")
        );

        // 2. Near-equal size (within 5%) with a 3rd bloated JPG in the same group:
        // peer_max_size is scoped to the matching HEIC quality tier, so IMG_9112.HEIC still wins
        let with_bloated_jpg = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-with-jpg".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "bloated-jpg".to_string(),
                    original_file_name: "20231025_141230.jpg".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(5_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                make_heic(
                    "renamed-heic",
                    "IMG_9112+1.HEIC",
                    Some(2_000_000),
                    None,
                    false,
                ),
                make_heic(
                    "clean-iphone-heic",
                    "IMG_9112.HEIC",
                    Some(1_920_000),
                    None,
                    false,
                ),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_jpg) = evaluate_duplicate_group(&with_bloated_jpg)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_jpg.winner.id, "clean-iphone-heic");

        // 3. Exact 95% threshold boundary: 1_900_000 / 2_000_000 = 95.0% -> iPhone wins;
        //    1_899_999 / 2_000_000 < 95.0% -> full-size renamed copy wins
        let exact_95 = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-95pct".to_string(),
            assets: vec![
                make_heic(
                    "renamed-2m",
                    "20231025_141230.HEIC",
                    Some(2_000_000),
                    Some("t1"),
                    false,
                ),
                make_heic(
                    "iphone-1900k",
                    "IMG_9112.HEIC",
                    Some(1_900_000),
                    Some("t2"),
                    false,
                ),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_95) = evaluate_duplicate_group(&exact_95) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_95.winner.id, "iphone-1900k");

        let just_below_95 = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-below-95pct".to_string(),
            assets: vec![
                make_heic(
                    "renamed-2m",
                    "20231025_141230.HEIC",
                    Some(2_000_000),
                    Some("t1"),
                    false,
                ),
                make_heic(
                    "iphone-below",
                    "IMG_9112.HEIC",
                    Some(1_899_999),
                    Some("t2"),
                    false,
                ),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_below) = evaluate_duplicate_group(&just_below_95)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_below.winner.id, "renamed-2m");

        // 4. Missing/zero file_size_in_byte:
        //    both missing -> iPhone wins; only iPhone missing vs 2MB renamed -> renamed wins
        let both_missing_size = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-zero-both".to_string(),
            assets: vec![
                make_heic(
                    "aaa-renamed",
                    "20231025_141230.HEIC",
                    None,
                    Some("t1"),
                    false,
                ),
                make_heic("zzz-iphone", "IMG_9112.HEIC", Some(0), Some("t2"), false),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_zero_both) =
            evaluate_duplicate_group(&both_missing_size)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_zero_both.winner.id, "zzz-iphone");

        let only_iphone_missing_size = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-zero-one".to_string(),
            assets: vec![
                make_heic(
                    "renamed-2m",
                    "20231025_141230.HEIC",
                    Some(2_000_000),
                    Some("t1"),
                    false,
                ),
                make_heic("iphone-missing", "IMG_9112.HEIC", None, Some("t2"), false),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_zero_one) =
            evaluate_duplicate_group(&only_iphone_missing_size)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_zero_one.winner.id, "renamed-2m");

        // 5. Broken/un-thumbnailed (`thumbhash: None`) iPhone asset must NOT beat a healthy thumbnailed peer
        let broken_thumb_iphone = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-broken-thumb".to_string(),
            assets: vec![
                make_heic(
                    "healthy-renamed",
                    "20231025_141230.HEIC",
                    Some(2_000_000),
                    Some("valid"),
                    false,
                ),
                make_heic(
                    "broken-iphone",
                    "IMG_9112.HEIC",
                    Some(2_000_000),
                    None,
                    false,
                ),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_thumb) =
            evaluate_duplicate_group(&broken_thumb_iphone)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_thumb.winner.id, "healthy-renamed");

        // 6. Camera EXIF precedence: iPhone filename without camera EXIF must NOT beat renamed asset with EXIF
        let cam_exif_precedence = ImmichDuplicateGroupDto {
            duplicate_id: "dup-iphone-cam-exif".to_string(),
            assets: vec![
                make_heic(
                    "renamed-with-cam",
                    "20231025_141230.HEIC",
                    Some(2_000_000),
                    Some("t1"),
                    true,
                ),
                make_heic(
                    "iphone-no-cam",
                    "IMG_9112.HEIC",
                    Some(2_000_000),
                    Some("t2"),
                    false,
                ),
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_cam) =
            evaluate_duplicate_group(&cam_exif_precedence)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_cam.winner.id, "renamed-with-cam");
    }

    #[test]
    fn test_evaluate_duplicate_group_protects_against_9h_timezone_shift() {
        let raw_tz = r#"{
            "duplicateId": "dup-tz-shift",
            "assets": [
                {
                    "id": "asset-with-tz",
                    "originalFileName": "IMG_5000.heic",
                    "fileCreatedAt": "2023-10-25T14:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 2000000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "make": "Apple",
                        "model": "iPhone 14",
                        "dateTimeOriginal": "2023-10-25T14:00:00.000Z",
                        "timeZone": "Asia/Seoul"
                    }
                },
                {
                    "id": "asset-utc-broken",
                    "originalFileName": "IMG_5000.jpg",
                    "fileCreatedAt": "2023-10-25T05:00:00.000Z",
                    "exifInfo": {
                        "fileSizeInByte": 1500000,
                        "exifImageWidth": 4032,
                        "exifImageHeight": 3024,
                        "dateTimeOriginal": "2023-10-25T05:00:00.000Z",
                        "timeZone": null
                    }
                }
            ]
        }"#;

        let group: ImmichDuplicateGroupDto = serde_json::from_str(raw_tz).unwrap();
        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.winner.id, "asset-with-tz");
        assert_eq!(plan.metadata_update.date_time_original, None);
    }

    #[test]
    fn test_is_broken_asset_candidate_and_stem_duplicate_matching() {
        let healthy = ImmichDuplicateAssetDto {
            id: "healthy-1".to_string(),
            original_file_name: "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6.heic"
                .to_string(),
            file_created_at: Some("2020-06-18T14:59:25.000Z".to_string()),
            thumbhash: Some("IQgK...".to_string()),
            is_offline: false,
            asset_type: Some("IMAGE".to_string()),
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: Some(4032),
                exif_image_height: Some(3024),
                date_time_original: Some("2020-06-18T14:59:25.000Z".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!is_broken_asset_candidate(&healthy));

        let missing_thumbhash = ImmichDuplicateAssetDto {
            id: "broken-1".to_string(),
            thumbhash: None,
            ..healthy.clone()
        };
        assert!(is_broken_asset_candidate(&missing_thumbhash));

        let offline = ImmichDuplicateAssetDto {
            id: "broken-2".to_string(),
            is_offline: true,
            ..healthy.clone()
        };
        assert!(is_broken_asset_candidate(&offline));

        let trashed = ImmichDuplicateAssetDto {
            id: "trashed-1".to_string(),
            is_trashed: true,
            thumbhash: None,
            ..healthy.clone()
        };
        assert!(!is_broken_asset_candidate(&trashed));

        let hidden_vis = ImmichDuplicateAssetDto {
            id: "hidden-1".to_string(),
            visibility: Some("hidden".to_string()),
            thumbhash: None,
            ..healthy.clone()
        };
        assert!(!is_broken_asset_candidate(&hidden_vis));

        let hidden_flag = ImmichDuplicateAssetDto {
            id: "hidden-2".to_string(),
            is_visible: Some(false),
            thumbhash: None,
            ..healthy.clone()
        };
        assert!(!is_broken_asset_candidate(&hidden_flag));

        let healthy_video = ImmichDuplicateAssetDto {
            id: "video-1".to_string(),
            asset_type: Some("VIDEO".to_string()),
            thumbhash: Some("VQ...".to_string()),
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: None,
                exif_image_height: None,
                ..Default::default()
            }),
            ..healthy.clone()
        };
        assert!(!is_broken_asset_candidate(&healthy_video));

        assert_eq!(
            normalize_filename_stem("IMG_9112+1.jpg"),
            "img_9112".to_string()
        );
        assert_eq!(
            normalize_filename_stem("IMG_9112 (2).HEIC"),
            "img_9112".to_string()
        );
        assert_eq!(
            normalize_filename_stem("Notes_180822_050441_069_1(1).jpg"),
            "notes_180822_050441_069_1".to_string()
        );
        assert_eq!(
            normalize_filename_stem("20190131_122747(1).jpg"),
            "20190131_122747".to_string()
        );
        assert_eq!(
            normalize_filename_stem("trip (2024).jpg"),
            "trip (2024)".to_string()
        );
        assert_eq!(
            normalize_filename_stem("20190131_122747(0).jpg"),
            "20190131_122747(0)".to_string()
        );
        assert_eq!(normalize_filename_stem("(1).jpg"), "(1)".to_string());

        let no_exif_dto = ImmichDuplicateAssetDto {
            id: "no-exif-1".to_string(),
            original_file_name: "20190131_122747.jpg".to_string(),
            file_created_at: Some("2019-01-31T12:27:47Z".to_string()),
            file_modified_at: Some("2019-01-31T12:27:47Z".to_string()),
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: Some(3024),
                exif_image_height: Some(4032),
                date_time_original: None,
                ..Default::default()
            }),
            ..healthy.clone()
        };
        assert!(asset_capture_iso(&no_exif_dto).is_some());
        assert_eq!(asset_exif_capture_iso(&no_exif_dto), None);
        assert!(!has_camera_exif(&no_exif_dto));
        assert_eq!(
            normalize_filename_stem("20200618_235925.heic"),
            "20200618_235925".to_string()
        );

        let mut healthy_map: HashMap<String, Vec<HealthyAssetRef>> = HashMap::new();
        healthy_map.insert(
            normalize_filename_stem("IMG_9112.heic"),
            vec![HealthyAssetRef {
                id: "healthy-short".to_string(),
                original_file_name: "IMG_9112.heic".to_string(),
                capture_ts: Some(1_700_000_000),
                media_kind: "IMAGE",
            }],
        );
        healthy_map.insert(
            normalize_filename_stem("IMG_0480.HEIC"),
            vec![HealthyAssetRef {
                id: "healthy-heic-0480".to_string(),
                original_file_name: "IMG_0480.HEIC".to_string(),
                capture_ts: Some(1_700_000_000),
                media_kind: "IMAGE",
            }],
        );
        healthy_map.insert(
            normalize_filename_stem(&healthy.original_file_name),
            vec![HealthyAssetRef {
                id: healthy.id.clone(),
                original_file_name: healthy.original_file_name.clone(),
                capture_ts: asset_capture_epoch_secs(&healthy),
                media_kind: "IMAGE",
            }],
        );

        let broken_mov_0480 = ImmichDuplicateAssetDto {
            id: "broken-mov-0480".to_string(),
            original_file_name: "IMG_0480.MOV".to_string(),
            file_created_at: Some("2023-11-14T22:13:20Z".to_string()),
            asset_type: Some("VIDEO".to_string()),
            thumbhash: None,
            exif_info: None,
            ..Default::default()
        };
        assert!(find_healthy_duplicate(&broken_mov_0480, &healthy_map).is_none());

        healthy_map
            .get_mut(&normalize_filename_stem("IMG_0480.HEIC"))
            .unwrap()
            .push(HealthyAssetRef {
                id: "healthy-mov-0480".to_string(),
                original_file_name: "IMG_0480.MOV".to_string(),
                capture_ts: Some(1_700_000_000),
                media_kind: "VIDEO",
            });
        assert_eq!(
            find_healthy_duplicate(&broken_mov_0480, &healthy_map).map(|h| h.id.as_str()),
            Some("healthy-mov-0480")
        );

        let short_broken_same_day = ImmichDuplicateAssetDto {
            id: "broken-short-1".to_string(),
            original_file_name: "IMG_9112+1.jpg".to_string(),
            file_created_at: Some("2023-11-14T22:20:00Z".to_string()),
            thumbhash: None,
            exif_info: None,
            ..Default::default()
        };
        assert_eq!(
            find_healthy_duplicate(&short_broken_same_day, &healthy_map).map(|h| h.id.as_str()),
            Some("healthy-short")
        );

        let short_broken_different_year = ImmichDuplicateAssetDto {
            id: "broken-short-2".to_string(),
            original_file_name: "IMG_9112.jpg".to_string(),
            file_created_at: Some("2021-01-01T00:00:00Z".to_string()),
            thumbhash: None,
            exif_info: None,
            ..Default::default()
        };
        assert!(find_healthy_duplicate(&short_broken_different_year, &healthy_map).is_none());

        let long_broken_no_ts = ImmichDuplicateAssetDto {
            id: "broken-long-1".to_string(),
            original_file_name: "P20200618_235925010_B78EA2DB-0155-4834-B7D3-90045E20A6C6+1.heic"
                .to_string(),
            file_created_at: None,
            thumbhash: None,
            exif_info: None,
            ..Default::default()
        };
        assert_eq!(
            find_healthy_duplicate(&long_broken_no_ts, &healthy_map).map(|h| h.id.as_str()),
            Some("healthy-1")
        );
    }

    #[test]
    fn test_is_restorable_trashed_livephoto_mov() {
        let base = ImmichDuplicateAssetDto {
            id: "mov-1".to_string(),
            original_file_name: "IMG_0480.MOV".to_string(),
            is_trashed: true,
            asset_type: Some("VIDEO".to_string()),
            ..Default::default()
        };
        assert!(is_restorable_trashed_livephoto_mov(&base));

        let lowercase_mov = ImmichDuplicateAssetDto {
            id: "mov-2".to_string(),
            original_file_name: "img_0477.mov".to_string(),
            ..base.clone()
        };
        assert!(is_restorable_trashed_livephoto_mov(&lowercase_mov));

        let active_mov = ImmichDuplicateAssetDto {
            is_trashed: false,
            ..base.clone()
        };
        assert!(!is_restorable_trashed_livephoto_mov(&active_mov));

        let trashed_heic = ImmichDuplicateAssetDto {
            id: "heic-1".to_string(),
            original_file_name: "BROKEN.heic".to_string(),
            asset_type: Some("IMAGE".to_string()),
            ..base.clone()
        };
        assert!(!is_restorable_trashed_livephoto_mov(&trashed_heic));

        let trashed_mp4 = ImmichDuplicateAssetDto {
            id: "mp4-1".to_string(),
            original_file_name: "CLIP_0001.mp4".to_string(),
            ..base.clone()
        };
        assert!(!is_restorable_trashed_livephoto_mov(&trashed_mp4));

        let empty_id = ImmichDuplicateAssetDto {
            id: "   ".to_string(),
            ..base
        };
        assert!(!is_restorable_trashed_livephoto_mov(&empty_id));
    }

    #[test]
    fn test_evaluate_duplicate_group_protects_raw_over_jpg_missing_dims_and_near_res() {
        // Case A: RAW missing EXIF dims vs full-res JPG -> RAW must still win
        let group_missing_dims = ImmichDuplicateGroupDto {
            duplicate_id: "dup-raw-nodims".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "jpg-full".to_string(),
                    original_file_name: "IMG_100.jpg".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(3_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "raw-nodims".to_string(),
                    original_file_name: "IMG_100.dng".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: None,
                        exif_image_height: None,
                        file_size_in_byte: Some(25_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_a) = evaluate_duplicate_group(&group_missing_dims)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_a.winner.id, "raw-nodims");

        // Case B: RAW 4000x3000 vs JPG 4032x3024 (within 5% pixel diff) -> RAW must win
        let group_near_res = ImmichDuplicateGroupDto {
            duplicate_id: "dup-raw-near".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "jpg-slightly-larger".to_string(),
                    original_file_name: "IMG_101.jpg".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(3_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "raw-arw".to_string(),
                    original_file_name: "IMG_101.ARW".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4000),
                        exif_image_height: Some(3000),
                        file_size_in_byte: Some(24_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan_b) = evaluate_duplicate_group(&group_near_res)
        else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan_b.winner.id, "raw-arw");
    }

    #[test]
    fn test_evaluate_duplicate_group_excludes_hidden_locked_and_deprioritizes_offline_broken() {
        let group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-health".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "offline-huge".to_string(),
                    original_file_name: "IMG_200.dng".to_string(),
                    is_offline: true,
                    thumbhash: Some("hash".to_string()),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(6000),
                        exif_image_height: Some(4000),
                        file_size_in_byte: Some(40_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "locked-asset".to_string(),
                    original_file_name: "IMG_200_locked.heic".to_string(),
                    visibility: Some("locked".to_string()),
                    thumbhash: Some("hash".to_string()),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "hidden-asset".to_string(),
                    original_file_name: "IMG_200_hidden.heic".to_string(),
                    visibility: Some("hidden".to_string()),
                    thumbhash: Some("hash".to_string()),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "healthy-heic".to_string(),
                    original_file_name: "IMG_200.heic".to_string(),
                    is_offline: false,
                    thumbhash: Some("hash".to_string()),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(2_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };

        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.winner.id, "healthy-heic");
        assert_eq!(plan.loser_ids, vec!["offline-huge".to_string()]);
    }

    #[test]
    fn test_evaluate_duplicate_group_unlinks_shared_live_photo_video_id() {
        let group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-shared-live".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "win-heic".to_string(),
                    original_file_name: "IMG_300.heic".to_string(),
                    live_photo_video_id: Some("shared-mov-1".to_string()),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(2_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "lose-jpg".to_string(),
                    original_file_name: "IMG_300.jpg".to_string(),
                    live_photo_video_id: Some("shared-mov-1".to_string()),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(1_500_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };

        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.winner.id, "win-heic");
        assert_eq!(plan.merged_live_photo_video_id, None);
        assert_eq!(plan.loser_ids, vec!["lose-jpg".to_string()]);
        assert_eq!(
            plan.loser_ids_to_unlink_live_video,
            vec!["lose-jpg".to_string()],
            "loser sharing the winner's livePhotoVideoId MUST be unlinked before trashing"
        );
    }

    #[test]
    fn test_evaluate_duplicate_group_guards_date_only_filename_and_merges_descriptions_and_gps() {
        let group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-meta-guards".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "win-cam".to_string(),
                    original_file_name: "IMG_5500.heic".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(2_000_000),
                        make: Some("Apple".to_string()),
                        model: Some("iPhone 15 Pro".to_string()),
                        date_time_original: Some("2024-08-15T14:00:00+09:00".to_string()),
                        description: Some("원본 메모".to_string()),
                        latitude: Some(f64::NAN),
                        longitude: Some(127.0),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "lose-poster-name".to_string(),
                    original_file_name: "20190301_event_poster.jpg".to_string(),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(4032),
                        exif_image_height: Some(3024),
                        file_size_in_byte: Some(1_500_000),
                        description: Some("추가 설명".to_string()),
                        latitude: Some(37.5665),
                        longitude: Some(126.9780),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };

        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.winner.id, "win-cam");
        assert_eq!(
            plan.metadata_update.date_time_original, None,
            "date-only 8-digit filename token must not override valid camera EXIF"
        );
        assert_eq!(
            plan.metadata_update.description.as_deref(),
            Some("원본 메모\n\n추가 설명")
        );
        assert_eq!(plan.metadata_update.latitude, Some(37.5665));
        assert_eq!(plan.metadata_update.longitude, Some(126.9780));
    }

    #[test]
    fn test_parse_immich_duration_secs() {
        assert_eq!(parse_immich_duration_secs(Some("0:00:00.00000")), None);
        assert_eq!(parse_immich_duration_secs(Some("")), None);
        let d1 = parse_immich_duration_secs(Some("0:01:23.500000")).unwrap();
        assert!((d1 - 83.5).abs() < 1e-6);
        let d2 = parse_immich_duration_secs(Some("02:10.25")).unwrap();
        assert!((d2 - 130.25).abs() < 1e-6);
    }

    #[test]
    fn test_raw_with_null_thumbhash_still_beats_lowres_jpg() {
        let group = ImmichDuplicateGroupDto {
            duplicate_id: "dup-raw-nothumb".to_string(),
            assets: vec![
                ImmichDuplicateAssetDto {
                    id: "lowres-jpg".to_string(),
                    original_file_name: "IMG_900.jpg".to_string(),
                    thumbhash: Some("valid-thumbhash".to_string()),
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(640),
                        exif_image_height: Some(480),
                        file_size_in_byte: Some(120_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ImmichDuplicateAssetDto {
                    id: "raw-null-thumb".to_string(),
                    original_file_name: "IMG_900.dng".to_string(),
                    thumbhash: None,
                    exif_info: Some(ImmichExifInfoDto {
                        exif_image_width: Some(6000),
                        exif_image_height: Some(4000),
                        file_size_in_byte: Some(35_000_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        };
        let DuplicateGroupEvaluation::Merge(plan) = evaluate_duplicate_group(&group) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(
            plan.winner.id, "raw-null-thumb",
            "temporary thumbhash: null on healthy RAW must never demote it below a low-res JPG"
        );
    }

    #[test]
    fn test_build_duplicate_merge_plan_with_winner_keeps_winner_locked_on_partial_hold() {
        // Initial group has 3 assets: 12MP held-back video/image, 10MP JPG (winner), 9.8MP HEIC (loser).
        // When dropping the 12MP asset, build_duplicate_merge_plan_with_winner MUST keep the 10MP JPG
        // as winner instead of flipping to 9.8MP HEIC due to effective_max_px change.
        let winner = ImmichDuplicateAssetDto {
            id: "win-10mp-jpg".to_string(),
            original_file_name: "IMG_10.jpg".to_string(),
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: Some(4000),
                exif_image_height: Some(2500), // 10.0MP
                file_size_in_byte: Some(3_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        let verified_loser = ImmichDuplicateAssetDto {
            id: "lose-98mp-heic".to_string(),
            original_file_name: "IMG_10.heic".to_string(),
            is_favorite: true,
            exif_info: Some(ImmichExifInfoDto {
                exif_image_width: Some(3920),
                exif_image_height: Some(2500), // 9.8MP (98% of 10MP)
                file_size_in_byte: Some(2_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };

        let DuplicateGroupEvaluation::Merge(plan) = build_duplicate_merge_plan_with_winner(
            "dup-partial".to_string(),
            winner,
            vec![verified_loser],
        ) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(plan.winner.id, "win-10mp-jpg");
        assert_eq!(plan.loser_ids, vec!["lose-98mp-heic".to_string()]);
        assert_eq!(plan.metadata_update.is_favorite, Some(true));
    }

    #[test]
    fn test_immich_v3_numeric_duration_and_flexible_stack_deserialization() {
        let raw = r#"[
            {
                "duplicateId": "dup-v3",
                "assets": [
                    {
                        "id": "vid-v3-ms",
                        "originalFileName": "CLIP_V3.mp4",
                        "type": "VIDEO",
                        "duration": 83500,
                        "stack": { "id": "stack-1", "assetCount": "2", "primaryAssetId": "vid-v3-ms" }
                    },
                    {
                        "id": "img-v3-zero",
                        "originalFileName": "IMG_V3.heic",
                        "type": "IMAGE",
                        "duration": 0,
                        "stack": []
                    },
                    {
                        "id": "vid-v2-str",
                        "originalFileName": "CLIP_V2.mp4",
                        "type": "VIDEO",
                        "duration": "0:01:23.500000",
                        "stack": [{ "id": "legacy-primary" }]
                    },
                    {
                        "id": "img-null",
                        "originalFileName": "IMG_NULL.jpg",
                        "type": "IMAGE",
                        "duration": null,
                        "stack": null
                    }
                ]
            }
        ]"#;

        let groups: Vec<ImmichDuplicateGroupDto> = serde_json::from_str(raw).unwrap();
        assert_eq!(groups.len(), 1);
        let assets = &groups[0].assets;
        assert_eq!(assets.len(), 4);

        let d_v3 = parse_immich_duration_secs(assets[0].duration.as_deref()).unwrap();
        assert!((d_v3 - 83.5).abs() < 1e-6);
        assert_eq!(asset_stack_id(&assets[0]), Some("stack-1"));
        assert_eq!(assets[0].stack.as_ref().unwrap().asset_count, 2);

        assert_eq!(
            parse_immich_duration_secs(assets[1].duration.as_deref()),
            None
        );
        assert_eq!(asset_stack_id(&assets[1]), None);

        let d_v2 = parse_immich_duration_secs(assets[2].duration.as_deref()).unwrap();
        assert!((d_v2 - 83.5).abs() < 1e-6);
        assert_eq!(asset_stack_id(&assets[2]), Some("legacy-primary"));

        assert_eq!(
            parse_immich_duration_secs(assets[3].duration.as_deref()),
            None
        );
        assert_eq!(asset_stack_id(&assets[3]), None);

        // Round-trip serialization/deserialization must preserve duration (seconds) and stack
        let roundtrip_json = serde_json::to_string(&groups).unwrap();
        let roundtrip_groups: Vec<ImmichDuplicateGroupDto> =
            serde_json::from_str(&roundtrip_json).unwrap();
        let d_rt =
            parse_immich_duration_secs(roundtrip_groups[0].assets[0].duration.as_deref()).unwrap();
        assert!((d_rt - 83.5).abs() < 1e-6);
        assert_eq!(
            asset_stack_id(&roundtrip_groups[0].assets[0]),
            Some("stack-1")
        );

        // Nullable bools, float/string EXIF fields, null array items, and v3 album detail omitting assets
        let messy_dup = r#"[
            {
                "duplicateId": "dup-messy",
                "assets": [
                    null,
                    {
                        "id": "asset-messy",
                        "originalFileName": "MESSY.jpg",
                        "isFavorite": null,
                        "isArchived": null,
                        "isTrashed": null,
                        "isOffline": null,
                        "tags": [null, { "id": "t1", "name": "ok" }],
                        "exifInfo": {
                            "fileSizeInByte": "3145728",
                            "exifImageWidth": 4032.0,
                            "exifImageHeight": "3024",
                            "rating": 5.0,
                            "latitude": "37.5665",
                            "longitude": 126.978,
                            "make": 1234
                        }
                    }
                ]
            }
        ]"#;
        let messy_groups: Vec<ImmichDuplicateGroupDto> = serde_json::from_str(messy_dup).unwrap();
        assert_eq!(messy_groups[0].assets.len(), 1);
        let a = &messy_groups[0].assets[0];
        assert!(!a.is_favorite && !a.is_archived && !a.is_trashed && !a.is_offline);
        assert_eq!(a.tags.len(), 1);
        let exif = a.exif_info.as_ref().unwrap();
        assert_eq!(exif.file_size_in_byte, Some(3_145_728));
        assert_eq!(exif.exif_image_width, Some(4032));
        assert_eq!(exif.exif_image_height, Some(3024));
        assert_eq!(exif.rating, Some(5));
        assert!((exif.latitude.unwrap() - 37.5665).abs() < 1e-6);
        assert_eq!(exif.make.as_deref(), Some("1234"));

        let v3_album_json = r#"{ "id": "alb-1", "albumName": "Trip", "assetCount": "12" }"#;
        let v3_album: ImmichAlbumDetailDto = serde_json::from_str(v3_album_json).unwrap();
        assert_eq!(v3_album.asset_count, 12);
        assert!(v3_album.assets.is_empty());
    }

    #[test]
    fn test_resolve_absorbed_iphone_filename_preserves_winner_extension_and_guards_edges() {
        let make_asset = |id: &str, name: &str, path: Option<&str>| ImmichDuplicateAssetDto {
            id: id.to_string(),
            original_file_name: name.to_string(),
            original_path: path.map(str::to_string),
            ..Default::default()
        };

        // 1. PNG Winner + JPEG Loser -> IMG_0208.PNG (keeps Winner lossless extension)
        let w_png = make_asset(
            "w1",
            "P20190422_001527000_D5E04D99.PNG",
            Some("/upload/library/uuid.PNG"),
        );
        let l_jpg = make_asset("l1", "IMG_0208.jpeg", Some("/upload/library/l1.jpeg"));
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_png, &[l_jpg]).as_deref(),
            Some("IMG_0208.PNG")
        );

        // 2. Lowercase img_3434.jpg normalizes prefix to IMG_3434.JPG
        let w_jpg = make_asset(
            "w2",
            "P20251222_155528312_UUID.JPG",
            Some("/upload/library/w2.JPG"),
        );
        let l_lower = make_asset("l2", "img_3434.jpg", None);
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_jpg, &[l_lower]).as_deref(),
            Some("IMG_3434.JPG")
        );

        // 3. Already iPhone Winner -> None
        let w_iphone = make_asset("w3", "IMG_9112.HEIC", Some("/upload/library/w3.HEIC"));
        let l_other = make_asset("l3", "IMG_9113.JPG", None);
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_iphone, &[l_other]),
            None
        );

        // 4. Non-extension dot token (.2) must NOT produce IMG_0208.2
        let w_dot = make_asset("w4", "P20190422_foo_v1.2", None);
        let l_ok = make_asset("l4", "IMG_0208.jpg", None);
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_dot, &[l_ok.clone()]),
            None
        );

        // 5. Path extension mismatch rejects suspicious filename extension
        let w_mismatch = make_asset("w5", "P20190422_foo.v1", Some("/upload/library/w5.PNG"));
        assert_eq!(resolve_absorbed_iphone_filename(&w_mismatch, &[l_ok]), None);

        // 6. Stem-only legacy API response (no dot on Winner or Loser)
        let w_stem = make_asset(
            "w6",
            "P20251222_155528312_UUID",
            Some("/upload/library/w6.JPG"),
        );
        let l_stem = make_asset("l6", "img_3434", Some("/upload/library/l6.JPG"));
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_stem, &[l_stem]).as_deref(),
            Some("IMG_3434")
        );

        // 7. No canonical iPhone loser -> None
        let l_suffixed = make_asset("l7", "IMG_3434+1.JPG", None);
        assert_eq!(
            resolve_absorbed_iphone_filename(&w_jpg, &[l_suffixed]),
            None
        );

        // 8. Partial-hold integration: build_duplicate_merge_plan_with_winner only absorbs verified losers
        let DuplicateGroupEvaluation::Merge(plan) = build_duplicate_merge_plan_with_winner(
            "dup-absorb".to_string(),
            w_png,
            vec![make_asset("l8", "IMG_0208.jpeg", None)],
        ) else {
            panic!("Expected Merge plan");
        };
        assert_eq!(
            plan.merged_original_file_name.as_deref(),
            Some("IMG_0208.PNG")
        );
    }

    #[tokio::test]
    async fn test_fetch_single_active_asset_sample_parses_checksum_and_handles_empty_or_error() {
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let target = ImmichTarget::new(
            server.uri(),
            "test-api-key".to_string(),
            RateLimiter::new(200.0, 0),
        );

        let b64_sha1 = base64::engine::general_purpose::STANDARD.encode([0xabu8; 20]);
        let expected_hex = "ab".repeat(20);

        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(header("x-api-key", "test-api-key"))
            .and(body_json(json!({
                "page": 1,
                "size": 1,
                "withArchived": true
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [{
                        "id": "asset-uuid-1",
                        "originalFileName": "IMG_0001.HEIC",
                        "checksum": b64_sha1
                    }]
                }
            })))
            .mount(&server)
            .await;

        let sample = target.fetch_single_active_asset_sample().await.unwrap();
        assert_eq!(
            sample,
            Some(("asset-uuid-1".to_string(), Some(expected_hex)))
        );

        server.reset().await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": { "items": [] }
            })))
            .mount(&server)
            .await;

        let empty = target.fetch_single_active_asset_sample().await.unwrap();
        assert_eq!(empty, None);

        server.reset().await;
        // Fallback test: 400 on `withArchived` retries cleanly without `withArchived`
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_json(json!({
                "page": 1,
                "size": 1,
                "withArchived": true
            })))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_string("property withArchived should not exist"),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .and(body_json(json!({
                "page": 1,
                "size": 1
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets": {
                    "items": [{
                        "id": "asset-uuid-fallback",
                        "originalFileName": "IMG_0002.HEIC"
                    }]
                }
            })))
            .mount(&server)
            .await;

        let fallback = target.fetch_single_active_asset_sample().await.unwrap();
        assert_eq!(fallback, Some(("asset-uuid-fallback".to_string(), None)));

        server.reset().await;
        Mock::given(method("POST"))
            .and(path("/api/search/metadata"))
            .respond_with(ResponseTemplate::new(500).set_body_string("db error"))
            .mount(&server)
            .await;

        assert!(target.fetch_single_active_asset_sample().await.is_err());
    }

    #[tokio::test]
    async fn test_create_stack_preserves_primary_order_and_deduplicates() {
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(header("x-api-key", "test-key"))
            .and(body_json(json!({
                "assetIds": ["winner-1", "burst-2", "burst-3"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-uuid-99",
                "primaryAssetId": "winner-1",
                "assets": []
            })))
            .mount(&server)
            .await;

        let target = ImmichTarget::new(
            server.uri(),
            "test-key".to_string(),
            RateLimiter::new(50.0, 1),
        );
        let input = vec![
            " winner-1 ".to_string(),
            "burst-2".to_string(),
            "winner-1".to_string(),
            "   ".to_string(),
            "burst-3".to_string(),
            "burst-2".to_string(),
        ];
        let created = target.create_stack(&input).await.unwrap();
        assert_eq!(created.id, "stack-uuid-99");
        assert_eq!(created.primary_asset_id.as_deref(), Some("winner-1"));
    }

    #[tokio::test]
    async fn test_create_stack_rejects_fewer_than_two_assets() {
        let target = ImmichTarget::new(
            "http://127.0.0.1:9999".to_string(),
            "test-key".to_string(),
            RateLimiter::new(50.0, 0),
        );
        let err_empty = target.create_stack(&[]).await.unwrap_err();
        assert!(err_empty.to_string().contains("최소 2개 이상"));

        let err_dup = target
            .create_stack(&["same-id".to_string(), " same-id ".to_string()])
            .await
            .unwrap_err();
        assert!(err_dup.to_string().contains("최소 2개 이상"));
    }
}
