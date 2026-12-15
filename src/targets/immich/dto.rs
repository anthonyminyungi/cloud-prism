use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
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

pub(super) async fn decode_json_response<T: serde::de::DeserializeOwned>(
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
pub(super) struct ImmichSearchMetadataResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub(super) assets: ImmichSearchAssetPage,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ImmichSearchAssetPage {
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    pub(super) items: Vec<ImmichAlbumAsset>,
    #[serde(default)]
    pub(super) next_page: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ImmichFullSearchMetadataResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub(super) assets: ImmichFullSearchAssetPage,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ImmichFullSearchAssetPage {
    #[serde(default, deserialize_with = "deserialize_vec_skip_nulls")]
    pub(super) items: Vec<ImmichDuplicateAssetDto>,
    #[serde(default)]
    pub(super) next_page: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ImmichTimeBucketSummary {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub(super) time_bucket: String,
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


#[derive(Debug, Serialize)]
pub(super) struct BulkUploadCheckRequest<'a> {
    pub(super) assets: Vec<BulkUploadCheckItem<'a>>,
}

#[derive(Debug, Serialize)]
pub(super) struct BulkUploadCheckItem<'a> {
    pub(super) id: &'a str,
    pub(super) checksum: &'a str,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct BulkUploadCheckResponse {
    #[serde(default)]
    pub(super) results: Vec<BulkUploadCheckResultDto>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BulkUploadCheckResultDto {
    #[serde(default)]
    pub(super) id: String,
    #[serde(default)]
    pub(super) action: String,
    #[serde(default)]
    pub(super) asset_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct AssetUploadResponse {
    #[serde(default)]
    pub(super) id: Option<String>,
    #[serde(default)]
    pub(super) status: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ImmichAssetStatusDto {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub(super) id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub(super) is_trashed: bool,
    #[serde(default)]
    pub(super) checksum: Option<String>,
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


#[derive(Debug, Clone)]
pub enum SmartSearchOutcome {
    Hits(Vec<ImmichDuplicateAssetDto>),
    UnsupportedOrEmpty,
}


#[derive(Debug, Clone, Default)]
pub struct TrashedAssetIndex {
    pub ids: HashSet<String>,
    pub by_sha1: HashMap<String, ImmichDuplicateAssetDto>,
}

