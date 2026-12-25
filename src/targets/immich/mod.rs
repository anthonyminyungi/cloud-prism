mod dto;
mod merge_rules;
#[cfg(test)]
mod tests;

pub use dto::{
    AssetMetadataUpdateRequest, DuplicateGroupEvaluation, DuplicateMergePlan, HealthyAssetRef,
    ImmichAlbumAsset, ImmichAlbumDetailDto, ImmichAlbumSummaryDto, ImmichAssetStackDto,
    ImmichCreatedStackDto, ImmichDuplicateAssetDto, ImmichDuplicateGroupDto, ImmichExifInfoDto,
    ImmichTagDto, SmartSearchOutcome, ThumbnailHealth, TrashedAssetIndex,
};
pub use merge_rules::*;

use crate::config::normalize_base_url;
use crate::db::FileRecord;
use crate::limiter::RateLimiter;
use crate::router::{SyncResultKind, TargetType};
use crate::sources::{
    build_target_http_client, stream_response_to_temp, DownloadedSourceFile, ExtractedLivePhoto,
    SidecarAssetMetadata, IO_STREAM_BUFFER_SIZE,
};
use crate::targets::{TargetProvider, UploadContext, UploadOutcome, VerifyStatus};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use dto::{
    decode_json_response, AssetUploadResponse, BulkUploadCheckItem, BulkUploadCheckRequest,
    BulkUploadCheckResponse, ImmichAssetStatusDto, ImmichFullSearchMetadataResponse,
    ImmichSearchMetadataResponse, ImmichTimeBucketSummary,
};
use futures::stream::{self, StreamExt};
use reqwest::multipart::{Form, Part};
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
        self.search_active_assets_page(page, size, "IMAGE", visibility)
            .await
    }

    pub async fn search_active_videos_page(
        &self,
        page: u32,
        size: u32,
        visibility: Option<&str>,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        self.search_active_assets_page(page, size, "VIDEO", visibility)
            .await
    }

    async fn search_active_assets_page(
        &self,
        page: u32,
        size: u32,
        media_type: &str,
        visibility: Option<&str>,
    ) -> Result<(Vec<ImmichDuplicateAssetDto>, Option<u32>)> {
        let url = self.endpoint(ENDPOINT_SEARCH_METADATA);
        let label = if media_type == "VIDEO" {
            "동영상"
        } else {
            "사진"
        };
        let mut resp = None;
        for include_stacked in [true, false] {
            let mut payload = json!({
                "isTrashed": false,
                "type": media_type,
                "withExif": true,
                "size": size,
                "page": page
            });
            if include_stacked {
                payload["withStacked"] = json!(true);
            }
            if let Some(vis) = visibility {
                payload["visibility"] = json!(vis);
            }
            let r = self
                .limiter
                .send_with_retry(|| {
                    self.client
                        .post(&url)
                        .header(HEADER_API_KEY, &self.api_key)
                        .json(&payload)
                })
                .await?;
            let status = r.status();
            if include_stacked
                && (status == reqwest::StatusCode::BAD_REQUEST
                    || status == reqwest::StatusCode::UNPROCESSABLE_ENTITY)
            {
                // Older Immich versions reject `withStacked`; retry once without it.
                continue;
            }
            resp = Some(r);
            break;
        }
        let resp = resp.expect("search_active_assets_page loop always sets resp on second attempt");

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
                "Immich 활성 {} 검색 실패 (HTTP {}): {}",
                label,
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
        self.search_smart_by_asset_id_for_type(query_asset_id, "IMAGE", size)
            .await
    }

    pub async fn search_smart_by_asset_id_for_type(
        &self,
        query_asset_id: &str,
        media_type: &str,
        size: u32,
    ) -> Result<SmartSearchOutcome> {
        let url = self.endpoint(ENDPOINT_SEARCH_SMART);
        let payload = json!({
            "queryAssetId": query_asset_id,
            "type": media_type,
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
