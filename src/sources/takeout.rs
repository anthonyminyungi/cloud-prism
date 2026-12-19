use crate::router::{SourceType, TargetRouter};
use crate::sources::{
    sanitize_filename, DownloadedSourceFile, ListPage, RemoteFile, SidecarAssetMetadata,
    SourceProvider, TempFileGuard, DEFAULT_FALLBACK_TIMESTAMP,
};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::{NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use zip::ZipArchive;

const MIN_PLAUSIBLE_EPOCH_SECS: i64 = 315_619_200; // 1980-01-02T00:00:00Z
const MAX_TEMP_FILENAME_BYTES: usize = 200;

fn normalized_entry_segments(entry_name: &str) -> Vec<&str> {
    let entry_name = entry_name
        .split_once("::")
        .map(|(_, e)| e)
        .unwrap_or(entry_name);
    let mut segments: Vec<&str> = entry_name
        .split(['/', '\\'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    if segments
        .first()
        .map(|s| s.eq_ignore_ascii_case("takeout"))
        .unwrap_or(false)
    {
        segments.remove(0);
    }
    segments
}

/// Strips the outer `Takeout/` wrapper and service root folder (`드라이브`, `Drive`, `Google 포토`, etc.)
/// so Google Drive folder structures inside a Takeout ZIP map cleanly under `/GoogleDrive/...` in Nextcloud.
pub fn normalize_takeout_parent_path(raw_parent: &str) -> String {
    let mut segments = normalized_entry_segments(raw_parent);

    if let Some(&first) = segments.first() {
        let lower = first.to_lowercase();
        if matches!(
            lower.as_str(),
            "드라이브"
                | "drive"
                | "내 드라이브"
                | "my drive"
                | "google 드라이브"
                | "google drive"
                | "google 포토"
                | "google photos"
                | "photos"
        ) {
            segments.remove(0);
        }
    }

    if segments.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", segments.join("/"))
    }
}

/// Returns `true` if a Takeout ZIP entry path (`resource_id`) originated from the Google Drive
/// service folder inside the archive (e.g. `Takeout/드라이브/...`, `Takeout/Drive/...`),
/// excluding `Google 포토` / `Google Photos`.
pub fn is_takeout_gdrive_entry(entry_name: &str) -> bool {
    let segments = normalized_entry_segments(entry_name);
    let Some(&service_root) = segments.first() else {
        return false;
    };

    matches!(
        service_root.to_lowercase().as_str(),
        "드라이브" | "drive" | "내 드라이브" | "my drive" | "google 드라이브" | "google drive"
    )
}

/// Returns `true` if a Takeout ZIP entry path originated from the Google Photos service folder.
pub fn is_takeout_photos_entry(entry_name: &str) -> bool {
    let segments = normalized_entry_segments(entry_name);
    let Some(&service_root) = segments.first() else {
        return false;
    };

    matches!(
        service_root.to_lowercase().as_str(),
        "google 포토" | "google photos" | "photos"
    )
}

/// Returns `true` if a Google Photos Takeout entry resides inside `휴지통`/`Trash`/`Bin`
/// or `실패한 동영상`/`Failed Videos`.
pub fn is_takeout_photos_trash_or_failed(entry_name: &str) -> bool {
    let segments = normalized_entry_segments(entry_name);
    let Some(&service_root) = segments.first() else {
        return false;
    };
    if !matches!(
        service_root.to_lowercase().as_str(),
        "google 포토" | "google photos" | "photos"
    ) {
        return false;
    }
    let Some(&folder) = segments.get(1) else {
        return false;
    };
    matches!(
        folder.to_lowercase().as_str(),
        "휴지통" | "trash" | "bin" | "실패한 동영상" | "failed videos"
    )
}

/// Returns `true` if a Google Photos entry lives in a year folder (e.g. `Photos from 2024`,
/// `2024년 사진`, `2024`), used to prefer canonical library entries over duplicate album copies.
pub fn is_takeout_photos_year_folder(entry_name: &str) -> bool {
    let segments = normalized_entry_segments(entry_name);
    if !is_takeout_photos_entry(entry_name) {
        return false;
    }
    let Some(&folder) = segments.get(1) else {
        return false;
    };
    let lower = folder.to_lowercase();
    lower.starts_with("photos from ")
        || lower.ends_with("년 사진")
        || (lower.len() == 4 && lower.bytes().all(|b| b.is_ascii_digit()))
}

pub fn is_takeout_system_entry(entry_name: &str, filename: &str) -> bool {
    if entry_name
        .split(['/', '\\'])
        .any(|seg| seg.eq_ignore_ascii_case("__MACOSX"))
    {
        return true;
    }
    if filename.starts_with("._") {
        return true;
    }
    let lower_name = filename.to_lowercase();
    if matches!(
        lower_name.as_str(),
        "archive_browser.html" | "아카이브_브라우저.html" | ".ds_store" | "thumbs.db"
    ) {
        return true;
    }
    if is_takeout_photos_trash_or_failed(entry_name) {
        return true;
    }
    let lower_entry = entry_name.to_ascii_lowercase();
    if lower_entry.ends_with(".json") && !is_takeout_gdrive_entry(entry_name) {
        return true;
    }
    false
}

/// Builds a temp filename guaranteed to be `<= 200` UTF-8 bytes so long Korean/Unicode names
/// never trigger `ENAMETOOLONG` on Linux/NAS filesystems.
pub fn bounded_temp_filename(id_hash12: &str, filename: &str) -> String {
    let safe = sanitize_filename(filename);
    let candidate = format!("takeout_{}_{}", id_hash12, safe);
    if candidate.len() <= MAX_TEMP_FILENAME_BYTES {
        return candidate;
    }

    let prefix = format!("takeout_{}_", id_hash12);
    let (stem, ext_with_dot) = match safe.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() && e.len() <= 16 => (s, format!(".{}", e)),
        _ => (safe.as_str(), String::new()),
    };

    let budget = MAX_TEMP_FILENAME_BYTES
        .saturating_sub(prefix.len())
        .saturating_sub(ext_with_dot.len());
    let mut end = 0usize;
    for (idx, ch) in stem.char_indices() {
        let next = idx + ch.len_utf8();
        if next > budget {
            break;
        }
        end = next;
    }
    format!("{}{}{}", prefix, &stem[..end], ext_with_dot)
}

/// Validates that a file on disk is a complete, readable ZIP archive with a valid Central Directory.
pub fn validate_zip_file(path: &Path) -> Result<usize> {
    let file = File::open(path).map_err(|e| anyhow!("ZIP 파일 열기 실패: {}", e))?;
    let archive = ZipArchive::new(file)
        .map_err(|e| anyhow!("손상되었거나 완료되지 않은 ZIP 아카이브입니다: {}", e))?;
    Ok(archive.len())
}

pub fn zip_datetime_to_rfc3339(dt: Option<zip::DateTime>) -> String {
    let Some(dt) = dt else {
        return DEFAULT_FALLBACK_TIMESTAMP.to_string();
    };
    // Unset MS-DOS ZIP timestamps default to 1980-01-01 00:00:00
    if dt.year() <= 1980
        && dt.month() == 1
        && dt.day() == 1
        && dt.hour() == 0
        && dt.minute() == 0
        && dt.second() == 0
    {
        return DEFAULT_FALLBACK_TIMESTAMP.to_string();
    }
    NaiveDate::from_ymd_opt(dt.year() as i32, dt.month() as u32, dt.day() as u32)
        .and_then(|d| d.and_hms_opt(dt.hour() as u32, dt.minute() as u32, dt.second() as u32))
        .map(|naive| Utc.from_utc_datetime(&naive).to_rfc3339())
        .unwrap_or_else(|| DEFAULT_FALLBACK_TIMESTAMP.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TakeoutArchiveInfo {
    pub name: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ZipSignatureDto {
    pub name: String,
    pub size_bytes: u64,
    pub modified_secs: Option<i64>,
}

pub fn compute_zip_signatures(dir: impl AsRef<Path>) -> Result<Vec<ZipSignatureDto>> {
    let paths = list_zip_paths_in_dir(dir.as_ref())?;
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        let Some(name) = p.file_name().and_then(|n| n.to_str()).map(str::to_string) else {
            continue;
        };
        if let Ok(meta) = std::fs::metadata(&p) {
            let modified_secs = meta
                .modified()
                .ok()
                .and_then(|st| st.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64);
            out.push(ZipSignatureDto {
                name,
                size_bytes: meta.len(),
                modified_secs,
            });
        }
    }
    Ok(out)
}

/// Detects non-contiguous split Takeout ZIP sequences (e.g. `-001.zip` and `-003.zip` without `-002.zip`).
pub fn inspect_takeout_archive_warnings(archives: &[TakeoutArchiveInfo]) -> Vec<String> {
    let mut groups: BTreeMap<String, (usize, bool, BTreeSet<u32>)> = BTreeMap::new();
    for arch in archives {
        let stem = arch
            .name
            .strip_suffix(".zip")
            .or_else(|| arch.name.strip_suffix(".ZIP"))
            .unwrap_or(&arch.name);
        let Some((prefix, num_str)) = stem.rsplit_once('-') else {
            continue;
        };
        if prefix.is_empty()
            || !(2..=4).contains(&num_str.len())
            || !num_str.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        let Ok(num) = num_str.parse::<u32>() else {
            continue;
        };
        if num == 0 {
            continue;
        }
        let has_leading_zero = num_str.starts_with('0');
        let entry = groups
            .entry(prefix.to_string())
            .or_insert_with(|| (num_str.len(), has_leading_zero, BTreeSet::new()));
        entry.0 = entry.0.max(num_str.len());
        entry.1 |= has_leading_zero;
        entry.2.insert(num);
    }

    let mut warnings = Vec::new();
    for (prefix, (width, has_leading_zero, nums)) in groups {
        let Some(&max_num) = nums.iter().next_back() else {
            continue;
        };
        if max_num <= 1 {
            continue;
        }
        // Avoid false positives on single year-numbered archives like `takeout-2026.zip`.
        if nums.len() == 1 && (!has_leading_zero || max_num > 200) {
            continue;
        }
        let missing: Vec<String> = (1..=max_num)
            .filter(|n| !nums.contains(n))
            .map(|n| format!("{:0width$}", n, width = width))
            .collect();
        if !missing.is_empty() {
            let missing_preview = if missing.len() > 10 {
                format!("{} 외 {}개", missing[..10].join(", "), missing.len() - 10)
            } else {
                missing.join(", ")
            };
            warnings.push(format!(
                "분할 Takeout ZIP 번호 누락 의심 ({}): {}번 아카이브가 없습니다. 분할 ZIP이 빠지면 파일 누락 또는 촬영일(JSON) 매칭 실패가 발생할 수 있습니다.",
                prefix,
                missing_preview
            ));
        }
    }
    warnings
}

pub fn list_takeout_archives(dir: impl AsRef<Path>) -> Vec<TakeoutArchiveInfo> {
    let path = dir.as_ref();
    let Ok(entries) = std::fs::read_dir(path) else {
        return Vec::new();
    };
    let mut list: Vec<TakeoutArchiveInfo> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let p = e.path();
            let is_zip = p
                .extension()
                .and_then(|ext| ext.to_str())
                .map(|ext| ext.eq_ignore_ascii_case("zip"))
                .unwrap_or(false);
            if !is_zip {
                return None;
            }
            let name = p.file_name()?.to_str()?.to_string();
            let size_bytes = e.metadata().map(|m| m.len()).unwrap_or(0);
            Some(TakeoutArchiveInfo { name, size_bytes })
        })
        .collect();
    list.sort_by(|a, b| a.name.cmp(&b.name));
    list
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TakeoutSidecarMetadata {
    title: Option<String>,
    description: Option<String>,
    favorited: Option<bool>,
    photo_taken_time: Option<TakeoutTimestamp>,
    creation_time: Option<TakeoutTimestamp>,
    geo_data: Option<TakeoutGeoData>,
    geo_data_exif: Option<TakeoutGeoData>,
}

#[derive(Debug, Default, Deserialize)]
struct TakeoutTimestamp {
    timestamp: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct TakeoutGeoData {
    latitude: Option<f64>,
    longitude: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct ParsedTakeoutSidecar {
    pub title: Option<String>,
    pub timestamp: Option<String>,
    pub metadata: Option<SidecarAssetMetadata>,
}

const SIDECAR_TRUNC_PREFIX_CHARS: usize = 35;

fn first_n_chars(s: &str, n: usize) -> Option<String> {
    let mut chars = s.chars();
    let mut out = String::new();
    for _ in 0..n {
        out.push(chars.next()?);
    }
    Some(out)
}

#[derive(Debug, Clone)]
pub struct TakeoutArchiveIndex {
    zip_signatures: Vec<(PathBuf, u64, Option<SystemTime>)>,
    pub entry_to_zip: HashMap<String, PathBuf>,
    pub sidecar_to_zip: HashMap<String, PathBuf>,
    pub dir_sidecar_prefixes: HashMap<(String, String), Vec<(String, PathBuf)>>,
    pub non_media_count: usize,
}

pub struct GoogleTakeoutProvider {
    takeout_dir: PathBuf,
    index_cache: Arc<Mutex<Option<Arc<TakeoutArchiveIndex>>>>,
}

pub fn list_zip_paths_in_dir(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }

    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.extension()
                .and_then(|ext| ext.to_str())
                .map(|ext| ext.eq_ignore_ascii_case("zip"))
                .unwrap_or(false)
        })
        .collect();
    paths.sort();
    Ok(paths)
}

fn compute_zip_signatures_in_dir(dir: &Path) -> Result<Vec<(PathBuf, u64, Option<SystemTime>)>> {
    let paths = list_zip_paths_in_dir(dir)?;
    let mut sigs = Vec::with_capacity(paths.len());
    for p in paths {
        if let Ok(meta) = std::fs::metadata(&p) {
            sigs.push((p, meta.len(), meta.modified().ok()));
        }
    }
    Ok(sigs)
}

fn split_entry_dir_and_name(entry_name: &str) -> (&str, &str) {
    match entry_name.rsplit_once('/') {
        Some((dir, name)) => (dir, name),
        None => ("", entry_name),
    }
}

pub fn get_or_build_index_in_dir(
    takeout_dir: &Path,
    index_cache: &Mutex<Option<Arc<TakeoutArchiveIndex>>>,
) -> Result<Arc<TakeoutArchiveIndex>> {
    let sigs = compute_zip_signatures_in_dir(takeout_dir)?;
    if let Ok(guard) = index_cache.lock() {
        if let Some(ref cached) = *guard {
            if cached.zip_signatures == sigs {
                return Ok(Arc::clone(cached));
            }
        }
    }

    let mut entry_to_zip = HashMap::new();
    let mut sidecar_to_zip = HashMap::new();
    let mut dir_sidecar_prefixes: HashMap<(String, String), Vec<(String, PathBuf)>> =
        HashMap::new();
    let mut non_media_count = 0usize;

    for (zip_path, _, _) in &sigs {
        let Ok(file) = File::open(zip_path) else {
            continue;
        };
        let Ok(mut archive) = ZipArchive::new(file) else {
            continue;
        };

        for i in 0..archive.len() {
            let Ok(zf) = archive.by_index_raw(i) else {
                continue;
            };
            if zf.is_dir() {
                continue;
            }
            let entry_name = zf.name().to_string();
            let (dir_part, fname_part) = split_entry_dir_and_name(&entry_name);
            let filename = fname_part.to_string();

            if entry_name.to_ascii_lowercase().ends_with(".json")
                && !is_takeout_gdrive_entry(&entry_name)
            {
                if let std::collections::hash_map::Entry::Vacant(v) =
                    sidecar_to_zip.entry(entry_name.clone())
                {
                    v.insert(zip_path.clone());
                    if let Some(without_json) = filename
                        .strip_suffix(".json")
                        .or_else(|| filename.strip_suffix(".JSON"))
                    {
                        let (cand_prefix, _) = split_trailing_dup_number(without_json);
                        if let Some(prefix35) =
                            first_n_chars(cand_prefix, SIDECAR_TRUNC_PREFIX_CHARS)
                        {
                            dir_sidecar_prefixes
                                .entry((dir_part.to_string(), prefix35))
                                .or_default()
                                .push((filename, zip_path.clone()));
                        }
                    }
                }
                continue;
            }

            if is_takeout_system_entry(&entry_name, &filename) {
                continue;
            }

            if let std::collections::hash_map::Entry::Vacant(vacant) =
                entry_to_zip.entry(entry_name)
            {
                vacant.insert(zip_path.clone());
                if TargetRouter::classify(&filename, false).is_none() {
                    non_media_count += 1;
                }
            }
        }
    }

    let built = Arc::new(TakeoutArchiveIndex {
        zip_signatures: sigs,
        entry_to_zip,
        sidecar_to_zip,
        dir_sidecar_prefixes,
        non_media_count,
    });

    if let Ok(mut guard) = index_cache.lock() {
        *guard = Some(Arc::clone(&built));
    }

    Ok(built)
}

/// Splits a trailing duplicate number `(N)` from a string (e.g. `"IMG_1234(1)"` -> `("IMG_1234", Some("1"))`).
fn split_trailing_dup_number(s: &str) -> (&str, Option<&str>) {
    if !s.ends_with(')') {
        return (s, None);
    }
    let Some(open) = s.rfind('(') else {
        return (s, None);
    };
    let digits = &s[open + 1..s.len() - 1];
    if open > 0 && !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        (&s[..open], Some(digits))
    } else {
        (s, None)
    }
}

/// Strips `-edited`, `-수정됨`, `-편집됨` from a filename stem, returning the unedited filename if matched.
fn strip_edited_filename(filename: &str) -> Option<String> {
    let (stem, ext) = filename.rsplit_once('.')?;
    let lower_stem = stem.to_lowercase();
    for suffix in ["-edited", "-수정됨", "-편집됨"] {
        if lower_stem.ends_with(suffix) && stem.len() > suffix.len() {
            let cut = stem.len() - suffix.len();
            if stem.is_char_boundary(cut) {
                return Some(format!("{}.{}", &stem[..cut], ext));
            }
        }
    }
    None
}

fn parse_valid_geo(geo: Option<&TakeoutGeoData>) -> Option<(f64, f64)> {
    let g = geo?;
    let lat = g.latitude?;
    let lon = g.longitude?;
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
}

fn title_matches_variant(title: Option<&str>, variant_name: &str, base_no_dup: &str) -> bool {
    let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    if t.eq_ignore_ascii_case(variant_name) || t.eq_ignore_ascii_case(base_no_dup) {
        return true;
    }
    if let (Some((t_stem, t_ext)), Some((b_stem, b_ext))) =
        (t.rsplit_once('.'), base_no_dup.rsplit_once('.'))
    {
        if t_ext.eq_ignore_ascii_case(b_ext)
            && b_stem.chars().count() >= SIDECAR_TRUNC_PREFIX_CHARS
            && t_stem.to_lowercase().starts_with(&b_stem.to_lowercase())
        {
            return true;
        }
    }
    false
}

impl GoogleTakeoutProvider {
    pub fn new(takeout_dir: impl Into<PathBuf>) -> Self {
        Self {
            takeout_dir: takeout_dir.into(),
            index_cache: Arc::new(Mutex::new(None)),
        }
    }

    fn list_zip_paths(&self) -> Result<Vec<PathBuf>> {
        list_zip_paths_in_dir(&self.takeout_dir)
    }

    pub fn get_or_build_index(&self) -> Result<Arc<TakeoutArchiveIndex>> {
        get_or_build_index_in_dir(&self.takeout_dir, &self.index_cache)
    }

    /// Returns the number of non-media user files inside the Takeout ZIP archives
    /// that would be skipped when `enable_nextcloud` is false.
    pub fn count_unclassified_files(&self, enable_nextcloud: bool) -> Result<usize> {
        if enable_nextcloud {
            return Ok(0);
        }
        let idx = self.get_or_build_index()?;
        Ok(idx.non_media_count)
    }

    fn parse_sidecar_json(json_bytes: &[u8]) -> Option<ParsedTakeoutSidecar> {
        let meta: TakeoutSidecarMetadata = serde_json::from_slice(json_bytes).ok()?;
        let parse_ts = |ts: Option<TakeoutTimestamp>| -> Option<String> {
            let secs = ts?.timestamp?.trim().parse::<i64>().ok()?;
            if secs <= MIN_PLAUSIBLE_EPOCH_SECS {
                return None;
            }
            Utc.timestamp_opt(secs, 0)
                .single()
                .map(|dt| dt.to_rfc3339())
        };
        let timestamp = parse_ts(meta.photo_taken_time).or_else(|| parse_ts(meta.creation_time));

        let coords = parse_valid_geo(meta.geo_data.as_ref())
            .or_else(|| parse_valid_geo(meta.geo_data_exif.as_ref()));
        let description = meta
            .description
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let is_favorite = if meta.favorited == Some(true) {
            Some(true)
        } else {
            None
        };

        let sidecar_meta = SidecarAssetMetadata {
            latitude: coords.map(|(lat, _)| lat),
            longitude: coords.map(|(_, lon)| lon),
            description,
            is_favorite,
        };
        let metadata = sidecar_meta.has_any().then_some(sidecar_meta);

        if timestamp.is_none() && metadata.is_none() {
            return None;
        }

        Some(ParsedTakeoutSidecar {
            title: meta.title,
            timestamp,
            metadata,
        })
    }

    fn exact_sidecar_filenames(filename: &str) -> Vec<String> {
        let mut names = vec![
            format!("{}.supplemental-metadata.json", filename),
            format!("{}.json", filename),
        ];
        if let Some((stem, ext)) = filename.rsplit_once('.') {
            names.push(format!("{}.supplemental-metadata.json", stem));
            names.push(format!("{}.json", stem));

            // Google Takeout duplicate suffix swap: `IMG_1234(1).jpg` -> `IMG_1234.jpg(1).json`
            // or `IMG_1234.jpg.supplemental-metadata(1).json`
            let (base_stem, dup_opt) = split_trailing_dup_number(stem);
            if let Some(dup) = dup_opt {
                let base_full = format!("{}.{}", base_stem, ext);
                names.push(format!("{}.supplemental-metadata({}).json", base_full, dup));
                names.push(format!("{}({}).json", base_full, dup));
                names.push(format!("{}.supplemental-metadata({}).json", base_stem, dup));
                names.push(format!("{}({}).json", base_stem, dup));
            }
        }
        names
    }

    fn read_parsed_sidecar_from_archive(
        archive: &mut ZipArchive<File>,
        entry_path: &str,
    ) -> Option<ParsedTakeoutSidecar> {
        let mut sidecar = archive.by_name(entry_path).ok()?;
        let mut json_buf = Vec::new();
        sidecar.read_to_end(&mut json_buf).ok()?;
        Self::parse_sidecar_json(&json_buf)
    }

    fn read_parsed_sidecar_for_entry(
        primary_zip_path: &Path,
        primary_archive: &mut ZipArchive<File>,
        entry_path: &str,
        target_zip_path: &Path,
    ) -> Option<ParsedTakeoutSidecar> {
        if target_zip_path == primary_zip_path {
            return Self::read_parsed_sidecar_from_archive(primary_archive, entry_path);
        }
        let file = File::open(target_zip_path).ok()?;
        let mut sibling_archive = ZipArchive::new(file).ok()?;
        Self::read_parsed_sidecar_from_archive(&mut sibling_archive, entry_path)
    }

    pub fn has_sidecar_for_entry(index: &TakeoutArchiveIndex, entry_name: &str) -> bool {
        let (dir_part, filename) = split_entry_dir_and_name(entry_name);
        let mut variants = vec![filename.to_string()];
        if let Some(unedited) = strip_edited_filename(filename) {
            variants.push(unedited);
        }
        for variant in &variants {
            for cand_name in Self::exact_sidecar_filenames(variant) {
                let full_path = if dir_part.is_empty() {
                    cand_name
                } else {
                    format!("{}/{}", dir_part, cand_name)
                };
                if index.sidecar_to_zip.contains_key(&full_path) {
                    return true;
                }
            }
            let (base_no_dup, dup_opt) = match variant.rsplit_once('.') {
                Some((stem, ext)) => {
                    let (b, d) = split_trailing_dup_number(stem);
                    (format!("{}.{}", b, ext), d)
                }
                None => (variant.clone(), None),
            };
            let full_supp = format!("{}.supplemental-metadata", base_no_dup);
            if let Some(prefix35) = first_n_chars(&full_supp, SIDECAR_TRUNC_PREFIX_CHARS) {
                if let Some(dir_list) = index
                    .dir_sidecar_prefixes
                    .get(&(dir_part.to_string(), prefix35))
                {
                    for (json_name, _) in dir_list {
                        if Self::is_truncated_sidecar_match(
                            json_name,
                            &base_no_dup,
                            &full_supp,
                            dup_opt,
                        ) {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    fn is_truncated_sidecar_match(
        json_filename: &str,
        base_no_dup: &str,
        full_supp: &str,
        expected_dup: Option<&str>,
    ) -> bool {
        let Some(without_json) = json_filename
            .strip_suffix(".json")
            .or_else(|| json_filename.strip_suffix(".JSON"))
        else {
            return false;
        };
        let (cand_prefix, cand_dup) = split_trailing_dup_number(without_json);
        if cand_dup != expected_dup {
            return false;
        }
        let cand_chars = cand_prefix.chars().count();
        if cand_chars < 35 {
            return false;
        }
        full_supp.starts_with(cand_prefix) || base_no_dup.starts_with(cand_prefix)
    }

    pub fn find_sidecar_indexed(
        primary_zip_path: &Path,
        primary_archive: &mut ZipArchive<File>,
        entry_name: &str,
        index: &TakeoutArchiveIndex,
    ) -> Option<ParsedTakeoutSidecar> {
        let (dir_part, filename) = split_entry_dir_and_name(entry_name);
        let mut variants = vec![filename.to_string()];
        if let Some(unedited) = strip_edited_filename(filename) {
            variants.push(unedited);
        }

        for variant in &variants {
            let (base_no_dup, dup_opt) = match variant.rsplit_once('.') {
                Some((stem, ext)) => {
                    let (b, d) = split_trailing_dup_number(stem);
                    (format!("{}.{}", b, ext), d)
                }
                None => (variant.clone(), None),
            };

            // 1 & 2. Exact & duplicate-suffix-swapped candidates
            for cand_name in Self::exact_sidecar_filenames(variant) {
                let full_path = if dir_part.is_empty() {
                    cand_name
                } else {
                    format!("{}/{}", dir_part, cand_name)
                };
                // Fast path: check primary archive directly first
                if let Some(parsed) =
                    Self::read_parsed_sidecar_from_archive(primary_archive, &full_path)
                {
                    return Some(parsed);
                }
                if let Some(sibling_zip) = index.sidecar_to_zip.get(&full_path) {
                    if sibling_zip != primary_zip_path {
                        if let Some(parsed) = Self::read_parsed_sidecar_for_entry(
                            primary_zip_path,
                            primary_archive,
                            &full_path,
                            sibling_zip,
                        ) {
                            return Some(parsed);
                        }
                    }
                }
            }

            // 3. Google Takeout 46-char truncation matching with JSON `title` cross-check
            let full_supp = format!("{}.supplemental-metadata", base_no_dup);
            if let Some(prefix35) = first_n_chars(&full_supp, SIDECAR_TRUNC_PREFIX_CHARS) {
                if let Some(dir_list) = index
                    .dir_sidecar_prefixes
                    .get(&(dir_part.to_string(), prefix35))
                {
                    for (json_name, target_zip) in dir_list {
                        if !Self::is_truncated_sidecar_match(
                            json_name,
                            &base_no_dup,
                            &full_supp,
                            dup_opt,
                        ) {
                            continue;
                        }
                        let full_path = if dir_part.is_empty() {
                            json_name.clone()
                        } else {
                            format!("{}/{}", dir_part, json_name)
                        };
                        if let Some(parsed) = Self::read_parsed_sidecar_for_entry(
                            primary_zip_path,
                            primary_archive,
                            &full_path,
                            target_zip,
                        ) {
                            if title_matches_variant(parsed.title.as_deref(), variant, &base_no_dup)
                            {
                                return Some(parsed);
                            }
                        }
                    }
                }
            }
        }

        None
    }

    fn resolve_entry_zip_path_in_dir(
        takeout_dir: &Path,
        resource_id: &str,
        index: &TakeoutArchiveIndex,
    ) -> Result<(PathBuf, String)> {
        if let Some((zip_name, entry_name)) = resource_id.split_once("::") {
            let candidate_path = takeout_dir.join(zip_name);
            if candidate_path.exists() {
                return Ok((candidate_path, entry_name.to_string()));
            }
        }

        let entry_name = resource_id
            .split_once("::")
            .map(|(_, e)| e)
            .unwrap_or(resource_id);

        if let Some(zip_path) = index.entry_to_zip.get(entry_name) {
            return Ok((zip_path.clone(), entry_name.to_string()));
        }

        for zip_path in list_zip_paths_in_dir(takeout_dir)? {
            let Ok(file) = File::open(&zip_path) else {
                continue;
            };
            let Ok(mut archive) = ZipArchive::new(file) else {
                continue;
            };
            if archive.by_name(entry_name).is_ok() {
                return Ok((zip_path, entry_name.to_string()));
            }
        }

        Err(anyhow!(
            "Takeout ZIP 아카이브에서 항목을 찾을 수 없습니다: {}",
            resource_id
        ))
    }
}

#[async_trait]
impl SourceProvider for GoogleTakeoutProvider {
    fn source_type(&self) -> SourceType {
        SourceType::Takeout
    }

    async fn test_connection(&self) -> Result<String> {
        if !self.takeout_dir.exists() {
            return Err(anyhow!(
                "Google Takeout 경로가 존재하지 않습니다: {}",
                self.takeout_dir.display()
            ));
        }

        let zip_count = self.list_zip_paths()?.len();

        Ok(format!(
            "Google Takeout 경로 확인 성공 (ZIP 아카이브 {}개 발견)",
            zip_count
        ))
    }

    async fn list_page(
        &self,
        folder_id: &str,
        _folder_path: &str,
        _cursor: Option<&str>,
    ) -> Result<ListPage> {
        if folder_id != "root" {
            return Ok(ListPage::default());
        }
        let takeout_dir = self.takeout_dir.clone();
        tokio::task::spawn_blocking(move || -> Result<ListPage> {
            let mut page = ListPage::default();
            if !takeout_dir.exists() {
                return Ok(page);
            }

            let mut seen_entries = HashSet::new();

            for zip_path in list_zip_paths_in_dir(&takeout_dir)? {
                let file = File::open(&zip_path)?;
                let mut archive = ZipArchive::new(file)?;

                for i in 0..archive.len() {
                    let zf = archive.by_index_raw(i)?;
                    if zf.is_dir() {
                        continue;
                    }
                    let entry_name = zf.name().to_string();
                    let path_obj = Path::new(&entry_name);
                    let filename = path_obj
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or(&entry_name)
                        .to_string();

                    if is_takeout_system_entry(&entry_name, &filename) {
                        continue;
                    }
                    if !seen_entries.insert(entry_name.clone()) {
                        continue;
                    }

                    let parent = path_obj
                        .parent()
                        .and_then(|p| p.to_str())
                        .map(normalize_takeout_parent_path)
                        .unwrap_or_else(|| "/".to_string());
                    let entry_timestamp = zip_datetime_to_rfc3339(zf.last_modified());

                    page.files.push(RemoteFile {
                        resource_id: entry_name,
                        name: filename,
                        parent_path: parent,
                        size: zf.size() as i64,
                        created_time: entry_timestamp.clone(),
                        modified_time: entry_timestamp,
                        sha1_hash: None,
                    });
                }
            }

            page.files.sort_by(|a, b| {
                a.created_time
                    .cmp(&b.created_time)
                    .then_with(|| a.modified_time.cmp(&b.modified_time))
            });

            Ok(page)
        })
        .await
        .map_err(|e| anyhow!("Takeout 목록 스캔 스레드 오류: {}", e))?
    }

    async fn download_to_temp(
        &self,
        resource_id: &str,
        filename: &str,
        tmp_dir: &Path,
    ) -> Result<DownloadedSourceFile> {
        tokio::fs::create_dir_all(tmp_dir).await?;
        let id_hash = hex::encode(Sha1::digest(resource_id.as_bytes()));
        let id_hash12 = &id_hash[..12];
        let temp_path = tmp_dir.join(bounded_temp_filename(id_hash12, filename));
        let temp_guard = TempFileGuard::new(temp_path.clone());
        let is_media = TargetRouter::classify(filename, false).is_some();

        let takeout_dir = self.takeout_dir.clone();
        let index_cache = Arc::clone(&self.index_cache);
        let resource_id = resource_id.to_string();

        let (sha1_hash, total_bytes, created_override, sidecar_metadata) =
            tokio::task::spawn_blocking(
                move || -> Result<(String, u64, Option<String>, Option<SidecarAssetMetadata>)> {
                    let index = get_or_build_index_in_dir(&takeout_dir, &index_cache)?;
                    let (zip_path, entry_name) =
                        Self::resolve_entry_zip_path_in_dir(&takeout_dir, &resource_id, &index)?;
                    let file = File::open(&zip_path)?;
                    let mut archive = ZipArchive::new(file)?;
                    let mut hasher = Sha1::new();
                    let mut total_bytes: u64 = 0;
                    {
                        let mut zf = archive.by_name(&entry_name)?;
                        let mut out = File::create(&temp_path)?;
                        let mut buf = [0u8; 64 * 1024];
                        loop {
                            let n = zf.read(&mut buf)?;
                            if n == 0 {
                                break;
                            }
                            hasher.update(&buf[..n]);
                            out.write_all(&buf[..n])?;
                            total_bytes += n as u64;
                        }
                        out.flush()?;
                    }

                    let parsed_sidecar = if is_media {
                        Self::find_sidecar_indexed(&zip_path, &mut archive, &entry_name, &index)
                    } else {
                        None
                    };
                    let created_override =
                        parsed_sidecar.as_ref().and_then(|p| p.timestamp.clone());
                    let sidecar_metadata = parsed_sidecar.and_then(|p| p.metadata);

                    Ok((
                        hex::encode(hasher.finalize()),
                        total_bytes,
                        created_override,
                        sidecar_metadata,
                    ))
                },
            )
            .await
            .map_err(|e| anyhow!("Takeout 압축 해제 작업 스레드 오류: {}", e))??;

        Ok(DownloadedSourceFile {
            temp_guard,
            sha1_hash,
            size: total_bytes,
            created_time_override: created_override.clone(),
            modified_time_override: created_override,
            sidecar_metadata,
        })
    }

    async fn delete_resource(&self, _resource_id: &str) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    #[tokio::test]
    async fn test_takeout_zip_and_sidecar_extraction() {
        let dir = TempDir::new().unwrap();
        let zip_path = dir.path().join("takeout-001.zip");
        {
            let file = File::create(&zip_path).unwrap();
            let mut zip = ZipWriter::new(file);
            let opts = SimpleFileOptions::default();

            zip.start_file("Takeout/Google Photos/2026/beach.jpg", opts)
                .unwrap();
            zip.write_all(b"fake_jpeg_bytes_12345").unwrap();

            zip.start_file("Takeout/Google Photos/2026/beach.jpg.json", opts)
                .unwrap();
            zip.write_all(br#"{"photoTakenTime": {"timestamp": "1750000000"}}"#)
                .unwrap();

            zip.finish().unwrap();
        }

        let provider = GoogleTakeoutProvider::new(dir.path());
        let conn_msg = provider.test_connection().await.unwrap();
        assert!(conn_msg.contains("1개 발견"));

        let page = provider.list_page("root", "/", None).await.unwrap();
        assert_eq!(page.files.len(), 1);
        assert_eq!(page.files[0].name, "beach.jpg");
        assert_eq!(
            page.files[0].resource_id,
            "Takeout/Google Photos/2026/beach.jpg"
        );

        let tmp_dir = TempDir::new().unwrap();
        let downloaded = provider
            .download_to_temp(&page.files[0].resource_id, "beach.jpg", tmp_dir.path())
            .await
            .unwrap();

        assert_eq!(downloaded.size, 21);
        assert!(downloaded.created_time_override.is_some());
        let temp_file_path = downloaded.temp_guard.path().to_path_buf();
        assert!(temp_file_path.exists());
        drop(downloaded);
        assert!(!temp_file_path.exists());
    }

    #[tokio::test]
    async fn test_takeout_cross_zip_sidecar_and_canonical_id_dedup() {
        let dir = TempDir::new().unwrap();
        let opts = SimpleFileOptions::default();

        // 001.zip contains the photo itself
        {
            let file = File::create(dir.path().join("takeout-202605-001.zip")).unwrap();
            let mut zip = ZipWriter::new(file);
            zip.start_file("Takeout/Google Photos/Photos from 2025/sunset.jpg", opts)
                .unwrap();
            zip.write_all(b"sunset_image_payload").unwrap();
            zip.finish().unwrap();
        }

        // 002.zip contains the photo's .supplemental-metadata.json sidecar (split across archives!)
        // AND a duplicate copy of sunset.jpg (e.g. from a later export dropped in the same folder)
        {
            let file = File::create(dir.path().join("takeout-202606-002.zip")).unwrap();
            let mut zip = ZipWriter::new(file);
            zip.start_file(
                "Takeout/Google Photos/Photos from 2025/sunset.jpg.supplemental-metadata.json",
                opts,
            )
            .unwrap();
            zip.write_all(br#"{"photoTakenTime": {"timestamp": "1740000000"}}"#)
                .unwrap();

            zip.start_file("Takeout/Google Photos/Photos from 2025/sunset.jpg", opts)
                .unwrap();
            zip.write_all(b"sunset_image_payload").unwrap();
            zip.finish().unwrap();
        }

        let provider = GoogleTakeoutProvider::new(dir.path());
        let page = provider.list_page("root", "/", None).await.unwrap();

        // Must deduplicate across ZIP filenames using the canonical internal entry path
        assert_eq!(page.files.len(), 1);
        assert_eq!(
            page.files[0].resource_id,
            "Takeout/Google Photos/Photos from 2025/sunset.jpg"
        );

        let tmp_dir = TempDir::new().unwrap();
        let downloaded = provider
            .download_to_temp(&page.files[0].resource_id, "sunset.jpg", tmp_dir.path())
            .await
            .unwrap();

        assert_eq!(downloaded.size, 20);
        // Must have resolved the timestamp from sibling archive 002.zip!
        assert!(downloaded.created_time_override.is_some());
    }

    #[tokio::test]
    async fn test_takeout_drive_path_normalization_and_zip_header_timestamp() {
        let dir = TempDir::new().unwrap();
        let zip_path = dir.path().join("takeout-drive-photos.zip");
        {
            let file = File::create(&zip_path).unwrap();
            let mut zip = ZipWriter::new(file);
            let dt = zip::DateTime::from_date_and_time(2025, 8, 15, 14, 30, 0).unwrap();
            let opts = SimpleFileOptions::default().last_modified_time(dt);

            // Boilerplate Takeout index file must be ignored
            zip.start_file("Takeout/archive_browser.html", opts)
                .unwrap();
            zip.write_all(b"<html>Takeout Index</html>").unwrap();

            // Drive root document -> parent_path "/"
            zip.start_file("Takeout/드라이브/이력서.pdf", opts).unwrap();
            zip.write_all(b"pdf_resume").unwrap();

            // Drive subfolder document -> parent_path "/업무/2026"
            zip.start_file("Takeout/드라이브/업무/2026/보고서.docx", opts)
                .unwrap();
            zip.write_all(b"docx_report").unwrap();

            // English Drive subfolder photo -> parent_path "/Trips"
            zip.start_file("Takeout/Drive/Trips/jeju.jpg", opts)
                .unwrap();
            zip.write_all(b"jpg_jeju").unwrap();

            zip.finish().unwrap();
        }

        let provider = GoogleTakeoutProvider::new(dir.path());
        let page = provider.list_page("root", "/", None).await.unwrap();

        assert_eq!(page.files.len(), 3);
        assert_eq!(page.files[0].name, "이력서.pdf");
        assert_eq!(page.files[0].parent_path, "/");
        assert!(page.files[0]
            .modified_time
            .starts_with("2025-08-15T14:30:00"));

        assert_eq!(page.files[1].name, "보고서.docx");
        assert_eq!(page.files[1].parent_path, "/업무/2026");

        assert_eq!(page.files[2].name, "jeju.jpg");
        assert_eq!(page.files[2].parent_path, "/Trips");
    }

    #[tokio::test]
    async fn test_takeout_concurrent_identical_filenames_and_unclassified_count() {
        let dir = TempDir::new().unwrap();
        let zip_path = dir.path().join("takeout-concurrent.zip");
        {
            let file = File::create(&zip_path).unwrap();
            let mut zip = ZipWriter::new(file);
            let opts = SimpleFileOptions::default();

            // Two identically named photos in different folders
            zip.start_file("Takeout/Google Photos/2023/IMG_0001.JPG", opts)
                .unwrap();
            zip.write_all(b"photo_2023_payload_aaaaaa").unwrap();

            zip.start_file("Takeout/Google Photos/2024/IMG_0001.JPG", opts)
                .unwrap();
            zip.write_all(b"photo_2024_payload_bbbbbbbbbb").unwrap();

            // One non-media document inside Drive
            zip.start_file("Takeout/Drive/계약서.pdf", opts).unwrap();
            zip.write_all(b"pdf_document_bytes").unwrap();

            zip.finish().unwrap();
        }

        let provider = std::sync::Arc::new(GoogleTakeoutProvider::new(dir.path()));

        // When Nextcloud is disabled, 1 unclassified file (계약서.pdf) must be detected
        assert_eq!(provider.count_unclassified_files(false).unwrap(), 1);
        assert_eq!(provider.count_unclassified_files(true).unwrap(), 0);

        // Concurrent download_to_temp of identically-named files must not collide on temp file path
        let tmp_dir = TempDir::new().unwrap();
        let p1 = provider.clone();
        let p2 = provider.clone();
        let t1 = tmp_dir.path().to_path_buf();
        let t2 = tmp_dir.path().to_path_buf();

        let (res1, res2) = tokio::join!(
            p1.download_to_temp(
                "Takeout/Google Photos/2023/IMG_0001.JPG",
                "IMG_0001.JPG",
                &t1
            ),
            p2.download_to_temp(
                "Takeout/Google Photos/2024/IMG_0001.JPG",
                "IMG_0001.JPG",
                &t2
            )
        );
        let d1 = res1.unwrap();
        let d2 = res2.unwrap();

        assert_ne!(
            d1.temp_guard.path(),
            d2.temp_guard.path(),
            "Identical filenames in different folders must have distinct temp paths"
        );
        assert_eq!(d1.size, 25);
        assert_eq!(d2.size, 29);
    }

    #[test]
    fn test_is_takeout_gdrive_entry_identifies_only_drive_paths() {
        assert!(is_takeout_gdrive_entry("Takeout/드라이브/업무/시안.jpg"));
        assert!(is_takeout_gdrive_entry("Takeout/Drive/Trips/jeju.jpg"));
        assert!(is_takeout_gdrive_entry("Takeout/내 드라이브/문서/스캔.png"));
        assert!(is_takeout_gdrive_entry("Takeout/My Drive/Work/chart.webp"));
        assert!(is_takeout_gdrive_entry("Takeout/Google 드라이브/a.jpg"));
        assert!(is_takeout_gdrive_entry("Takeout/Google Drive/b.jpg"));
        assert!(is_takeout_gdrive_entry(
            "takeout-001.zip::Takeout/드라이브/업무/시안.jpg"
        ));

        assert!(!is_takeout_gdrive_entry(
            "Takeout/Google 포토/Photos from 2025/sunset.jpg"
        ));
        assert!(!is_takeout_gdrive_entry(
            "takeout-001.zip::Takeout/Google 포토/Photos from 2025/sunset.jpg"
        ));
        assert!(!is_takeout_gdrive_entry(
            "Takeout/Google Photos/2026/beach.jpg"
        ));
        assert!(!is_takeout_gdrive_entry("Takeout/archive_browser.html"));
        assert!(!is_takeout_gdrive_entry(""));
    }

    #[tokio::test]
    async fn test_sidecar_matching_truncated_dup_suffix_edited_zero_ts_and_metadata() {
        let dir = TempDir::new().unwrap();
        let zip_path = dir.path().join("takeout-edge-001.zip");
        let long_name = "KakaoTalk_20250412_183045123_VeryLongPhotoName.jpg";
        // Simulate 46-char truncation of `{long_name}.supplemental-metadata` + `.json`
        let truncated_sidecar = format!(
            "Takeout/Google 포토/Photos from 2025/{}.json",
            format!("{}.supplemental-metadata", long_name)
                .chars()
                .take(46)
                .collect::<String>()
        );
        {
            let file = File::create(&zip_path).unwrap();
            let mut zip = ZipWriter::new(file);
            let opts = SimpleFileOptions::default();

            // 1. Long filename + 46-char truncated sidecar with GPS, description, favorited
            zip.start_file(
                format!("Takeout/Google 포토/Photos from 2025/{}", long_name),
                opts,
            )
            .unwrap();
            zip.write_all(b"long_jpeg_bytes").unwrap();
            zip.start_file(&truncated_sidecar, opts).unwrap();
            zip.write_all(
                format!(
                    r#"{{"title":"{}","description":"한강 야경","favorited":true,"photoTakenTime":{{"timestamp":"1744450245"}},"geoData":{{"latitude":37.5283,"longitude":126.9328}}}}"#,
                    long_name
                )
                .as_bytes(),
            )
            .unwrap();

            // 2. Duplicate suffix swap: IMG_1234(1).jpg -> IMG_1234.jpg(1).json with photoTakenTime=0 fallback to creationTime + geoDataExif fallback
            zip.start_file("Takeout/Google 포토/Photos from 2025/IMG_1234(1).jpg", opts)
                .unwrap();
            zip.write_all(b"dup_suffix_jpeg").unwrap();
            zip.start_file(
                "Takeout/Google 포토/Photos from 2025/IMG_1234.jpg(1).json",
                opts,
            )
            .unwrap();
            zip.write_all(
                br#"{"title":"IMG_1234.jpg","photoTakenTime":{"timestamp":"0"},"creationTime":{"timestamp":"1740000000"},"geoData":{"latitude":0.0,"longitude":0.0},"geoDataExif":{"latitude":33.4996,"longitude":126.5312}}"#,
            )
            .unwrap();

            // 3. Edited suffix fallback: IMG_9999-수정됨.jpg -> IMG_9999.jpg.supplemental-metadata.json
            zip.start_file(
                "Takeout/Google 포토/Photos from 2025/IMG_9999-수정됨.jpg",
                opts,
            )
            .unwrap();
            zip.write_all(b"edited_jpeg_bytes").unwrap();
            zip.start_file(
                "Takeout/Google 포토/Photos from 2025/IMG_9999.jpg.supplemental-metadata.json",
                opts,
            )
            .unwrap();
            zip.write_all(
                br#"{"title":"IMG_9999.jpg","photoTakenTime":{"timestamp":"1735689600"}}"#,
            )
            .unwrap();

            zip.finish().unwrap();
        }

        // 4. Both media filename and JSON sidecar truncated at ~46 chars, JSON `title` has full original name
        let trunc_media = "VERY_LONG_FAMILY_VACATION_ALBUM_2025_SEOUL_TR.jpg";
        let trunc_media_json = "VERY_LONG_FAMILY_VACATION_ALBUM_2025_SEOUL_TR.json";
        let full_orig_title = "VERY_LONG_FAMILY_VACATION_ALBUM_2025_SEOUL_TRIP_ORIGINAL_FULL.jpg";
        let zip_path2 = dir.path().join("takeout-edge-002.zip");
        {
            let file = File::create(&zip_path2).unwrap();
            let mut zip = ZipWriter::new(file);
            let opts = SimpleFileOptions::default();
            zip.start_file(
                format!("Takeout/Google 포토/Photos from 2025/{}", trunc_media),
                opts,
            )
            .unwrap();
            zip.write_all(b"trunc_both_payload").unwrap();
            zip.start_file(
                format!("Takeout/Google 포토/Photos from 2025/{}", trunc_media_json),
                opts,
            )
            .unwrap();
            zip.write_all(
                format!(
                    r#"{{"title":"{}","photoTakenTime":{{"timestamp":"1738368000"}}}}"#,
                    full_orig_title
                )
                .as_bytes(),
            )
            .unwrap();
            zip.finish().unwrap();
        }

        let provider = GoogleTakeoutProvider::new(dir.path());
        let tmp_dir = TempDir::new().unwrap();

        let d1 = provider
            .download_to_temp(
                &format!("Takeout/Google 포토/Photos from 2025/{}", long_name),
                long_name,
                tmp_dir.path(),
            )
            .await
            .unwrap();
        assert_eq!(
            d1.created_time_override.as_deref(),
            Some("2025-04-12T09:30:45+00:00")
        );
        let meta1 = d1.sidecar_metadata.as_ref().expect("meta1 must exist");
        assert!((meta1.latitude.unwrap() - 37.5283).abs() < 1e-6);
        assert!((meta1.longitude.unwrap() - 126.9328).abs() < 1e-6);
        assert_eq!(meta1.description.as_deref(), Some("한강 야경"));
        assert_eq!(meta1.is_favorite, Some(true));

        let d2 = provider
            .download_to_temp(
                "Takeout/Google 포토/Photos from 2025/IMG_1234(1).jpg",
                "IMG_1234(1).jpg",
                tmp_dir.path(),
            )
            .await
            .unwrap();
        // timestamp "0" must fall back to creationTime (1740000000 = 2025-02-19T21:20:00+00:00)
        assert_eq!(
            d2.created_time_override.as_deref(),
            Some("2025-02-19T21:20:00+00:00")
        );
        let meta2 = d2.sidecar_metadata.as_ref().expect("meta2 must exist");
        assert!((meta2.latitude.unwrap() - 33.4996).abs() < 1e-6);
        assert!((meta2.longitude.unwrap() - 126.5312).abs() < 1e-6);

        let d3 = provider
            .download_to_temp(
                "Takeout/Google 포토/Photos from 2025/IMG_9999-수정됨.jpg",
                "IMG_9999-수정됨.jpg",
                tmp_dir.path(),
            )
            .await
            .unwrap();
        assert_eq!(
            d3.created_time_override.as_deref(),
            Some("2025-01-01T00:00:00+00:00")
        );

        let d4 = provider
            .download_to_temp(
                &format!("Takeout/Google 포토/Photos from 2025/{}", trunc_media),
                trunc_media,
                tmp_dir.path(),
            )
            .await
            .unwrap();
        assert_eq!(
            d4.created_time_override.as_deref(),
            Some("2025-02-01T00:00:00+00:00")
        );
    }

    #[tokio::test]
    async fn test_takeout_preserves_drive_json_and_skips_photos_trash_and_failed_videos() {
        let dir = TempDir::new().unwrap();
        let zip_path = dir.path().join("takeout-filter-001.zip");
        {
            let file = File::create(&zip_path).unwrap();
            let mut zip = ZipWriter::new(file);
            let opts = SimpleFileOptions::default();

            // User JSON inside Google Drive MUST be preserved
            zip.start_file("Takeout/드라이브/개발/config.json", opts)
                .unwrap();
            zip.write_all(br#"{"env":"prod"}"#).unwrap();

            // Sidecar JSON inside Google Photos MUST be skipped
            zip.start_file("Takeout/Google 포토/Photos from 2025/ok.jpg", opts)
                .unwrap();
            zip.write_all(b"valid_jpg").unwrap();
            zip.start_file("Takeout/Google 포토/Photos from 2025/ok.jpg.json", opts)
                .unwrap();
            zip.write_all(br#"{"photoTakenTime":{"timestamp":"1735689600"}}"#)
                .unwrap();

            // Google Photos Trash / Bin / Failed Videos MUST be skipped
            zip.start_file("Takeout/Google 포토/휴지통/trashed.jpg", opts)
                .unwrap();
            zip.write_all(b"trashed_jpg").unwrap();
            zip.start_file("Takeout/Google Photos/Trash/deleted.jpg", opts)
                .unwrap();
            zip.write_all(b"deleted_jpg").unwrap();
            zip.start_file("Takeout/Google Photos/Failed Videos/broken.mp4", opts)
                .unwrap();
            zip.write_all(b"broken_mp4").unwrap();
            zip.start_file("__MACOSX/._ok.jpg", opts).unwrap();
            zip.write_all(b"macos_junk").unwrap();
            zip.start_file("Takeout/드라이브/.DS_Store", opts).unwrap();
            zip.write_all(b"ds_store").unwrap();

            zip.finish().unwrap();
        }

        let provider = GoogleTakeoutProvider::new(dir.path());
        let page = provider.list_page("root", "/", None).await.unwrap();
        let ids: Vec<&str> = page.files.iter().map(|f| f.resource_id.as_str()).collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&"Takeout/드라이브/개발/config.json"));
        assert!(ids.contains(&"Takeout/Google 포토/Photos from 2025/ok.jpg"));
        assert!(is_takeout_photos_trash_or_failed(
            "Takeout/Google 포토/휴지통/trashed.jpg"
        ));
        assert!(is_takeout_photos_trash_or_failed(
            "Takeout/Google Photos/Failed Videos/broken.mp4"
        ));
        assert!(!is_takeout_photos_trash_or_failed(
            "Takeout/Google 포토/Photos from 2025/ok.jpg"
        ));
    }

    #[test]
    fn test_takeout_archive_warnings_validation_and_bounded_temp_filename() {
        // 1. Split ZIP gap detection
        let archives = vec![
            TakeoutArchiveInfo {
                name: "takeout-20261128T010101Z-001.zip".to_string(),
                size_bytes: 100,
            },
            TakeoutArchiveInfo {
                name: "takeout-20261128T010101Z-003.zip".to_string(),
                size_bytes: 100,
            },
        ];
        let warnings = inspect_takeout_archive_warnings(&archives);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("002"));

        let contiguous = vec![
            TakeoutArchiveInfo {
                name: "takeout-20261128T010101Z-001.zip".to_string(),
                size_bytes: 100,
            },
            TakeoutArchiveInfo {
                name: "takeout-20261128T010101Z-002.zip".to_string(),
                size_bytes: 100,
            },
        ];
        assert!(inspect_takeout_archive_warnings(&contiguous).is_empty());

        // Single year-numbered ZIP must NOT produce false-positive missing parts (0001..2025)
        let single_year = vec![TakeoutArchiveInfo {
            name: "takeout-2026.zip".to_string(),
            size_bytes: 100,
        }];
        assert!(inspect_takeout_archive_warnings(&single_year).is_empty());

        // Lone zero-padded split part `-002.zip` SHOULD warn that `001` is missing
        let lone_part2 = vec![TakeoutArchiveInfo {
            name: "takeout-20261128T010101Z-002.zip".to_string(),
            size_bytes: 100,
        }];
        let lone_warn = inspect_takeout_archive_warnings(&lone_part2);
        assert_eq!(lone_warn.len(), 1);
        assert!(lone_warn[0].contains("001"));

        // 2. ZIP integrity validation
        let dir = TempDir::new().unwrap();
        let bad_zip = dir.path().join("corrupt.zip");
        std::fs::write(&bad_zip, b"PK\x03\x04truncated_garbage").unwrap();
        assert!(validate_zip_file(&bad_zip).is_err());

        let good_zip = dir.path().join("valid.zip");
        {
            let file = File::create(&good_zip).unwrap();
            let mut zip = ZipWriter::new(file);
            zip.start_file("Takeout/Photos/a.jpg", SimpleFileOptions::default())
                .unwrap();
            zip.write_all(b"ok").unwrap();
            zip.finish().unwrap();
        }
        assert!(validate_zip_file(&good_zip).is_ok());

        // 3. Long Korean filename bounded <= 200 bytes while preserving extension
        let long_korean = format!("{}.heic", "한글파일명매우길게테스트".repeat(12));
        assert!(long_korean.len() > 255);
        let bounded = bounded_temp_filename("abcdef123456", &long_korean);
        assert!(bounded.len() <= 200);
        assert!(bounded.ends_with(".heic"));
    }
}
