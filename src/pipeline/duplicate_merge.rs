use crate::config::AppConfig;
use crate::duplicate_merge::{
    dismiss_verified_duplicate_group, load_duplicate_merge_report, save_duplicate_merge_report,
    stack_verified_duplicate_group, DuplicateMergeAssetSummary, DuplicateMergeGroupEntry,
    DuplicateMergeLoserEntry, DuplicateMergeReport, DuplicateMergeResolution,
    DuplicateMergeSummary, DuplicateMergeVerdict, DUPLICATE_MERGE_POLICY_VERSION,
};
use crate::immich_db::{ImmichDbClient, ImmichDbRenameError, ImmichFilenameUpdater};
use crate::limiter::RateLimiter;
use crate::state::{AppState, JobState};
use crate::targets::immich::{
    asset_capture_epoch_secs, asset_capture_iso, asset_exif_capture_iso, asset_stack_id,
    build_duplicate_merge_plan_with_winner, decode_immich_checksum_to_hex,
    evaluate_duplicate_group, has_camera_exif, normalized_asset_media_kind,
    parse_immich_duration_secs, DuplicateGroupEvaluation, DuplicateMergePlan,
    ImmichDuplicateAssetDto, ImmichDuplicateGroupDto, ImmichTarget, IMMICH_SYNC_DEVICE_ID,
};
use crate::visual::{
    classify_content_domain, decode_high_res_image_signature, decode_image_signature,
    detect_burst_metadata_mismatch_with_exif, detect_partial_edit_pair,
    evaluate_distinct_group_candidate, evaluate_stack_sequence_candidate,
    extract_trusted_capture_epoch_ms, find_longest_stackable_subrun,
    is_same_unique_asset_stem_pair, is_strict_video_duration_compatible,
    parse_capture_iso_epoch_ms, verify_duplicate_pair_advanced, verify_ultra_strict_burst_override,
    verify_visual_duplicate_video_pair, BurstFrameInput, DuplicatePairContext,
    HighResPreviewOutcome, ImageSignature, StackCandidateKind, VisualSimilarity,
};
use anyhow::{anyhow, Result};
use futures::stream::{self, StreamExt};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const DUP_MERGE_VERIFY_CHUNK_SIZE: usize = 8;
const DUP_MERGE_VERIFY_CONCURRENCY: usize = 4;
const DUP_MERGE_HIRES_RETRY_DELAY_MS: u64 = 500;
const DUP_MERGE_LIVE_PHOTO_PAGE_SIZE: u32 = 1000;

/// Per-asset 2nd-pass high-res (`size=preview`) signature, fetched once per chunk and shared by
/// every pair that needs it (a winner is no longer re-downloaded for each of its losers).
enum HiresSig {
    Ready(ImageSignature),
    Unavailable,
    Error(String),
}

/// Fetches and decodes one asset's high-res preview, retrying once on transient
/// server/network/decode errors. HTTP 404/400/422 (`Ok(None)`) is a genuine unavailability.
async fn fetch_hires_signature(immich_target: &ImmichTarget, asset_id: &str) -> HiresSig {
    let mut last = HiresSig::Error(String::new());
    for attempt in 0..2 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(
                DUP_MERGE_HIRES_RETRY_DELAY_MS,
            ))
            .await;
        }
        last = match immich_target.fetch_preview_bytes(asset_id).await {
            Ok(None) => return HiresSig::Unavailable,
            Ok(Some((bytes, _))) => {
                match tokio::task::spawn_blocking(move || decode_high_res_image_signature(&bytes))
                    .await
                {
                    Ok(Some(sig)) => return HiresSig::Ready(sig),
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

fn build_duplicate_pair_context(
    a: &ImmichDuplicateAssetDto,
    a_sig: &ImageSignature,
    b: &ImmichDuplicateAssetDto,
    b_sig: &ImageSignature,
) -> DuplicatePairContext {
    let same_unique_stem =
        is_same_unique_asset_stem_pair(&a.original_file_name, &b.original_file_name);
    let exif_ms_a = asset_exif_capture_iso(a).and_then(|s| parse_capture_iso_epoch_ms(&s));
    let exif_ms_b = asset_exif_capture_iso(b).and_then(|s| parse_capture_iso_epoch_ms(&s));
    let dims_a = a.exif_info.as_ref().and_then(|e| {
        let (w, h) = (e.exif_image_width?, e.exif_image_height?);
        (w > 0 && h > 0).then_some((w, h))
    });
    let dims_b = b.exif_info.as_ref().and_then(|e| {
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
    // Strictly require EXIF dateTimeOriginal or embedded filename timestamp (never fileCreatedAt).
    let cap_ms_a = extract_trusted_capture_epoch_ms(
        &a.original_file_name,
        asset_exif_capture_iso(a).as_deref(),
    );
    let cap_ms_b = extract_trusted_capture_epoch_ms(
        &b.original_file_name,
        asset_exif_capture_iso(b).as_deref(),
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
    let domain_a = classify_content_domain(&a.original_file_name, has_camera_exif(a), a_sig);
    let domain_b = classify_content_domain(&b.original_file_name, has_camera_exif(b), b_sig);
    DuplicatePairContext {
        same_unique_stem,
        same_subsec_exif_and_dims,
        same_sec_exif_and_dims,
        same_sec_capture_and_near_dims,
        domain_a,
        domain_b,
    }
}

fn detect_group_partial_edit_reason(
    winner: &ImmichDuplicateAssetDto,
    held_losers: &[&ImmichDuplicateAssetDto],
    winner_kind: &str,
    had_transient_hold: bool,
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_cache: &HashMap<String, HiresSig>,
) -> Option<String> {
    if winner_kind != "IMAGE" || held_losers.len() != 1 || had_transient_hold {
        return None;
    }
    let loser = held_losers[0];
    if normalized_asset_media_kind(loser) != "IMAGE"
        || loser.is_offline
        || asset_stack_id(loser).is_some()
    {
        return None;
    }
    // Resolve each asset's best available signature independently (matching `resolve_hires_outcome`)
    // so mixed high-res sources (`chunk_sigs` high-res + `hires_cache`) are preserved.
    let best_sig = |id: &str| -> Option<&ImageSignature> {
        if let Some((Some(sig), true, _)) = chunk_sigs.get(id) {
            return Some(sig);
        }
        if let Some(HiresSig::Ready(sig)) = hires_cache.get(id) {
            return Some(sig);
        }
        chunk_sigs.get(id).and_then(|(s, _, _)| s.as_ref())
    };
    let sig_pair = match (best_sig(&winner.id), best_sig(&loser.id)) {
        (Some(ws), Some(ls)) => Some((ws, ls)),
        _ => None,
    };
    sig_pair.and_then(|(ws, ls)| {
        let da = classify_content_domain(&winner.original_file_name, has_camera_exif(winner), ws);
        let db = classify_content_domain(&loser.original_file_name, has_camera_exif(loser), ls);
        detect_partial_edit_pair(ws, ls, da, db)
    })
}

#[allow(clippy::too_many_arguments)]
fn classify_group_distinct_candidate(
    winner: &ImmichDuplicateAssetDto,
    remaining_losers: &[&ImmichDuplicateAssetDto],
    winner_kind: &str,
    had_transient_hold: bool,
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_cache: &HashMap<String, HiresSig>,
    hires_pair_sims: &HashMap<(String, String), VisualSimilarity>,
) -> Option<String> {
    if winner_kind != "IMAGE" || remaining_losers.is_empty() || had_transient_hold {
        return None;
    }
    let best_sig = |id: &str| -> Option<&ImageSignature> {
        if let Some((Some(sig), true, _)) = chunk_sigs.get(id) {
            return Some(sig);
        }
        if let Some(HiresSig::Ready(sig)) = hires_cache.get(id) {
            return Some(sig);
        }
        chunk_sigs.get(id).and_then(|(s, _, _)| s.as_ref())
    };

    struct FrameRec<'a> {
        asset: &'a ImmichDuplicateAssetDto,
        exif_iso: Option<String>,
        fallback_iso: Option<String>,
        has_camera_exif: bool,
        sig: &'a ImageSignature,
    }
    let mut recs: Vec<FrameRec<'_>> = Vec::with_capacity(1 + remaining_losers.len());
    for asset in std::iter::once(winner).chain(remaining_losers.iter().copied()) {
        if asset.is_offline
            || normalized_asset_media_kind(asset) != "IMAGE"
            || asset_stack_id(asset).is_some()
        {
            return None;
        }
        let sig = best_sig(&asset.id)?;
        recs.push(FrameRec {
            asset,
            exif_iso: asset_exif_capture_iso(asset),
            fallback_iso: asset_capture_iso(asset),
            has_camera_exif: has_camera_exif(asset),
            sig,
        });
    }
    let frames: Vec<BurstFrameInput<'_>> = recs
        .iter()
        .map(|rec| BurstFrameInput {
            asset_id: &rec.asset.id,
            file_name: &rec.asset.original_file_name,
            exif_capture_iso: rec.exif_iso.as_deref(),
            fallback_capture_iso: rec.fallback_iso.as_deref(),
            has_camera_exif: rec.has_camera_exif,
            sig: rec.sig,
        })
        .collect();
    evaluate_distinct_group_candidate(&frames, hires_pair_sims)
}

/// Resolves the 2nd-pass outcome for a pair from chunk signatures that are already high-res, or
/// from the per-chunk high-res cache. A missing cache entry fails closed as a transient error.
/// Also returns the optional match tag (e.g. `"회전 사본"`, `"크롭·테두리 잘림 사본"`) on pass.
fn resolve_hires_outcome(
    winner_id: &str,
    loser_id: &str,
    ctx: DuplicatePairContext,
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_cache: &HashMap<String, HiresSig>,
) -> (HighResPreviewOutcome, Option<&'static str>) {
    fn lookup<'a>(
        id: &str,
        chunk_sigs: &'a HashMap<String, (Option<ImageSignature>, bool, bool)>,
        hires_cache: &'a HashMap<String, HiresSig>,
    ) -> std::result::Result<&'a ImageSignature, HighResPreviewOutcome> {
        if let Some((Some(sig), true, _)) = chunk_sigs.get(id) {
            return Ok(sig);
        }
        match hires_cache.get(id) {
            Some(HiresSig::Ready(sig)) => Ok(sig),
            Some(HiresSig::Unavailable) => Err(HighResPreviewOutcome::PreviewUnavailable),
            Some(HiresSig::Error(msg)) => Err(HighResPreviewOutcome::TransientError(msg.clone())),
            None => Err(HighResPreviewOutcome::TransientError(
                "고해상도 프리뷰 미조회(Fail-Closed)".to_string(),
            )),
        }
    }
    let hi_w = match lookup(winner_id, chunk_sigs, hires_cache) {
        Ok(sig) => sig,
        Err(outcome) => return (outcome, None),
    };
    let hi_l = match lookup(loser_id, chunk_sigs, hires_cache) {
        Ok(sig) => sig,
        Err(outcome) => return (outcome, None),
    };
    match verify_duplicate_pair_advanced(hi_w, hi_l, ctx) {
        Ok((sim, tag)) => (HighResPreviewOutcome::Passed(sim), tag),
        Err((sim, reason)) => (HighResPreviewOutcome::Rejected(sim, reason), None),
    }
}

/// Shared symmetric 1st-pass predicate used by both `plan_hires_prefetch` and
/// `find_secondary_subcluster_plans` candidate discovery so prefetch and 2nd-pass resolution
/// cannot drift out of sync. Final crop directionality is strictly enforced after
/// `evaluate_duplicate_group` chooses each sub-cluster's winner.
fn passes_first_pass_any_direction(
    a: &ImmichDuplicateAssetDto,
    sig_a: &ImageSignature,
    b: &ImmichDuplicateAssetDto,
    sig_b: &ImageSignature,
) -> bool {
    let ctx_ab = build_duplicate_pair_context(a, sig_a, b, sig_b);
    if verify_duplicate_pair_advanced(sig_a, sig_b, ctx_ab).is_ok() {
        return true;
    }
    let ctx_ba = build_duplicate_pair_context(b, sig_b, a, sig_a);
    verify_duplicate_pair_advanced(sig_b, sig_a, ctx_ba).is_ok()
}

/// Asset IDs whose high-res preview the 2nd pass will need in this chunk: image pairs that pass
/// the 1st-pass thumbnail check (primary winner vs loser, OR any eligible loser vs loser pair for
/// secondary sub-cluster duplicate merges) and were not both already inspected at high resolution.
fn plan_hires_prefetch(
    chunk: &[Box<DuplicateMergePlan>],
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let sig_of = |id: &str| chunk_sigs.get(id).map(|(s, hi, un)| (s.as_ref(), *hi, *un));
    let mut push_pair = |id_a: &str, hi_a: bool, id_b: &str, hi_b: bool| {
        for (id, already_hi) in [(id_a, hi_a), (id_b, hi_b)] {
            if !already_hi && seen.insert(id.to_string()) {
                ids.push(id.to_string());
            }
        }
    };
    for p in chunk {
        if p.winner.is_offline || normalized_asset_media_kind(&p.winner) != "IMAGE" {
            continue;
        }
        let Some((Some(w_sig), w_hi, w_un)) = sig_of(&p.winner.id) else {
            continue;
        };
        let mut eligible_losers: Vec<(&ImmichDuplicateAssetDto, &ImageSignature, bool)> =
            Vec::new();
        for loser in &p.losers {
            if loser.is_offline
                || normalized_asset_media_kind(loser) != "IMAGE"
                || asset_stack_id(loser).is_some()
            {
                continue;
            }
            let Some((Some(l_sig), l_hi, l_un)) = sig_of(&loser.id) else {
                continue;
            };
            if l_un {
                continue;
            }
            let ctx = build_duplicate_pair_context(&p.winner, w_sig, loser, l_sig);
            if !w_un && verify_duplicate_pair_advanced(w_sig, l_sig, ctx).is_ok() && !(w_hi && l_hi)
            {
                push_pair(&p.winner.id, w_hi, &loser.id, l_hi);
            }
            eligible_losers.push((loser, l_sig, l_hi));
        }
        // Secondary sub-cluster prefetch across ALL eligible non-offline image losers so a loser
        // that passes 1st-pass against p.winner but fails 2nd-pass still gets its secondary pairs
        // prefetched.
        for i in 0..eligible_losers.len() {
            for j in (i + 1)..eligible_losers.len() {
                let (la, sig_a, hi_a) = eligible_losers[i];
                let (lb, sig_b, hi_b) = eligible_losers[j];
                if hi_a && hi_b {
                    continue;
                }
                if passes_first_pass_any_direction(la, sig_a, lb, sig_b) {
                    push_pair(&la.id, hi_a, &lb.id, hi_b);
                }
            }
        }
    }
    ids
}

/// Resolves the albums that need the merged winner added for one duplicate merge plan.
async fn collect_plan_albums_to_join(
    immich_target: &ImmichTarget,
    plan: &DuplicateMergePlan,
    has_non_empty_albums: bool,
    albums_preloaded: bool,
    album_map: &HashMap<String, Vec<(String, String)>>,
) -> std::result::Result<Vec<(String, String)>, String> {
    let mut albums_to_join: Vec<(String, String)> = Vec::new();
    if !has_non_empty_albums {
        return Ok(albums_to_join);
    }
    if albums_preloaded {
        let mut seen_album_ids: HashSet<String> = album_map
            .get(&plan.winner.id)
            .into_iter()
            .flatten()
            .map(|(aid, _)| aid.clone())
            .collect();
        for loser in &plan.losers {
            if let Some(list) = album_map.get(&loser.id) {
                for (aid, aname) in list {
                    if seen_album_ids.insert(aid.clone()) {
                        albums_to_join.push((aid.clone(), aname.clone()));
                    }
                }
            }
        }
        return Ok(albums_to_join);
    }

    let winner_albums = immich_target
        .get_albums_for_asset(&plan.winner.id)
        .await
        .map_err(|err| format!("Winner 소속 앨범 조회 실패로 삭제 보류: {}", err))?;
    let mut seen_album_ids: HashSet<String> = winner_albums
        .into_iter()
        .map(|a| a.id.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    for loser in &plan.losers {
        let loser_albums = immich_target
            .get_albums_for_asset(&loser.id)
            .await
            .map_err(|err| {
                format!(
                    "중복본 소속 앨범 조회 실패로 삭제 보류 ({}): {}",
                    loser.original_file_name, err
                )
            })?;
        for album in loser_albums {
            let aid = album.id.trim().to_string();
            if !aid.is_empty() && seen_album_ids.insert(aid.clone()) {
                albums_to_join.push((aid, album.album_name));
            }
        }
    }
    Ok(albums_to_join)
}

/// Discovers and verifies secondary duplicate sub-clusters among held image losers (e.g.,
/// `IMG_6799.jpg -> IMG_6799.PNG` inside `[IMG_6800.PNG, IMG_6799.PNG, IMG_6799.jpg]`, or
/// backup copies of the same burst frame inside a burst group). Strictly fail-closed on
/// transient high-res preview errors.
fn find_secondary_subcluster_plans(
    duplicate_id: &str,
    held_losers: &[ImmichDuplicateAssetDto],
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_cache: &HashMap<String, HiresSig>,
    hires_pair_sims: &mut HashMap<(String, String), VisualSimilarity>,
) -> (
    Vec<DuplicateMergePlan>,
    HashMap<String, (String, Option<&'static str>)>,
    bool,
) {
    let n = held_losers.len();
    if n < 2 {
        return (Vec::new(), HashMap::new(), false);
    }

    let mut parent: Vec<usize> = (0..n).collect();
    fn find(parent: &mut [usize], i: usize) -> usize {
        if parent[i] != i {
            parent[i] = find(parent, parent[i]);
        }
        parent[i]
    }
    let mut had_transient = false;

    // Stage 1: Symmetric candidate discovery among eligible non-offline, non-stacked image losers.
    for i in 0..n {
        let la = &held_losers[i];
        if la.is_offline
            || normalized_asset_media_kind(la) != "IMAGE"
            || asset_stack_id(la).is_some()
        {
            continue;
        }
        let Some((Some(sig_a), _, un_a)) = chunk_sigs
            .get(&la.id)
            .map(|(s, hi, un)| (s.as_ref(), *hi, *un))
        else {
            continue;
        };
        if un_a {
            continue;
        }
        for j in (i + 1)..n {
            let lb = &held_losers[j];
            if lb.is_offline
                || normalized_asset_media_kind(lb) != "IMAGE"
                || asset_stack_id(lb).is_some()
            {
                continue;
            }
            let Some((Some(sig_b), _, un_b)) = chunk_sigs
                .get(&lb.id)
                .map(|(s, hi, un)| (s.as_ref(), *hi, *un))
            else {
                continue;
            };
            if un_b {
                continue;
            }
            if passes_first_pass_any_direction(la, sig_a, lb, sig_b) {
                let ri = find(&mut parent, i);
                let rj = find(&mut parent, j);
                if ri != rj {
                    parent[rj] = ri;
                }
            }
        }
    }

    let mut clusters: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..n {
        let r = find(&mut parent, i);
        clusters.entry(r).or_default().push(i);
    }

    // Stage 2: After selecting each sub-cluster's winner via `evaluate_duplicate_group`, directly
    // verify every candidate loser in the exact `(sub_winner, cand_loser)` direction (1st-pass +
    // 2nd-pass high-res + burst override). This prevents both reverse-crop deletion and unverified
    // transitive union-find chaining.
    let mut plans: Vec<DuplicateMergePlan> = Vec::new();
    let mut verified_loser_to_winner: HashMap<String, (String, Option<&'static str>)> =
        HashMap::new();
    let mut ordered_clusters: Vec<Vec<usize>> =
        clusters.into_values().filter(|c| c.len() >= 2).collect();
    ordered_clusters.sort_by_key(|c| c[0]);

    for members in ordered_clusters {
        let assets: Vec<ImmichDuplicateAssetDto> = members
            .iter()
            .map(|&idx| held_losers[idx].clone())
            .collect();
        let sub_group = ImmichDuplicateGroupDto {
            duplicate_id: duplicate_id.to_string(),
            assets,
        };
        let DuplicateGroupEvaluation::Merge(candidate_plan) = evaluate_duplicate_group(&sub_group)
        else {
            continue;
        };
        let sub_winner = candidate_plan.winner;
        let Some((Some(w_sig), w_hi, w_un)) = chunk_sigs
            .get(&sub_winner.id)
            .map(|(s, hi, un)| (s.as_ref(), *hi, *un))
        else {
            continue;
        };
        if w_un || sub_winner.is_offline {
            continue;
        }

        let mut verified_sub_losers: Vec<ImmichDuplicateAssetDto> = Vec::new();
        let mut verified_tags: Vec<(String, Option<&'static str>)> = Vec::new();
        for cand_loser in candidate_plan.losers {
            let Some((Some(l_sig), l_hi, l_un)) = chunk_sigs
                .get(&cand_loser.id)
                .map(|(s, hi, un)| (s.as_ref(), *hi, *un))
            else {
                continue;
            };
            if l_un {
                continue;
            }
            let ctx_wl = build_duplicate_pair_context(&sub_winner, w_sig, &cand_loser, l_sig);
            let Ok((sim, first_tag)) = verify_duplicate_pair_advanced(w_sig, l_sig, ctx_wl) else {
                continue;
            };
            let (hi_outcome, hi_tag) = if w_hi && l_hi {
                (HighResPreviewOutcome::Passed(sim), first_tag)
            } else {
                resolve_hires_outcome(
                    &sub_winner.id,
                    &cand_loser.id,
                    ctx_wl,
                    chunk_sigs,
                    hires_cache,
                )
            };
            let burst_mismatch = detect_burst_metadata_mismatch_with_exif(
                &sub_winner.original_file_name,
                asset_exif_capture_iso(&sub_winner).as_deref(),
                has_camera_exif(&sub_winner),
                &cand_loser.original_file_name,
                asset_exif_capture_iso(&cand_loser).as_deref(),
                has_camera_exif(&cand_loser),
            );
            match hi_outcome {
                HighResPreviewOutcome::Passed(hi_sim) => {
                    hires_pair_sims.insert((sub_winner.id.clone(), cand_loser.id.clone()), hi_sim);
                    if burst_mismatch.is_some()
                        && verify_ultra_strict_burst_override(&hi_sim).is_err()
                    {
                        continue;
                    }
                    verified_tags.push((cand_loser.id.clone(), hi_tag.or(first_tag)));
                    verified_sub_losers.push(cand_loser);
                }
                HighResPreviewOutcome::TransientError(_) => {
                    had_transient = true;
                }
                HighResPreviewOutcome::Rejected(hi_sim, _) => {
                    hires_pair_sims.insert((sub_winner.id.clone(), cand_loser.id.clone()), hi_sim);
                }
                HighResPreviewOutcome::PreviewUnavailable => {
                    if burst_mismatch.is_none() {
                        verified_tags.push((cand_loser.id.clone(), first_tag));
                        verified_sub_losers.push(cand_loser);
                    }
                }
            }
        }

        if verified_sub_losers.is_empty() {
            continue;
        }
        if let DuplicateGroupEvaluation::Merge(rebuilt) = build_duplicate_merge_plan_with_winner(
            duplicate_id.to_string(),
            sub_winner.clone(),
            verified_sub_losers,
        ) {
            for (lid, tag) in verified_tags {
                verified_loser_to_winner.insert(lid, (sub_winner.original_file_name.clone(), tag));
            }
            plans.push(*rebuilt);
        }
    }

    (plans, verified_loser_to_winner, had_transient)
}

/// Stable fingerprint of a duplicate group's composition (winner + every asset's identity, content
/// checksum, and state). Any asset change, addition, removal, or winner flip changes the value.
fn duplicate_plan_fingerprint(plan: &DuplicateMergePlan) -> String {
    let mut assets: Vec<&ImmichDuplicateAssetDto> = std::iter::once(&plan.winner)
        .chain(plan.losers.iter())
        .collect();
    assets.sort_by(|a, b| a.id.cmp(&b.id));
    let mut parts: Vec<String> = Vec::with_capacity(assets.len() + 1);
    parts.push(format!("w={}", plan.winner.id.trim()));
    for a in assets {
        parts.push(format!(
            "{}|{}|{}|{}|{}|{}|{}",
            a.id.trim(),
            a.checksum.as_deref().unwrap_or(""),
            a.is_offline,
            asset_stack_id(a).unwrap_or(""),
            normalized_asset_media_kind(a),
            a.file_modified_at.as_deref().unwrap_or(""),
            a.original_file_name.trim()
        ));
    }
    parts.join(";")
}

fn should_prefer_preview_for_asset(asset: &ImmichDuplicateAssetDto) -> bool {
    if normalized_asset_media_kind(asset) != "IMAGE" {
        return false;
    }
    let ext = Path::new(asset.original_file_name.trim())
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    if ext == "png" {
        return true;
    }
    if let Some(exif) = asset.exif_info.as_ref() {
        if let (Some(w), Some(h)) = (exif.exif_image_width, exif.exif_image_height) {
            if w > 0 && h > 0 {
                let ar = (w as f64) / (h as f64);
                if !(0.65..=1.54).contains(&ar) {
                    return true;
                }
            }
        }
    }
    false
}

/// Returns `(signature, used_high_res_preview, preview_unavailable)` so 2nd-pass preview checks
/// neither re-fetch already-known 404 previews nor misreport failed decodes as high-res passes.
async fn fetch_asset_signature_for_merge(
    immich_target: &ImmichTarget,
    asset_id: &str,
    prefer_preview: bool,
) -> (Option<ImageSignature>, bool, bool) {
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

fn build_absorbed_summary(
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    db_rename_enabled: bool,
) -> String {
    let mut absorbed_parts: Vec<String> = Vec::new();
    if let Some(ref dt) = plan.metadata_update.date_time_original {
        absorbed_parts.push(format!("촬영일={}", &dt[..dt.len().min(19)]));
    }
    if let Some(ref tz) = plan.metadata_update.time_zone {
        absorbed_parts.push(format!("시간대={}", tz));
    }
    if !albums_to_join.is_empty() {
        let names: Vec<&str> = albums_to_join.iter().map(|(_, n)| n.as_str()).collect();
        absorbed_parts.push(format!(
            "앨범 {}개({})",
            albums_to_join.len(),
            names.join(", ")
        ));
    }
    if !plan.tag_ids_to_add.is_empty() {
        absorbed_parts.push(format!("태그 {}개", plan.tag_ids_to_add.len()));
    }
    if plan.metadata_update.latitude.is_some() && plan.metadata_update.longitude.is_some() {
        absorbed_parts.push("GPS 좌표".to_string());
    }
    if plan.metadata_update.is_favorite == Some(true) {
        absorbed_parts.push("즐겨찾기".to_string());
    }
    if plan.metadata_update.description.is_some() {
        absorbed_parts.push("설명".to_string());
    }
    if plan.metadata_update.rating.is_some() {
        absorbed_parts.push("별점".to_string());
    }
    if plan.merged_live_photo_video_id.is_some() {
        absorbed_parts.push("라이브포토 영상".to_string());
    }
    if db_rename_enabled {
        if let Some(ref name) = plan.merged_original_file_name {
            absorbed_parts.push(format!("파일명(비공식 DB)={}", name));
        }
    }

    if absorbed_parts.is_empty() {
        "Winner에 이미 모든 최신/최적 메타데이터 보유".to_string()
    } else {
        format!("흡수 병합: {}", absorbed_parts.join(", "))
    }
}

#[derive(Debug)]
pub enum DuplicateMergeExecutionError {
    GroupHeld(anyhow::Error),
    DbInfrastructure(String),
}

impl std::fmt::Display for DuplicateMergeExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GroupHeld(err) => write!(f, "{}", err),
            Self::DbInfrastructure(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for DuplicateMergeExecutionError {}

pub(crate) async fn preflight_immich_db_client(
    state: &Arc<AppState>,
    config: &AppConfig,
    immich_target: &ImmichTarget,
) -> Result<Option<ImmichDbClient>> {
    if !config.enable_immich_db_rename {
        return Ok(None);
    }
    match ImmichDbClient::connect_and_verify(
        &config.immich_db_url,
        Some(immich_target),
        config.immich_filename_rollback_path(),
    )
    .await
    {
        Ok((client, msg)) => {
            state.record_connection_result("immich_db", true, msg).await;
            Ok(Some(client))
        }
        Err(err) => {
            let err_msg = err.to_string();
            state
                .record_connection_result("immich_db", false, err_msg.clone())
                .await;
            Err(anyhow!(
                "비공식 Immich DB 사전 검증(Preflight) 실패: {}",
                err_msg
            ))
        }
    }
}

pub async fn execute_duplicate_merge_plan_with_updater(
    state: &Arc<AppState>,
    immich_target: &ImmichTarget,
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    mode_tag: &str,
    job_state: JobState,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> std::result::Result<Option<String>, DuplicateMergeExecutionError> {
    if plan.metadata_update.has_updates() {
        immich_target
            .update_asset_metadata(&plan.metadata_update)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "메타데이터 병합 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    if let Some(ref vid_id) = plan.merged_live_photo_video_id {
        immich_target
            .link_live_photo_video(&plan.winner.id, vid_id)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "라이브포토 영상 연결 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    for (album_id, album_name) in albums_to_join {
        if let Err(err) = immich_target
            .add_assets_to_album(album_id, std::slice::from_ref(&plan.winner.id))
            .await
        {
            let err_str = err.to_string();
            if err_str.contains("HTTP 403") {
                return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "공유 앨범('{}') 쓰기 권한 부족(HTTP 403)으로 삭제 보류: {}",
                    album_name,
                    err_str
                )));
            }
            return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                "앨범('{}') 편입 실패로 삭제 보류: {}",
                album_name,
                err_str
            )));
        }
    }

    for tag_id in &plan.tag_ids_to_add {
        immich_target
            .add_assets_to_tag(tag_id, std::slice::from_ref(&plan.winner.id))
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "태그 편입 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    let mut applied_new_name: Option<String> = None;
    if let (Some(updater), Some(ref new_name)) = (filename_updater, &plan.merged_original_file_name)
    {
        match updater
            .rename_asset_original_file_name(
                &plan.duplicate_id,
                &plan.winner.id,
                &plan.winner.original_file_name,
                new_name,
            )
            .await
        {
            Ok(()) => {
                applied_new_name = Some(new_name.clone());
            }
            Err(ImmichDbRenameError::RowMismatch {
                asset_id,
                expected_db_value,
            }) => {
                return Err(DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "Immich DB 파일명 불일치(asset={}, expected='{}')로 패자 삭제 보류(Fail-Closed)",
                    asset_id,
                    expected_db_value
                )));
            }
            Err(ImmichDbRenameError::Infrastructure(msg)) => {
                return Err(DuplicateMergeExecutionError::DbInfrastructure(msg));
            }
        }
    }

    for loser_id in &plan.loser_ids_to_unlink_live_video {
        immich_target
            .unlink_live_photo_video(loser_id)
            .await
            .map_err(|err| {
                DuplicateMergeExecutionError::GroupHeld(anyhow!(
                    "중복본 라이브포토 연결 해제 실패로 삭제 보류: {}",
                    err
                ))
            })?;
    }

    immich_target
        .trash_assets(&plan.loser_ids)
        .await
        .map_err(|err| {
            DuplicateMergeExecutionError::GroupHeld(anyhow!("중복본 휴지통 이동 실패: {}", err))
        })?;

    // Only match local DB `resource_id` against `device_asset_id` when the asset was uploaded
    // by this sync engine (or when `device_id` is omitted in older/mock responses).
    let loser_device_ids: Vec<String> = plan
        .losers
        .iter()
        .filter(|l| {
            l.device_id
                .as_deref()
                .map(|d| d.trim().is_empty() || d.trim() == IMMICH_SYNC_DEVICE_ID)
                .unwrap_or(true)
        })
        .filter_map(|l| l.device_asset_id.clone())
        .collect();
    let loser_sha1_hashes: Vec<String> = plan
        .losers
        .iter()
        .filter_map(|l| decode_immich_checksum_to_hex(l.checksum.as_deref()))
        .collect();
    let winner_sha1_hex = decode_immich_checksum_to_hex(plan.winner.checksum.as_deref());
    if let Err(err) = state
        .db
        .remap_merged_immich_assets_with_hashes(
            &plan.loser_ids,
            &loser_device_ids,
            &loser_sha1_hashes,
            &plan.winner.id,
            winner_sha1_hex.as_deref(),
        )
        .await
    {
        state
            .emit_warn(
                "repair",
                job_state,
                Some(plan.winner.original_file_name.clone()),
                format!(
                    "[{}] 로컬 DB 매핑 갱신 경고 ({}): {}",
                    mode_tag, plan.winner.original_file_name, err
                ),
            )
            .await;
    }

    Ok(applied_new_name)
}

pub async fn execute_duplicate_merge_plan(
    state: &Arc<AppState>,
    immich_target: &ImmichTarget,
    plan: &DuplicateMergePlan,
    albums_to_join: &[(String, String)],
    mode_tag: &str,
    job_state: JobState,
) -> Result<()> {
    execute_duplicate_merge_plan_with_updater(
        state,
        immich_target,
        plan,
        albums_to_join,
        mode_tag,
        job_state,
        None,
    )
    .await
    .map(|_| ())
    .map_err(|err| match err {
        DuplicateMergeExecutionError::GroupHeld(e) => e,
        DuplicateMergeExecutionError::DbInfrastructure(msg) => anyhow!(msg),
    })
}

fn loser_entry_from_sim(
    loser: &ImmichDuplicateAssetDto,
    verified: bool,
    sim: Option<VisualSimilarity>,
    reason: String,
) -> DuplicateMergeLoserEntry {
    DuplicateMergeLoserEntry {
        asset: DuplicateMergeAssetSummary::from_dto(loser),
        verified,
        trashed: false,
        dhash_distance: sim.map(|s| s.dhash_distance),
        similarity_score: sim.map(|s| s.rgb_correlation.clamp(0.0, 1.0)),
        chroma_mae: sim.map(|s| s.chroma_mae),
        max_patch_chroma_mae: sim.map(|s| s.max_patch_chroma_mae),
        max_patch_mae: sim.map(|s| s.max_patch_mae),
        p98_luma_diff: sim.map(|s| s.p98_luma_diff),
        aspect_ratio_diff: sim.map(|s| s.aspect_ratio_diff),
        reason,
    }
}

pub async fn run_merge_immich_duplicates(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
) -> Result<u64> {
    run_merge_immich_duplicates_with_limit(state, config, dry_run, None).await
}

fn build_merge_immich_target(
    state: &Arc<AppState>,
    config: &AppConfig,
) -> Result<Arc<ImmichTarget>> {
    if config.immich_url.trim().is_empty() || config.immich_api_key.trim().is_empty() {
        return Err(anyhow!(
            "Immich 서버 URL 또는 API Key가 설정되지 않았습니다."
        ));
    }

    let target_limiter =
        RateLimiter::new((config.rate_limit_rps * 10.0).max(50.0), config.max_retries);
    Ok(Arc::new(ImmichTarget::new_with_client(
        config.immich_url.clone(),
        config.immich_api_key.clone(),
        state.http_client.clone(),
        target_limiter,
    )))
}

async fn persist_duplicate_merge_report(
    state: &Arc<AppState>,
    config: &AppConfig,
    mode_tag: &str,
    dry_run: bool,
    mut report_entries: Vec<DuplicateMergeGroupEntry>,
) {
    // Order held-back and partial-hold groups first so reviewers see exceptions immediately
    report_entries.sort_by_key(|e| match e.verdict {
        DuplicateMergeVerdict::HeldBack => 0u8,
        DuplicateMergeVerdict::PartialHold => 1u8,
        DuplicateMergeVerdict::ReadyToMerge => 2u8,
    });

    let mut report = DuplicateMergeReport {
        generated_at: chrono::Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        dry_run,
        policy_version: DUPLICATE_MERGE_POLICY_VERSION,
        summary: DuplicateMergeSummary::default(),
        entries: report_entries,
    };
    report.recompute_summary();
    if let Err(err) = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &report) {
        state
            .emit_warn(
                "repair",
                JobState::Syncing,
                None,
                format!("[{}] 비교 리포트 저장 경고: {}", mode_tag, err),
            )
            .await;
    }
    *state.duplicate_merge_report.write().await = Some(report);
}

pub async fn run_merge_immich_duplicates_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;
    let preflight_client = preflight_immich_db_client(&state, &config, &immich_target).await?;
    let db_client = if dry_run {
        if let Some(client) = preflight_client {
            client.close().await;
        }
        None
    } else {
        preflight_client
    };

    let result = run_merge_immich_duplicates_core(
        state,
        config,
        immich_target,
        dry_run,
        limit,
        db_client.as_ref().map(|c| c as &dyn ImmichFilenameUpdater),
        true,
    )
    .await;
    if let Some(client) = db_client {
        client.close().await;
    }
    result
}

pub async fn run_merge_immich_duplicates_with_updater(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;
    let updater = if dry_run { None } else { filename_updater };
    run_merge_immich_duplicates_core(state, config, immich_target, dry_run, limit, updater, true)
        .await
}

/// Outcome of classifying a held image group as a non-destructive stack candidate.
#[derive(Debug, Default)]
struct StackClassification {
    burst: bool,
    similar_scene: bool,
    reason: Option<String>,
    reject_reason: Option<String>,
    partial_stack_hint: Option<String>,
}

impl StackClassification {
    fn rejected(reason: impl Into<String>) -> Self {
        Self {
            reject_reason: Some(reason.into()),
            ..Self::default()
        }
    }

    fn apply_to(self, entry: &mut DuplicateMergeGroupEntry) {
        entry.burst_candidate = self.burst;
        entry.similar_scene_candidate = self.similar_scene;
        entry.burst_reason = self.reason;
        entry.stack_reject_reason = self.reject_reason;
        entry.partial_stack_hint = self.partial_stack_hint;
    }
}

/// Stacking is reversible, so unlike merge it does not fail closed on missing/erroring high-res
/// previews: pairs without a high-res similarity are evaluated on the chunk (thumbnail) signatures.
fn classify_group_stack_candidate(
    winner: &ImmichDuplicateAssetDto,
    remaining_losers: &[&ImmichDuplicateAssetDto],
    chunk_sigs: &HashMap<String, (Option<ImageSignature>, bool, bool)>,
    hires_pair_sims: &HashMap<(String, String), VisualSimilarity>,
) -> StackClassification {
    if remaining_losers.is_empty() {
        return StackClassification::default();
    }

    struct BurstFrameRecord<'a> {
        asset: &'a ImmichDuplicateAssetDto,
        exif_iso: Option<String>,
        fallback_iso: Option<String>,
        has_camera_exif: bool,
        sig: &'a ImageSignature,
    }

    // Ineligible assets block the whole-group candidate but are only excluded (not fatal) for
    // the diagnostic partial-stack hint.
    let total_frames = 1 + remaining_losers.len();
    let mut ineligible_reason: Option<String> = None;
    let mut frame_records: Vec<BurstFrameRecord<'_>> = Vec::with_capacity(total_frames);
    for (idx, asset) in std::iter::once(winner)
        .chain(remaining_losers.iter().copied())
        .enumerate()
    {
        let role = if idx == 0 { "대표 자산" } else { "자산" };
        let blocked = if asset.is_offline {
            Some("오프라인(손상)")
        } else if normalized_asset_media_kind(asset) != "IMAGE" {
            Some("이미지가 아님")
        } else if asset_stack_id(asset).is_some() {
            Some("기존 Immich 스택 소속")
        } else {
            None
        };
        let sig = chunk_sigs.get(&asset.id).and_then(|(s, _, _)| s.as_ref());
        let blocked = blocked.or(if sig.is_none() {
            Some("썸네일 없음")
        } else {
            None
        });
        match (blocked, sig) {
            (None, Some(sig)) => frame_records.push(BurstFrameRecord {
                asset,
                exif_iso: asset_exif_capture_iso(asset),
                fallback_iso: asset_capture_iso(asset),
                has_camera_exif: has_camera_exif(asset),
                sig,
            }),
            (blocked, _) => {
                if ineligible_reason.is_none() {
                    ineligible_reason = Some(format!(
                        "{} {} ({})",
                        role,
                        blocked.unwrap_or("썸네일 없음"),
                        asset.original_file_name
                    ));
                }
            }
        }
    }

    let frames: Vec<BurstFrameInput<'_>> = frame_records
        .iter()
        .map(|rec| BurstFrameInput {
            asset_id: &rec.asset.id,
            file_name: &rec.asset.original_file_name,
            exif_capture_iso: rec.exif_iso.as_deref(),
            fallback_capture_iso: rec.fallback_iso.as_deref(),
            has_camera_exif: rec.has_camera_exif,
            sig: rec.sig,
        })
        .collect();

    let whole_group = match ineligible_reason {
        Some(reason) => Err(reason),
        None => evaluate_stack_sequence_candidate(&frames, hires_pair_sims),
    };
    match whole_group {
        Ok((kind, reason)) => StackClassification {
            burst: kind == StackCandidateKind::Burst,
            similar_scene: kind == StackCandidateKind::SimilarScene,
            reason: Some(reason),
            ..StackClassification::default()
        },
        Err(reject) => {
            let mut out = StackClassification::rejected(reject);
            if total_frames >= 3 {
                out.partial_stack_hint =
                    find_longest_stackable_subrun(&frames, hires_pair_sims, total_frames).map(
                        |hint| {
                            format!(
                                "부분 스택 가능 {}/{}장 ({}): {}",
                                hint.frame_count,
                                hint.total_frames,
                                match hint.kind {
                                    StackCandidateKind::Burst => "연사",
                                    StackCandidateKind::SimilarScene => "유사 장면",
                                },
                                hint.file_names.join(", ")
                            )
                        },
                    );
            }
            out
        }
    }
}

async fn run_merge_immich_duplicates_core(
    state: Arc<AppState>,
    config: AppConfig,
    immich_target: Arc<ImmichTarget>,
    dry_run: bool,
    limit: Option<u64>,
    filename_updater: Option<&dyn ImmichFilenameUpdater>,
    finish_job_on_return: bool,
) -> Result<u64> {
    let groups = immich_target.get_duplicates().await?;
    let mut plans: Vec<Box<DuplicateMergePlan>> = groups
        .into_iter()
        .filter_map(|g| match evaluate_duplicate_group(&g) {
            DuplicateGroupEvaluation::Merge(p) => Some(p),
            DuplicateGroupEvaluation::SkippedInsufficientAssets => None,
        })
        .collect();

    if plans.is_empty() {
        let empty_report = DuplicateMergeReport {
            generated_at: chrono::Utc::now().to_rfc3339(),
            immich_url: config.immich_url.clone(),
            dry_run,
            policy_version: DUPLICATE_MERGE_POLICY_VERSION,
            summary: DuplicateMergeSummary::default(),
            entries: Vec::new(),
        };
        let _ = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &empty_report);
        *state.duplicate_merge_report.write().await = Some(empty_report);
        if finish_job_on_return {
            state
                .finish_job(
                    "repair",
                    "[중복 스마트 병합] Immich에서 감지된 중복 사진 그룹이 없습니다.",
                )
                .await;
        }
        return Ok(0);
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        plans.truncate(n as usize);
    }

    let mode_tag = if dry_run {
        "중복 스마트 병합 Dry-Run"
    } else {
        "중복 스마트 병합"
    };

    state
        .begin_phase("repair", JobState::Syncing, plans.len() as u64)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[{}] Immich 중복 그룹 {}건 분석 및 선택적 메타데이터 병합을 시작합니다.",
                mode_tag,
                plans.len()
            ),
        )
        .await;

    // Execution reuses deterministic holds / stack candidates from the latest same-policy report
    // when the group's composition fingerprint is unchanged, skipping thumbnail and high-res
    // re-verification. Ready/partial-hold groups are always re-verified before any trash move.
    let mut carried_entries: Vec<DuplicateMergeGroupEntry> = Vec::new();
    if !dry_run {
        let prior = {
            let in_mem = state.duplicate_merge_report.read().await.clone();
            in_mem.or_else(|| load_duplicate_merge_report(&config.duplicate_merge_report_path()))
        };
        let carry_map: HashMap<String, DuplicateMergeGroupEntry> = prior
            .filter(|r| {
                r.policy_version == DUPLICATE_MERGE_POLICY_VERSION
                    && normalize_immich_url_key(&r.immich_url)
                        == normalize_immich_url_key(&config.immich_url)
            })
            .map(|r| {
                r.entries
                    .into_iter()
                    .filter(|e| {
                        e.verdict == DuplicateMergeVerdict::HeldBack
                            && e.resolution == DuplicateMergeResolution::Pending
                            && e.fingerprint.is_some()
                    })
                    .map(|e| (e.duplicate_id.trim().to_string(), e))
                    .collect()
            })
            .unwrap_or_default();
        if !carry_map.is_empty() {
            plans.retain(|p| {
                let Some(prev) = carry_map.get(p.duplicate_id.trim()) else {
                    return true;
                };
                if prev.fingerprint.as_deref() != Some(duplicate_plan_fingerprint(p).as_str()) {
                    return true;
                }
                carried_entries.push(prev.clone());
                false
            });
        }
        if !carried_entries.is_empty() {
            state
                .processed_files
                .fetch_add(carried_entries.len() as u64, Ordering::SeqCst);
            state
                .emit_event(
                    "repair",
                    JobState::Syncing,
                    None,
                    format!(
                        "[{}] 구성이 변하지 않은 보류·후보 {}그룹은 직전 리포트 판정을 이월하고, 나머지 {}그룹만 검증합니다.",
                        mode_tag,
                        carried_entries.len(),
                        plans.len()
                    ),
                )
                .await;
        }
    }

    let all_albums = if plans.is_empty() {
        Vec::new()
    } else {
        immich_target.list_all_albums().await?
    };
    let has_non_empty_albums = !all_albums.is_empty();
    let mut album_map: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let mut albums_preloaded = !has_non_empty_albums;

    if has_non_empty_albums {
        let populated: Vec<(String, String)> = all_albums
            .iter()
            .filter(|a| a.asset_count > 0 && !a.id.trim().is_empty())
            .map(|a| (a.id.clone(), a.album_name.clone()))
            .collect();
        let fetched: Vec<Result<(String, String, Vec<_>)>> = stream::iter(populated)
            .map(|(aid, aname)| {
                let target = Arc::clone(&immich_target);
                async move {
                    let assets = target.get_album_assets(&aid).await?;
                    Ok((aid, aname, assets))
                }
            })
            .buffer_unordered(4)
            .collect()
            .await;

        let mut all_ok = true;
        for item in fetched {
            match item {
                Ok((aid, aname, assets)) => {
                    for asset in assets {
                        if !asset.id.is_empty() {
                            album_map
                                .entry(asset.id)
                                .or_default()
                                .push((aid.clone(), aname.clone()));
                        }
                    }
                }
                Err(_) => {
                    all_ok = false;
                    break;
                }
            }
        }
        albums_preloaded = all_ok;
    }

    // Collect active Live Photo companion video IDs only when at least one video group can reach
    // Guard #1 (online video winner + at least one unstacked video loser).
    // Fail-closed: if the lookup fails, video auto-merges are held with transient state so no
    // companion `.MOV` can be trashed without checking Live Photo references.
    let has_video_plans = plans.iter().any(|p| {
        !p.winner.is_offline
            && normalized_asset_media_kind(&p.winner) == "VIDEO"
            && p.losers.iter().any(|l| {
                normalized_asset_media_kind(l) == "VIDEO" && asset_stack_id(l).is_none()
            })
    });
    let mut referenced_live_video_ids: HashSet<String> = HashSet::new();
    let mut live_photo_lookup_failed = false;
    if has_video_plans {
        let mut scanned_lp_images: u64 = 0;
        'lp_scan: for vis in [None, Some("archive")] {
            let mut page: u32 = 1;
            loop {
                if state.is_stopping() {
                    break 'lp_scan;
                }
                match immich_target
                    .search_active_images_page(page, DUP_MERGE_LIVE_PHOTO_PAGE_SIZE, vis)
                    .await
                {
                    Ok((items, next_page)) => {
                        scanned_lp_images += items.len() as u64;
                        for asset in items {
                            if asset.is_trashed {
                                continue;
                            }
                            if let Some(vid_id) = asset
                                .live_photo_video_id
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                referenced_live_video_ids.insert(vid_id.to_string());
                            }
                        }
                        state
                            .emit_progress_throttled("repair", JobState::Syncing, None, || {
                                format!(
                                    "[{}] 활성 라이브포토 연결 영상 조회 중... (사진 {}장 스캔, 연결 영상 {}건 확인)",
                                    mode_tag,
                                    scanned_lp_images,
                                    referenced_live_video_ids.len()
                                )
                            })
                            .await;
                        match next_page {
                            Some(np) => page = np,
                            None => break,
                        }
                    }
                    Err(err) => {
                        live_photo_lookup_failed = true;
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                None,
                                format!(
                                    "[{}] 활성 라이브포토 연결 영상 조회 실패로 동영상 자동 병합을 보류합니다(Fail-Closed): {}",
                                    mode_tag, err
                                ),
                            )
                            .await;
                        break 'lp_scan;
                    }
                }
            }
        }
    }

    let total_plans = (plans.len() + carried_entries.len()) as u64;
    let mut merged_groups = 0u64;
    let mut trashed_assets = 0u64;
    let mut skipped_visual_groups = carried_entries.len() as u64;
    let mut skipped_visual_losers: u64 =
        carried_entries.iter().map(|e| e.losers.len() as u64).sum();
    let mut report_entries: Vec<DuplicateMergeGroupEntry> =
        Vec::with_capacity(plans.len() + carried_entries.len());
    report_entries.append(&mut carried_entries);

    // Process in bounded chunks so decoded image signatures (~22 KB each) are dropped immediately
    // after each chunk instead of accumulating in RAM across thousands of duplicate groups.
    let mut remaining_plans = plans.into_iter();
    loop {
        if state.is_stopping() {
            break;
        }
        let chunk: Vec<Box<DuplicateMergePlan>> = remaining_plans
            .by_ref()
            .take(DUP_MERGE_VERIFY_CHUNK_SIZE)
            .collect();
        if chunk.is_empty() {
            break;
        }

        // Prefetch & decode thumbnails/previews concurrently for this chunk only (skip offline winners)
        let mut fetch_targets: Vec<(String, bool)> = Vec::new();
        let mut seen_fetch_ids: HashSet<String> = HashSet::new();
        for p in &chunk {
            if p.winner.is_offline {
                continue;
            }
            let winner_kind = normalized_asset_media_kind(&p.winner);
            if winner_kind == "VIDEO" && live_photo_lookup_failed {
                continue;
            }
            let group_prefers_preview = winner_kind == "IMAGE"
                && (should_prefer_preview_for_asset(&p.winner)
                    || p.losers.iter().any(should_prefer_preview_for_asset));
            if seen_fetch_ids.insert(p.winner.id.clone()) {
                fetch_targets.push((p.winner.id.clone(), group_prefers_preview));
            }
            for loser in &p.losers {
                if seen_fetch_ids.insert(loser.id.clone()) {
                    fetch_targets.push((loser.id.clone(), group_prefers_preview));
                }
            }
        }

        let chunk_sigs: HashMap<String, (Option<ImageSignature>, bool, bool)> =
            stream::iter(fetch_targets)
                .map(|(aid, prefer_preview)| {
                    let target = Arc::clone(&immich_target);
                    async move {
                        let sig =
                            fetch_asset_signature_for_merge(&target, &aid, prefer_preview).await;
                        (aid, sig)
                    }
                })
                .buffer_unordered(DUP_MERGE_VERIFY_CONCURRENCY)
                .collect()
                .await;

        // Prefetch each needed high-res preview once, concurrently, instead of downloading both
        // previews sequentially for every winner/loser pair inside the per-group loop.
        let hires_cache: HashMap<String, HiresSig> =
            stream::iter(plan_hires_prefetch(&chunk, &chunk_sigs))
                .map(|aid| {
                    let target = Arc::clone(&immich_target);
                    async move {
                        let sig = fetch_hires_signature(&target, &aid).await;
                        (aid, sig)
                    }
                })
                .buffer_unordered(DUP_MERGE_VERIFY_CONCURRENCY)
                .collect()
                .await;

        for initial_plan in chunk {
            if state.is_stopping() {
                break;
            }

            let winner_kind = normalized_asset_media_kind(&initial_plan.winner);
            let winner_stack = asset_stack_id(&initial_plan.winner);
            let winner_duration =
                parse_immich_duration_secs(initial_plan.winner.duration.as_deref());
            let winner_exif_capture_iso = asset_exif_capture_iso(&initial_plan.winner);
            let winner_has_camera_exif = has_camera_exif(&initial_plan.winner);
            let (winner_sig, winner_used_hires, winner_preview_unavail) = chunk_sigs
                .get(&initial_plan.winner.id)
                .map(|(s, hi, unavail)| (s.as_ref(), *hi, *unavail))
                .unwrap_or((None, false, false));

            let mut verified_losers: Vec<ImmichDuplicateAssetDto> =
                Vec::with_capacity(initial_plan.losers.len());
            let mut loser_reports: Vec<DuplicateMergeLoserEntry> =
                Vec::with_capacity(initial_plan.losers.len());
            let mut hold_reasons: Vec<String> = Vec::new();
            let mut hires_pair_sims: HashMap<(String, String), VisualSimilarity> = HashMap::new();
            // Holds caused by transient fetch/decode failures are never fingerprinted for reuse.
            let mut had_transient_hold = false;
            let plan_fingerprint = duplicate_plan_fingerprint(&initial_plan);

            if initial_plan.winner.is_offline {
                skipped_visual_groups += 1;
                skipped_visual_losers += initial_plan.losers.len() as u64;
                let msg = "Winner 자산이 오프라인(손상) 상태여서 자동 병합 보류".to_string();
                for loser in &initial_plan.losers {
                    loser_reports.push(loser_entry_from_sim(loser, false, None, msg.clone()));
                }
                report_entries.push(DuplicateMergeGroupEntry {
                    duplicate_id: initial_plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                    losers: loser_reports,
                    verdict: DuplicateMergeVerdict::HeldBack,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: "보류됨".to_string(),
                    reason: msg.clone(),
                    target_file_name: None,
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    partial_edit_candidate: false,
                    partial_edit_reason: None,
                    distinct_candidate: false,
                    distinct_reason: None,
                    fingerprint: Some(plan_fingerprint.clone()),
                });
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(initial_plan.winner.original_file_name.clone()),
                        format!(
                            "[{}] {} ({})",
                            mode_tag, msg, initial_plan.winner.original_file_name
                        ),
                    )
                    .await;
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            if winner_kind == "IMAGE" {
                let Some(w_sig) = winner_sig else {
                    skipped_visual_groups += 1;
                    skipped_visual_losers += initial_plan.losers.len() as u64;
                    let msg =
                        "Winner 썸네일 시각 검증 불가(Fail-Closed)로 자동 병합 보류".to_string();
                    for loser in &initial_plan.losers {
                        loser_reports.push(loser_entry_from_sim(loser, false, None, msg.clone()));
                    }
                    report_entries.push(DuplicateMergeGroupEntry {
                        duplicate_id: initial_plan.duplicate_id.clone(),
                        winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                        losers: loser_reports,
                        verdict: DuplicateMergeVerdict::HeldBack,
                        resolution: DuplicateMergeResolution::Pending,
                        absorbed_summary: "보류됨".to_string(),
                        reason: msg.clone(),
                        target_file_name: None,
                        renamed_from: None,
                        burst_candidate: false,
                        burst_reason: None,
                        stacked_id: None,
                        stack_dismiss_failed: false,
                        similar_scene_candidate: false,
                        stack_reject_reason: None,
                        partial_stack_hint: None,
                        partial_edit_candidate: false,
                        partial_edit_reason: None,
                        distinct_candidate: false,
                        distinct_reason: None,
                        fingerprint: None,
                    });
                    state
                        .emit_warn(
                            "repair",
                            JobState::Syncing,
                            Some(initial_plan.winner.original_file_name.clone()),
                            format!(
                                "[{}] {} ({})",
                                mode_tag, msg, initial_plan.winner.original_file_name
                            ),
                        )
                        .await;
                    state.processed_files.fetch_add(1, Ordering::SeqCst);
                    continue;
                };

                for loser in &initial_plan.losers {
                    if normalized_asset_media_kind(loser) != "IMAGE" {
                        skipped_visual_losers += 1;
                        let reason = "미디어 타입 불일치로 중복 병합 보류".to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] 미디어 타입 불일치로 중복 병합 보류 ({} ↔ {})",
                                    mode_tag,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name
                                ),
                            )
                            .await;
                        continue;
                    }

                    if let Some(l_stack) = asset_stack_id(loser) {
                        skipped_visual_losers += 1;
                        let reason = if Some(l_stack) == winner_stack {
                            "동일 Immich 스택(사용자 묶음)에 소속된 자산으로 보류".to_string()
                        } else {
                            "별도 Immich 스택(Stack)에 소속된 자산으로 보류".to_string()
                        };
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(
                            loser,
                            false,
                            None,
                            reason.clone(),
                        ));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] {} ({} ↔ {})",
                                    mode_tag,
                                    reason,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name
                                ),
                            )
                            .await;
                        continue;
                    }

                    let (loser_sig, loser_used_hires, loser_preview_unavail) = chunk_sigs
                        .get(&loser.id)
                        .map(|(s, hi, unavail)| (s.as_ref(), *hi, *unavail))
                        .unwrap_or((None, false, false));

                    let loser_exif_capture_iso = asset_exif_capture_iso(loser);
                    let loser_has_camera_exif = has_camera_exif(loser);
                    let burst_reason_opt = detect_burst_metadata_mismatch_with_exif(
                        &initial_plan.winner.original_file_name,
                        winner_exif_capture_iso.as_deref(),
                        winner_has_camera_exif,
                        &loser.original_file_name,
                        loser_exif_capture_iso.as_deref(),
                        loser_has_camera_exif,
                    );

                    let pair_ctx = loser_sig.map(|l_sig| {
                        build_duplicate_pair_context(&initial_plan.winner, w_sig, loser, l_sig)
                    });
                    match loser_sig {
                        Some(l_sig) => {
                            let ctx = pair_ctx.unwrap();
                            match verify_duplicate_pair_advanced(w_sig, l_sig, ctx) {
                                Ok((sim, match_tag)) => {
                                    // 2nd-pass high-res preview verification when 1st pass only inspected 250px thumbnails
                                    let already_hires = winner_used_hires && loser_used_hires;
                                    let (hi_outcome, hi_match_tag) = if already_hires {
                                        (HighResPreviewOutcome::Passed(sim), match_tag)
                                    } else if winner_preview_unavail || loser_preview_unavail {
                                        (HighResPreviewOutcome::PreviewUnavailable, match_tag)
                                    } else {
                                        resolve_hires_outcome(
                                            &initial_plan.winner.id,
                                            &loser.id,
                                            ctx,
                                            &chunk_sigs,
                                            &hires_cache,
                                        )
                                    };
                                    let effective_match_tag = hi_match_tag.or(match_tag);

                                    match hi_outcome {
                                        HighResPreviewOutcome::Rejected(hi_sim, hi_reason) => {
                                            hires_pair_sims.insert(
                                                (initial_plan.winner.id.clone(), loser.id.clone()),
                                                hi_sim,
                                            );
                                            skipped_visual_losers += 1;
                                            let reason = match burst_reason_opt {
                                                Some(b_reason) => format!(
                                                    "{} · 고해상도 프리뷰 정밀 비교 보류: {}",
                                                    b_reason, hi_reason
                                                ),
                                                None => format!(
                                                    "고해상도 프리뷰 정밀 비교 보류: {}",
                                                    hi_reason
                                                ),
                                            };
                                            hold_reasons.push(reason.clone());
                                            loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                false,
                                                Some(hi_sim),
                                                reason.clone(),
                                            ));
                                            state
                                            .emit_warn(
                                                "repair",
                                                JobState::Syncing,
                                                Some(loser.original_file_name.clone()),
                                                format!(
                                                    "[{}] 시각·비율·텍스트 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                    mode_tag,
                                                    loser.original_file_name,
                                                    initial_plan.winner.original_file_name,
                                                    reason
                                                ),
                                            )
                                            .await;
                                        }
                                        HighResPreviewOutcome::TransientError(err_msg) => {
                                            had_transient_hold = true;
                                            skipped_visual_losers += 1;
                                            let reason = match burst_reason_opt {
                                                Some(b_reason) => {
                                                    format!("{} · {}", b_reason, err_msg)
                                                }
                                                None => err_msg,
                                            };
                                            hold_reasons.push(reason.clone());
                                            loser_reports.push(loser_entry_from_sim(
                                                loser,
                                                false,
                                                Some(sim),
                                                reason.clone(),
                                            ));
                                            state
                                            .emit_warn(
                                                "repair",
                                                JobState::Syncing,
                                                Some(loser.original_file_name.clone()),
                                                format!(
                                                    "[{}] 고해상도 프리뷰 검증 오류로 병합 보류 ({} ↔ {}): {}",
                                                    mode_tag,
                                                    loser.original_file_name,
                                                    initial_plan.winner.original_file_name,
                                                    reason
                                                ),
                                            )
                                            .await;
                                        }
                                        HighResPreviewOutcome::Passed(hi_sim) => {
                                            hires_pair_sims.insert(
                                                (initial_plan.winner.id.clone(), loser.id.clone()),
                                                hi_sim,
                                            );
                                            if let Some(b_reason) = burst_reason_opt {
                                                match verify_ultra_strict_burst_override(&hi_sim) {
                                                    Ok(()) => {
                                                        verified_losers.push(loser.clone());
                                                        loser_reports.push(loser_entry_from_sim(
                                                        loser,
                                                        true,
                                                        Some(hi_sim),
                                                        format!(
                                                            "연사 의심 메타데이터를 고해상도 프리뷰 초고정밀 픽셀 일치로 해제·통과 (유사도 {:.1}%, dHash {}/64, 최대패치 {:.1}%, 상위2% {:.1}%)",
                                                            hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                            hi_sim.dhash_distance,
                                                            hi_sim.max_patch_mae * 100.0,
                                                            hi_sim.p98_luma_diff * 100.0
                                                        ),
                                                    ));
                                                    }
                                                    Err(strict_err) => {
                                                        skipped_visual_losers += 1;
                                                        let reason = format!(
                                                            "{} (고해상도 초고정밀 미달: {})",
                                                            b_reason, strict_err
                                                        );
                                                        hold_reasons.push(reason.clone());
                                                        loser_reports.push(loser_entry_from_sim(
                                                            loser,
                                                            false,
                                                            Some(hi_sim),
                                                            reason.clone(),
                                                        ));
                                                        state
                                                        .emit_warn(
                                                            "repair",
                                                            JobState::Syncing,
                                                            Some(loser.original_file_name.clone()),
                                                            format!(
                                                                "[{}] 연속 촬영 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                                mode_tag,
                                                                loser.original_file_name,
                                                                initial_plan.winner.original_file_name,
                                                                reason
                                                            ),
                                                        )
                                                        .await;
                                                    }
                                                }
                                            } else {
                                                verified_losers.push(loser.clone());
                                                let pass_reason = match effective_match_tag {
                                                    Some(tag) => format!(
                                                        "고해상도 프리뷰 정밀 검증 통과 ({}, 유사도 {:.1}%, dHash {}/64)",
                                                        tag,
                                                        hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                        hi_sim.dhash_distance
                                                    ),
                                                    None => format!(
                                                        "고해상도 프리뷰·비율·색감·8×8 패치 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                                        hi_sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                        hi_sim.dhash_distance
                                                    ),
                                                };
                                                loser_reports.push(loser_entry_from_sim(
                                                    loser,
                                                    true,
                                                    Some(hi_sim),
                                                    pass_reason,
                                                ));
                                            }
                                        }
                                        HighResPreviewOutcome::PreviewUnavailable => {
                                            if let Some(b_reason) = burst_reason_opt {
                                                // Fail-closed: never override burst metadata using only a
                                                // 250px thumbnail when high-res preview is unavailable.
                                                skipped_visual_losers += 1;
                                                let reason = format!(
                                                    "{} (고해상도 프리뷰 미제공으로 보류 유지)",
                                                    b_reason
                                                );
                                                hold_reasons.push(reason.clone());
                                                loser_reports.push(loser_entry_from_sim(
                                                    loser,
                                                    false,
                                                    Some(sim),
                                                    reason.clone(),
                                                ));
                                                state
                                                .emit_warn(
                                                    "repair",
                                                    JobState::Syncing,
                                                    Some(loser.original_file_name.clone()),
                                                    format!(
                                                        "[{}] 연속 촬영 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                                        mode_tag,
                                                        loser.original_file_name,
                                                        initial_plan.winner.original_file_name,
                                                        reason
                                                    ),
                                                )
                                                .await;
                                            } else {
                                                verified_losers.push(loser.clone());
                                                let pass_reason = match effective_match_tag {
                                                    Some(tag) => format!(
                                                        "시각 정밀 검증 통과 ({}, 유사도 {:.1}%, dHash {}/64)",
                                                        tag,
                                                        sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                        sim.dhash_distance
                                                    ),
                                                    None => format!(
                                                        "시각·비율·색감·8×8 패치 정밀 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                                        sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                                        sim.dhash_distance
                                                    ),
                                                };
                                                loser_reports.push(loser_entry_from_sim(
                                                    loser,
                                                    true,
                                                    Some(sim),
                                                    pass_reason,
                                                ));
                                            }
                                        }
                                    }
                                }
                                Err((sim, vis_reason)) => {
                                    skipped_visual_losers += 1;
                                    let reason = match burst_reason_opt {
                                        Some(b_reason) => format!("{} · {}", b_reason, vis_reason),
                                        None => vis_reason,
                                    };
                                    hold_reasons.push(reason.clone());
                                    loser_reports.push(loser_entry_from_sim(
                                        loser,
                                        false,
                                        Some(sim),
                                        reason.clone(),
                                    ));
                                    state
                                    .emit_warn(
                                        "repair",
                                        JobState::Syncing,
                                        Some(loser.original_file_name.clone()),
                                        format!(
                                            "[{}] 시각·비율·텍스트 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                            mode_tag,
                                            loser.original_file_name,
                                            initial_plan.winner.original_file_name,
                                            reason
                                        ),
                                    )
                                    .await;
                                }
                            }
                        }
                        None => {
                            had_transient_hold = true;
                            skipped_visual_losers += 1;
                            let reason = match burst_reason_opt {
                                Some(b_reason) => format!(
                                    "{} · 중복본 썸네일 시각 검증 불가(Fail-Closed)",
                                    b_reason
                                ),
                                None => "중복본 썸네일 시각 검증 불가(Fail-Closed)로 병합 보류"
                                    .to_string(),
                            };
                            hold_reasons.push(reason.clone());
                            loser_reports.push(loser_entry_from_sim(
                                loser,
                                false,
                                None,
                                reason.clone(),
                            ));
                            state
                                .emit_warn(
                                    "repair",
                                    JobState::Syncing,
                                    Some(loser.original_file_name.clone()),
                                    format!(
                                        "[{}] 중복본 썸네일 시각 검증 불가로 병합 보류 ({} ↔ {}): {}",
                                        mode_tag,
                                        loser.original_file_name,
                                        initial_plan.winner.original_file_name,
                                        reason
                                    ),
                                )
                                .await;
                        }
                    }
                }
            } else {
                // Non-image (VIDEO / AUDIO): Fail-closed duration + thumbnail visual guard
                for loser in &initial_plan.losers {
                    if normalized_asset_media_kind(loser) != winner_kind {
                        skipped_visual_losers += 1;
                        let reason = "미디어 타입 불일치로 중복 병합 보류".to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        continue;
                    }

                    if let Some(l_stack) = asset_stack_id(loser) {
                        skipped_visual_losers += 1;
                        let reason = if Some(l_stack) == winner_stack {
                            "동일 Immich 스택(사용자 묶음)에 소속된 자산으로 보류".to_string()
                        } else {
                            "별도 Immich 스택(Stack)에 소속된 자산으로 보류".to_string()
                        };
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(loser, false, None, reason));
                        continue;
                    }

                    // Guard #1: Live Photo companion video protection (Fail-Closed on lookup error)
                    if winner_kind == "VIDEO" && live_photo_lookup_failed {
                        had_transient_hold = true;
                        skipped_visual_losers += 1;
                        let reason =
                            "활성 라이브포토 연결 영상 조회 실패(Fail-Closed)로 동영상 자동 병합 보류"
                                .to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(
                            loser,
                            false,
                            None,
                            reason.clone(),
                        ));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] 동영상 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                    mode_tag,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name,
                                    reason
                                ),
                            )
                            .await;
                        continue;
                    }
                    if winner_kind == "VIDEO" && referenced_live_video_ids.contains(loser.id.trim())
                    {
                        // Intentionally leaves `had_transient_hold = false` so the hold fails safe
                        // and carries over until the next Dry-Run re-checks Live Photo references.
                        skipped_visual_losers += 1;
                        let reason =
                            "활성 라이브포토(Live Photo)에서 참조 중인 연결 영상(livePhotoVideoId) — 삭제 금지 · 병합 보류"
                                .to_string();
                        hold_reasons.push(reason.clone());
                        loser_reports.push(loser_entry_from_sim(
                            loser,
                            false,
                            None,
                            reason.clone(),
                        ));
                        state
                            .emit_warn(
                                "repair",
                                JobState::Syncing,
                                Some(loser.original_file_name.clone()),
                                format!(
                                    "[{}] 동영상 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                    mode_tag,
                                    loser.original_file_name,
                                    initial_plan.winner.original_file_name,
                                    reason
                                ),
                            )
                            .await;
                        continue;
                    }

                    let loser_sig = chunk_sigs.get(&loser.id).and_then(|(s, _, _)| s.as_ref());
                    if winner_sig.is_none() || loser_sig.is_none() {
                        had_transient_hold = true;
                    }
                    let loser_duration = parse_immich_duration_secs(loser.duration.as_deref());
                    match verify_visual_duplicate_video_pair(
                        winner_sig,
                        loser_sig,
                        winner_duration,
                        loser_duration,
                    ) {
                        Ok(sim) => {
                            let mut video_guard_reasons: Vec<String> = Vec::new();

                            // Guard #2: Strict relative/rounding duration gate
                            if let (Some(dw), Some(dl)) = (winner_duration, loser_duration) {
                                if !is_strict_video_duration_compatible(dw, dl) {
                                    video_guard_reasons.push(format!(
                                        "영상 재생시간 차이 ({:.1}초 ↔ {:.1}초)",
                                        dw, dl
                                    ));
                                }
                            }

                            // Guard #3: Sequential filename / EXIF capture-time / EXIF-missing epoch burst guard
                            let loser_exif_capture_iso = asset_exif_capture_iso(loser);
                            let loser_has_camera_exif = has_camera_exif(loser);
                            let mut has_time_delta_reason = false;
                            if let Some(burst_reason) = detect_burst_metadata_mismatch_with_exif(
                                &initial_plan.winner.original_file_name,
                                winner_exif_capture_iso.as_deref(),
                                winner_has_camera_exif,
                                &loser.original_file_name,
                                loser_exif_capture_iso.as_deref(),
                                loser_has_camera_exif,
                            ) {
                                if burst_reason.contains("촬영시각") {
                                    has_time_delta_reason = true;
                                }
                                video_guard_reasons.push(burst_reason);
                            }

                            let same_unique_stem = is_same_unique_asset_stem_pair(
                                &initial_plan.winner.original_file_name,
                                &loser.original_file_name,
                            );
                            if !same_unique_stem && !has_time_delta_reason {
                                let winner_epoch = asset_capture_epoch_secs(&initial_plan.winner);
                                let loser_epoch = asset_capture_epoch_secs(loser);
                                if let (Some(we), Some(le)) = (winner_epoch, loser_epoch) {
                                    let delta = we.abs_diff(le);
                                    if (2..=600).contains(&delta) {
                                        video_guard_reasons.push(format!(
                                            "동영상 촬영시각 {}초 차이(연속 촬영 의심)",
                                            delta
                                        ));
                                    }
                                }
                            }

                            if !video_guard_reasons.is_empty() {
                                skipped_visual_losers += 1;
                                let reason = video_guard_reasons.join(" · ");
                                hold_reasons.push(reason.clone());
                                loser_reports.push(loser_entry_from_sim(
                                    loser,
                                    false,
                                    Some(sim),
                                    reason.clone(),
                                ));
                                state
                                    .emit_warn(
                                        "repair",
                                        JobState::Syncing,
                                        Some(loser.original_file_name.clone()),
                                        format!(
                                            "[{}] 동영상 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                            mode_tag,
                                            loser.original_file_name,
                                            initial_plan.winner.original_file_name,
                                            reason
                                        ),
                                    )
                                    .await;
                            } else {
                                verified_losers.push(loser.clone());
                                loser_reports.push(loser_entry_from_sim(
                                    loser,
                                    true,
                                    Some(sim),
                                    format!(
                                        "동영상 썸네일·비율·재생시간 검증 통과 (유사도 {:.1}%, dHash {}/64)",
                                        sim.rgb_correlation.clamp(0.0, 1.0) * 100.0,
                                        sim.dhash_distance
                                    ),
                                ));
                            }
                        }
                        Err((sim_opt, reason)) => {
                            skipped_visual_losers += 1;
                            hold_reasons.push(reason.clone());
                            loser_reports.push(loser_entry_from_sim(
                                loser,
                                false,
                                sim_opt,
                                reason.clone(),
                            ));
                            state
                                .emit_warn(
                                    "repair",
                                    JobState::Syncing,
                                    Some(loser.original_file_name.clone()),
                                    format!(
                                        "[{}] 동영상 보호 가드로 병합 보류 ({} ↔ {}): {}",
                                        mode_tag,
                                        loser.original_file_name,
                                        initial_plan.winner.original_file_name,
                                        reason
                                    ),
                                )
                                .await;
                        }
                    }
                }
            }

            // Discover secondary duplicate sub-clusters among held image losers (e.g. an identical
            // `.jpg` backup paired with a `.PNG` screenshot inside a multi-frame group, or duplicate
            // copies of the same burst frame).
            let primary_verified_ids: HashSet<String> =
                verified_losers.iter().map(|v| v.id.clone()).collect();
            let initial_held_losers: Vec<ImmichDuplicateAssetDto> = initial_plan
                .losers
                .iter()
                .filter(|l| !primary_verified_ids.contains(&l.id))
                .cloned()
                .collect();
            let (secondary_plans, secondary_verified_map, secondary_had_transient) =
                if winner_kind == "IMAGE" && initial_held_losers.len() >= 2 {
                    find_secondary_subcluster_plans(
                        &initial_plan.duplicate_id,
                        &initial_held_losers,
                        &chunk_sigs,
                        &hires_cache,
                        &mut hires_pair_sims,
                    )
                } else {
                    (Vec::new(), HashMap::new(), false)
                };
            if secondary_had_transient {
                had_transient_hold = true;
            }
            if !secondary_verified_map.is_empty() {
                for l_rep in &mut loser_reports {
                    if let Some((sub_win_name, tag_opt)) =
                        secondary_verified_map.get(&l_rep.asset.id)
                    {
                        l_rep.verified = true;
                        l_rep.reason = match tag_opt {
                            Some(tag) => format!(
                                "내부 사본 정밀 검증 통과 ({}, 기준: {})",
                                tag, sub_win_name
                            ),
                            None => format!("내부 사본 정밀 검증 통과 (기준: {})", sub_win_name),
                        };
                    }
                }
            }
            let secondary_verified_count: usize =
                secondary_plans.iter().map(|p| p.loser_ids.len()).sum();
            if secondary_verified_count > 0 {
                skipped_visual_losers =
                    skipped_visual_losers.saturating_sub(secondary_verified_count as u64);
            }

            if verified_losers.is_empty() && secondary_plans.is_empty() {
                skipped_visual_groups += 1;
                let loser_refs: Vec<&ImmichDuplicateAssetDto> =
                    initial_plan.losers.iter().collect();
                let mut classification = if winner_kind == "IMAGE" {
                    classify_group_stack_candidate(
                        &initial_plan.winner,
                        &loser_refs,
                        &chunk_sigs,
                        &hires_pair_sims,
                    )
                } else {
                    StackClassification::default()
                };
                // Never flag genuine continuous-shooting bursts as partial edits.
                let partial_edit_reason = if !classification.burst {
                    detect_group_partial_edit_reason(
                        &initial_plan.winner,
                        &loser_refs,
                        winner_kind,
                        had_transient_hold,
                        &chunk_sigs,
                        &hires_cache,
                    )
                } else {
                    None
                };
                let is_partial_edit = partial_edit_reason.is_some();
                if is_partial_edit {
                    classification = StackClassification::default();
                }
                let distinct_reason =
                    if !classification.burst && !classification.similar_scene && !is_partial_edit {
                        classify_group_distinct_candidate(
                            &initial_plan.winner,
                            &loser_refs,
                            winner_kind,
                            had_transient_hold,
                            &chunk_sigs,
                            &hires_cache,
                            &hires_pair_sims,
                        )
                    } else {
                        None
                    };
                let is_distinct = distinct_reason.is_some();
                if is_distinct {
                    classification = StackClassification::default();
                }
                let summary_reason = if let Some(ref pe_msg) = partial_edit_reason {
                    pe_msg.clone()
                } else if let Some(ref d_msg) = distinct_reason {
                    d_msg.clone()
                } else if hold_reasons.is_empty() {
                    "시각·비율·텍스트 보호 가드로 자동 병합 보류".to_string()
                } else {
                    hold_reasons.join(" / ")
                };
                let mut entry = DuplicateMergeGroupEntry {
                    duplicate_id: initial_plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                    losers: loser_reports,
                    verdict: DuplicateMergeVerdict::HeldBack,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: "보류됨".to_string(),
                    reason: summary_reason,
                    target_file_name: None,
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    partial_edit_candidate: is_partial_edit,
                    partial_edit_reason,
                    distinct_candidate: is_distinct,
                    distinct_reason,
                    fingerprint: (!had_transient_hold).then(|| plan_fingerprint.clone()),
                };
                classification.apply_to(&mut entry);
                report_entries.push(entry);
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            let all_initial_losers = initial_plan.losers.clone();
            let has_primary_merge = !verified_losers.is_empty();
            let all_verified_ids: HashSet<String> = verified_losers
                .iter()
                .map(|v| v.id.clone())
                .chain(secondary_verified_map.keys().cloned())
                .collect();
            let had_partial_hold = all_verified_ids.len() < all_initial_losers.len();
            let remaining_held_losers: Vec<ImmichDuplicateAssetDto> = if had_partial_hold {
                all_initial_losers
                    .iter()
                    .filter(|l| !all_verified_ids.contains(&l.id))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            let plan = if !has_primary_merge {
                // Secondary-only sub-cluster merge: keep primary winner untouched in report
                initial_plan
            } else if !had_partial_hold && secondary_plans.is_empty() {
                initial_plan
            } else {
                // Lock the original winner while rebuilding metadata/live-photo/tag merge for verified losers only,
                // preventing effective_max_px changes from flipping the winner.
                match build_duplicate_merge_plan_with_winner(
                    initial_plan.duplicate_id.clone(),
                    initial_plan.winner.clone(),
                    verified_losers,
                ) {
                    DuplicateGroupEvaluation::Merge(rebuilt) => rebuilt,
                    DuplicateGroupEvaluation::SkippedInsufficientAssets => {
                        skipped_visual_groups += 1;
                        report_entries.push(DuplicateMergeGroupEntry {
                            duplicate_id: initial_plan.duplicate_id.clone(),
                            winner: DuplicateMergeAssetSummary::from_dto(&initial_plan.winner),
                            losers: loser_reports,
                            verdict: DuplicateMergeVerdict::HeldBack,
                            resolution: DuplicateMergeResolution::Pending,
                            absorbed_summary: "보류됨".to_string(),
                            reason: "유효 중복본 부족으로 보류".to_string(),
                            target_file_name: None,
                            renamed_from: None,
                            burst_candidate: false,
                            burst_reason: None,
                            stacked_id: None,
                            stack_dismiss_failed: false,
                            similar_scene_candidate: false,
                            stack_reject_reason: None,
                            partial_stack_hint: None,
                            partial_edit_candidate: false,
                            partial_edit_reason: None,
                            distinct_candidate: false,
                            distinct_reason: None,
                            fingerprint: None,
                        });
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                }
            };

            let albums_to_join = if has_primary_merge {
                match collect_plan_albums_to_join(
                    &immich_target,
                    &plan,
                    has_non_empty_albums,
                    albums_preloaded,
                    &album_map,
                )
                .await
                {
                    Ok(list) => list,
                    Err(err_msg) => {
                        skipped_visual_groups += 1;
                        for l in &mut loser_reports {
                            l.verified = false;
                        }
                        report_entries.push(DuplicateMergeGroupEntry {
                            duplicate_id: plan.duplicate_id.clone(),
                            winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                            losers: loser_reports,
                            verdict: DuplicateMergeVerdict::HeldBack,
                            resolution: DuplicateMergeResolution::Pending,
                            absorbed_summary: "보류됨".to_string(),
                            reason: err_msg.clone(),
                            target_file_name: None,
                            renamed_from: None,
                            burst_candidate: false,
                            burst_reason: None,
                            stacked_id: None,
                            stack_dismiss_failed: false,
                            similar_scene_candidate: false,
                            stack_reject_reason: None,
                            partial_stack_hint: None,
                            partial_edit_candidate: false,
                            partial_edit_reason: None,
                            distinct_candidate: false,
                            distinct_reason: None,
                            fingerprint: None,
                        });
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(plan.winner.original_file_name.clone()),
                                format!("[{}] {}", mode_tag, err_msg),
                            )
                            .await;
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                }
            } else {
                Vec::new()
            };

            let absorbed_summary = if has_primary_merge {
                let primary_summary =
                    build_absorbed_summary(&plan, &albums_to_join, config.enable_immich_db_rename);
                if secondary_verified_count > 0 {
                    format!(
                        "{} · 내부 사본 {}건 병합",
                        primary_summary, secondary_verified_count
                    )
                } else {
                    primary_summary
                }
            } else {
                format!("내부 사본 {}건 병합", secondary_verified_count)
            };
            let verdict = if had_partial_hold {
                DuplicateMergeVerdict::PartialHold
            } else {
                DuplicateMergeVerdict::ReadyToMerge
            };
            let total_verified_count = (if has_primary_merge {
                plan.loser_ids.len()
            } else {
                0
            }) + secondary_verified_count;

            let winner_mb = plan
                .winner
                .exif_info
                .as_ref()
                .and_then(|e| e.file_size_in_byte)
                .unwrap_or(0) as f64
                / (1024.0 * 1024.0);
            let verified_loser_names: Vec<String> = loser_reports
                .iter()
                .filter(|l| l.verified)
                .map(|l| l.asset.original_file_name.clone())
                .collect();
            let remaining_hold_reasons: Vec<String> = loser_reports
                .iter()
                .filter(|l| !l.verified)
                .map(|l| l.reason.clone())
                .collect();

            // Classify remaining held frames once; Dry-Run shows it as a predicted (post-merge)
            // candidate, execution applies it after the verified copies are trashed.
            let mut partial_classification = if had_partial_hold
                && winner_kind == "IMAGE"
                && !remaining_held_losers.is_empty()
            {
                let rem_refs: Vec<&ImmichDuplicateAssetDto> =
                    remaining_held_losers.iter().collect();
                classify_group_stack_candidate(
                    &plan.winner,
                    &rem_refs,
                    &chunk_sigs,
                    &hires_pair_sims,
                )
            } else {
                StackClassification::default()
            };
            let partial_edit_reason_ph = if had_partial_hold && !partial_classification.burst {
                let rem_refs: Vec<&ImmichDuplicateAssetDto> =
                    remaining_held_losers.iter().collect();
                detect_group_partial_edit_reason(
                    &plan.winner,
                    &rem_refs,
                    winner_kind,
                    had_transient_hold,
                    &chunk_sigs,
                    &hires_cache,
                )
            } else {
                None
            };
            let is_partial_edit_ph = partial_edit_reason_ph.is_some();
            if is_partial_edit_ph {
                partial_classification = StackClassification::default();
            }
            let distinct_reason_ph = if had_partial_hold
                && !partial_classification.burst
                && !partial_classification.similar_scene
                && !is_partial_edit_ph
            {
                let rem_refs: Vec<&ImmichDuplicateAssetDto> =
                    remaining_held_losers.iter().collect();
                classify_group_distinct_candidate(
                    &plan.winner,
                    &rem_refs,
                    winner_kind,
                    had_transient_hold,
                    &chunk_sigs,
                    &hires_cache,
                    &hires_pair_sims,
                )
            } else {
                None
            };
            let is_distinct_ph = distinct_reason_ph.is_some();
            if is_distinct_ph {
                partial_classification = StackClassification::default();
            }

            if dry_run {
                merged_groups += 1;
                trashed_assets += total_verified_count as u64;
                let entry_reason = if let Some(ref pe_msg) = partial_edit_reason_ph {
                    format!(
                        "일부 중복본({})은 검증 통과, 나머지 수동 검토 필요: {}",
                        total_verified_count, pe_msg
                    )
                } else if let Some(ref d_msg) = distinct_reason_ph {
                    format!(
                        "일부 중복본({})은 검증 통과, 나머지 해제 후보(다른 사진): {}",
                        total_verified_count, d_msg
                    )
                } else if had_partial_hold {
                    format!(
                        "일부 중복본({})은 검증 통과, 나머지 보류: {}",
                        total_verified_count,
                        remaining_hold_reasons.join(" / ")
                    )
                } else {
                    format!("검증 통과 — {}건 휴지통 이동 예정", total_verified_count)
                };
                report_entries.push(DuplicateMergeGroupEntry {
                    duplicate_id: plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                    losers: loser_reports,
                    verdict,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: absorbed_summary.clone(),
                    reason: entry_reason,
                    target_file_name: if has_primary_merge && config.enable_immich_db_rename {
                        plan.merged_original_file_name.clone()
                    } else {
                        None
                    },
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    partial_edit_candidate: is_partial_edit_ph,
                    partial_edit_reason: partial_edit_reason_ph,
                    distinct_candidate: is_distinct_ph,
                    distinct_reason: distinct_reason_ph,
                    fingerprint: None,
                });
                if let Some(last) = report_entries.last_mut() {
                    partial_classification.apply_to(last);
                }
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                state
                    .emit_progress_throttled(
                        "repair",
                        JobState::Syncing,
                        Some(plan.winner.original_file_name.clone()),
                        || {
                            format!(
                                "[{}] 유지: {} ({:.2} MB) | {} | 휴지통 이동 예정: {}건 ({})",
                                mode_tag,
                                plan.winner.original_file_name,
                                winner_mb,
                                absorbed_summary,
                                total_verified_count,
                                verified_loser_names.join(", ")
                            )
                        },
                    )
                    .await;
                continue;
            }

            let mut applied_new_name: Option<String> = None;
            if has_primary_merge {
                match execute_duplicate_merge_plan_with_updater(
                    &state,
                    &immich_target,
                    &plan,
                    &albums_to_join,
                    mode_tag,
                    JobState::Syncing,
                    filename_updater,
                )
                .await
                {
                    Ok(new_name) => {
                        applied_new_name = new_name;
                    }
                    Err(DuplicateMergeExecutionError::GroupHeld(err)) => {
                        skipped_visual_groups += 1;
                        for l in &mut loser_reports {
                            l.verified = false;
                        }
                        let msg = err.to_string();
                        report_entries.push(DuplicateMergeGroupEntry {
                            duplicate_id: plan.duplicate_id.clone(),
                            winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                            losers: loser_reports,
                            verdict: DuplicateMergeVerdict::HeldBack,
                            resolution: DuplicateMergeResolution::Pending,
                            absorbed_summary,
                            reason: msg.clone(),
                            target_file_name: None,
                            renamed_from: None,
                            burst_candidate: false,
                            burst_reason: None,
                            stacked_id: None,
                            stack_dismiss_failed: false,
                            similar_scene_candidate: false,
                            stack_reject_reason: None,
                            partial_stack_hint: None,
                            partial_edit_candidate: false,
                            partial_edit_reason: None,
                            distinct_candidate: false,
                            distinct_reason: None,
                            fingerprint: None,
                        });
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(plan.winner.original_file_name.clone()),
                                format!(
                                    "[{}] {} ({})",
                                    mode_tag, msg, plan.winner.original_file_name
                                ),
                            )
                            .await;
                        state.processed_files.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                    Err(DuplicateMergeExecutionError::DbInfrastructure(msg)) => {
                        state
                            .record_connection_result("immich_db", false, msg.clone())
                            .await;
                        let cb_err_msg = format!(
                            "비공식 Immich DB 연결 오류로 중복 병합을 즉시 중단했습니다(Circuit-Breaker): {}",
                            msg
                        );
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(plan.winner.original_file_name.clone()),
                                format!("[{}] {}", mode_tag, cb_err_msg),
                            )
                            .await;
                        if !report_entries.is_empty() {
                            persist_duplicate_merge_report(
                                &state,
                                &config,
                                mode_tag,
                                dry_run,
                                report_entries,
                            )
                            .await;
                        }
                        return Err(anyhow!(cb_err_msg));
                    }
                }
            }

            let mut trashed_loser_set: HashSet<String> = HashSet::new();
            let mut actually_trashed_count = 0usize;
            if has_primary_merge {
                actually_trashed_count += plan.loser_ids.len();
                for l in &plan.losers {
                    trashed_loser_set.insert(l.id.clone());
                }
            }
            for sub_plan in &secondary_plans {
                let sub_albums = match collect_plan_albums_to_join(
                    &immich_target,
                    sub_plan,
                    has_non_empty_albums,
                    albums_preloaded,
                    &album_map,
                )
                .await
                {
                    Ok(list) => list,
                    Err(err_msg) => {
                        for l in &mut loser_reports {
                            if sub_plan.loser_ids.contains(&l.asset.id) {
                                l.verified = false;
                                l.reason = err_msg.clone();
                            }
                        }
                        hold_reasons.push(err_msg);
                        continue;
                    }
                };
                // Secondary sub-cluster merges intentionally pass `filename_updater: None` so no
                // silent PostgreSQL rename occurs outside the primary winner report fields.
                match execute_duplicate_merge_plan_with_updater(
                    &state,
                    &immich_target,
                    sub_plan,
                    &sub_albums,
                    mode_tag,
                    JobState::Syncing,
                    None,
                )
                .await
                {
                    Ok(_) => {
                        actually_trashed_count += sub_plan.loser_ids.len();
                        for l in &sub_plan.losers {
                            trashed_loser_set.insert(l.id.clone());
                        }
                    }
                    Err(DuplicateMergeExecutionError::GroupHeld(err)) => {
                        let msg = err.to_string();
                        for l in &mut loser_reports {
                            if sub_plan.loser_ids.contains(&l.asset.id) {
                                l.verified = false;
                                l.reason = msg.clone();
                            }
                        }
                        hold_reasons.push(msg);
                    }
                    Err(DuplicateMergeExecutionError::DbInfrastructure(msg)) => {
                        state
                            .record_connection_result("immich_db", false, msg.clone())
                            .await;
                        let cb_err_msg = format!(
                            "비공식 Immich DB 연결 오류로 중복 병합을 즉시 중단했습니다(Circuit-Breaker): {}",
                            msg
                        );
                        state
                            .emit_error(
                                "repair",
                                JobState::Syncing,
                                Some(sub_plan.winner.original_file_name.clone()),
                                format!("[{}] {}", mode_tag, cb_err_msg),
                            )
                            .await;
                        if !report_entries.is_empty() {
                            persist_duplicate_merge_report(
                                &state,
                                &config,
                                mode_tag,
                                dry_run,
                                report_entries,
                            )
                            .await;
                        }
                        return Err(anyhow!(cb_err_msg));
                    }
                }
            }

            for l in &mut loser_reports {
                if trashed_loser_set.contains(&l.asset.id) {
                    l.trashed = true;
                }
            }
            if actually_trashed_count == 0 {
                skipped_visual_groups += 1;
                for l in &mut loser_reports {
                    l.verified = false;
                }
                let fail_reasons: Vec<String> = loser_reports
                    .iter()
                    .filter(|l| !l.trashed)
                    .map(|l| l.reason.clone())
                    .collect();
                let msg = if fail_reasons.is_empty() {
                    "내부 사본 병합 실패로 보류".to_string()
                } else {
                    fail_reasons.join(" / ")
                };
                report_entries.push(DuplicateMergeGroupEntry {
                    duplicate_id: plan.duplicate_id.clone(),
                    winner: DuplicateMergeAssetSummary::from_dto(&plan.winner),
                    losers: loser_reports,
                    verdict: DuplicateMergeVerdict::HeldBack,
                    resolution: DuplicateMergeResolution::Pending,
                    absorbed_summary: "보류됨".to_string(),
                    reason: msg.clone(),
                    target_file_name: None,
                    renamed_from: None,
                    burst_candidate: false,
                    burst_reason: None,
                    stacked_id: None,
                    stack_dismiss_failed: false,
                    similar_scene_candidate: false,
                    stack_reject_reason: None,
                    partial_stack_hint: None,
                    partial_edit_candidate: false,
                    partial_edit_reason: None,
                    distinct_candidate: false,
                    distinct_reason: None,
                    fingerprint: None,
                });
                state
                    .emit_error(
                        "repair",
                        JobState::Syncing,
                        Some(plan.winner.original_file_name.clone()),
                        format!(
                            "[{}] {} ({})",
                            mode_tag, msg, plan.winner.original_file_name
                        ),
                    )
                    .await;
                state.processed_files.fetch_add(1, Ordering::SeqCst);
                continue;
            }

            merged_groups += 1;
            trashed_assets += actually_trashed_count as u64;
            let effective_partial =
                had_partial_hold || actually_trashed_count < total_verified_count;
            let final_hold_reasons: Vec<String> = loser_reports
                .iter()
                .filter(|l| !l.trashed)
                .map(|l| l.reason.clone())
                .collect();
            let (mut final_classification, final_pe_reason, final_distinct_reason) =
                if effective_partial && actually_trashed_count < total_verified_count {
                    let surviving: Vec<&ImmichDuplicateAssetDto> = all_initial_losers
                        .iter()
                        .filter(|l| !trashed_loser_set.contains(&l.id))
                        .collect();
                    let cls = if winner_kind == "IMAGE" && !surviving.is_empty() {
                        classify_group_stack_candidate(
                            &plan.winner,
                            &surviving,
                            &chunk_sigs,
                            &hires_pair_sims,
                        )
                    } else {
                        StackClassification::default()
                    };
                    let pe = if !cls.burst {
                        detect_group_partial_edit_reason(
                            &plan.winner,
                            &surviving,
                            winner_kind,
                            had_transient_hold,
                            &chunk_sigs,
                            &hires_cache,
                        )
                    } else {
                        None
                    };
                    let dist = if !cls.burst && !cls.similar_scene && pe.is_none() {
                        classify_group_distinct_candidate(
                            &plan.winner,
                            &surviving,
                            winner_kind,
                            had_transient_hold,
                            &chunk_sigs,
                            &hires_cache,
                            &hires_pair_sims,
                        )
                    } else {
                        None
                    };
                    (cls, pe, dist)
                } else {
                    (
                        partial_classification,
                        partial_edit_reason_ph,
                        distinct_reason_ph,
                    )
                };
            let is_final_partial_edit = final_pe_reason.is_some();
            if is_final_partial_edit {
                final_classification = StackClassification::default();
            }
            let is_final_distinct = final_distinct_reason.is_some();
            if is_final_distinct {
                final_classification = StackClassification::default();
            }
            let done_reason = if let Some(ref pe_msg) = final_pe_reason {
                format!(
                    "검증 통과 {}건 휴지통 이동 완료 (잔여 수동 검토 필요: {})",
                    actually_trashed_count, pe_msg
                )
            } else if let Some(ref d_msg) = final_distinct_reason {
                format!(
                    "검증 통과 {}건 휴지통 이동 완료 (잔여 해제 후보: {})",
                    actually_trashed_count, d_msg
                )
            } else if effective_partial {
                format!(
                    "검증 통과 {}건 휴지통 이동 완료 (잔여 보류 항목 검토 필요: {})",
                    actually_trashed_count,
                    final_hold_reasons.join(" / ")
                )
            } else {
                format!("중복 {}건 휴지통 이동 완료", actually_trashed_count)
            };
            let final_verdict = if effective_partial {
                DuplicateMergeVerdict::PartialHold
            } else {
                DuplicateMergeVerdict::ReadyToMerge
            };
            let entry_resolution = if effective_partial {
                DuplicateMergeResolution::PartiallyMerged
            } else {
                DuplicateMergeResolution::Merged
            };
            let mut winner_summary = DuplicateMergeAssetSummary::from_dto(&plan.winner);
            let (target_file_name, renamed_from) = if let Some(ref new_name) = applied_new_name {
                let old_name = winner_summary.original_file_name.clone();
                winner_summary.original_file_name = new_name.clone();
                (Some(new_name.clone()), Some(old_name))
            } else {
                (None, None)
            };
            let winner_display_name = winner_summary.original_file_name.clone();
            let mut done_entry = DuplicateMergeGroupEntry {
                duplicate_id: plan.duplicate_id.clone(),
                winner: winner_summary,
                losers: loser_reports,
                verdict: final_verdict,
                resolution: entry_resolution,
                absorbed_summary: absorbed_summary.clone(),
                reason: done_reason,
                target_file_name,
                renamed_from,
                burst_candidate: false,
                burst_reason: None,
                stacked_id: None,
                stack_dismiss_failed: false,
                similar_scene_candidate: false,
                stack_reject_reason: None,
                partial_stack_hint: None,
                partial_edit_candidate: is_final_partial_edit,
                partial_edit_reason: final_pe_reason,
                distinct_candidate: is_final_distinct,
                distinct_reason: final_distinct_reason,
                fingerprint: None,
            };
            final_classification.apply_to(&mut done_entry);
            report_entries.push(done_entry);
            state.processed_files.fetch_add(1, Ordering::SeqCst);
            state
                .emit_progress_throttled(
                    "repair",
                    JobState::Syncing,
                    Some(winner_display_name.clone()),
                    || {
                        format!(
                            "[{}] 병합 완료: {} ({:.2} MB) 유지 | {} | 중복 {}건 휴지통 이동",
                            mode_tag,
                            winner_display_name,
                            winner_mb,
                            absorbed_summary,
                            actually_trashed_count
                        )
                    },
                )
                .await;
        }
    }

    let stopped_early = state.is_stopping();
    let processed_count = report_entries.len() as u64;
    let burst_candidate_groups = report_entries.iter().filter(|e| e.burst_candidate).count() as u64;
    let similar_scene_groups = report_entries
        .iter()
        .filter(|e| e.similar_scene_candidate)
        .count() as u64;
    let distinct_candidate_groups = report_entries
        .iter()
        .filter(|e| e.distinct_candidate)
        .count() as u64;
    let partial_edit_groups = report_entries
        .iter()
        .filter(|e| e.partial_edit_candidate)
        .count() as u64;
    let partial_stack_possible_groups = report_entries
        .iter()
        .filter(|e| e.partial_stack_hint.is_some() && !e.is_classified_special())
        .count() as u64;
    // Special classifications (stack candidates, distinct candidates, partial edits) are reported
    // separately from uncategorized protective-guard holds.
    let (special_held_groups, special_held_losers) = report_entries
        .iter()
        .filter(|e| e.is_classified_special() && e.verdict == DuplicateMergeVerdict::HeldBack)
        .fold((0u64, 0u64), |(g, l), e| (g + 1, l + e.losers.len() as u64));
    let skipped_visual_groups = skipped_visual_groups.saturating_sub(special_held_groups);
    let skipped_visual_losers = skipped_visual_losers.saturating_sub(special_held_losers);

    // Do not overwrite an existing completed Dry-Run report if stopped early during Dry-Run.
    let should_persist_report = !stopped_early || (!dry_run && !report_entries.is_empty());
    if should_persist_report {
        persist_duplicate_merge_report(&state, &config, mode_tag, dry_run, report_entries).await;
    }

    let mut burst_suffix = String::new();
    if partial_edit_groups > 0 {
        burst_suffix.push_str(&format!(" · 부분 편집 의심 {}그룹", partial_edit_groups));
    }
    if distinct_candidate_groups > 0 {
        burst_suffix.push_str(&format!(
            " · 다른 사진(해제 후보) {}그룹",
            distinct_candidate_groups
        ));
    }
    if burst_candidate_groups > 0 {
        burst_suffix.push_str(&format!(" · 연사 후보 {}그룹", burst_candidate_groups));
    }
    if similar_scene_groups > 0 {
        burst_suffix.push_str(&format!(" · 유사 장면 후보 {}그룹", similar_scene_groups));
    }
    if partial_stack_possible_groups > 0 {
        burst_suffix.push_str(&format!(
            " · 부분 스택 가능 {}그룹(진단)",
            partial_stack_possible_groups
        ));
    }

    let finish_msg = if stopped_early {
        format!(
            "[{}] 안전 일시정지되었습니다 (처리 {}/{}그룹 · 병합 {}그룹 · 중복 {}건 {} · 보류 {}그룹{})",
            mode_tag,
            processed_count,
            total_plans,
            merged_groups,
            trashed_assets,
            if dry_run {
                "휴지통 이동 예정"
            } else {
                "휴지통 이동됨"
            },
            skipped_visual_groups,
            burst_suffix
        )
    } else {
        format!(
            "[{}] 완료 — 병합 {}그룹 (중복 자산 {}건 {}) · 보호 가드 보류 {}그룹 ({}건){} · 상세 비교는 [비교 리포트 열기]에서 확인",
            mode_tag,
            merged_groups,
            trashed_assets,
            if dry_run {
                "휴지통 이동 예정"
            } else {
                "휴지통 이동됨"
            },
            skipped_visual_groups,
            skipped_visual_losers,
            burst_suffix
        )
    };

    if finish_job_on_return {
        state.finish_job("repair", finish_msg).await;
    }

    Ok(merged_groups)
}

fn normalize_immich_url_key(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

#[derive(Clone, Copy)]
enum BulkStackTier {
    Burst,
    SimilarScene,
}

impl BulkStackTier {
    fn label(self) -> &'static str {
        match self {
            BulkStackTier::Burst => "연사 후보 일괄 스택",
            BulkStackTier::SimilarScene => "유사 장면 일괄 스택",
        }
    }

    fn dry_run_label(self) -> &'static str {
        match self {
            BulkStackTier::Burst => "연사 후보 분석",
            BulkStackTier::SimilarScene => "유사 장면 분석",
        }
    }

    fn kind_noun(self) -> &'static str {
        match self {
            BulkStackTier::Burst => "연사 후보",
            BulkStackTier::SimilarScene => "유사 장면 후보",
        }
    }

    fn pending_count(self, summary: &DuplicateMergeSummary) -> u64 {
        match self {
            BulkStackTier::Burst => summary.pending_burst_groups,
            BulkStackTier::SimilarScene => summary.pending_similar_scene_groups,
        }
    }

    fn matches_entry(self, entry: &DuplicateMergeGroupEntry) -> bool {
        match self {
            BulkStackTier::Burst => entry.burst_candidate,
            BulkStackTier::SimilarScene => entry.similar_scene_candidate,
        }
    }
}

/// Scans for or reuses the duplicate-merge comparison report and stacks ONLY groups verified
/// as continuous-shooting burst sequences (`burst_candidate == true`), dismissing each stacked
/// group's duplicate record in Immich.
pub async fn run_stack_immich_bursts_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    run_stack_immich_candidates_with_limit(state, config, BulkStackTier::Burst, dry_run, limit)
        .await
}

/// Scans for or reuses the duplicate-merge comparison report and stacks ONLY groups verified
/// as same-scene natural-photo retakes/derivatives (`similar_scene_candidate == true`),
/// dismissing each stacked group's duplicate record in Immich.
pub async fn run_stack_immich_similar_scenes_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    run_stack_immich_candidates_with_limit(
        state,
        config,
        BulkStackTier::SimilarScene,
        dry_run,
        limit,
    )
    .await
}

async fn run_stack_immich_candidates_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    tier: BulkStackTier,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;
    let job_label = tier.label();
    let dry_label = tier.dry_run_label();
    let noun = tier.kind_noun();

    let mut report_opt: Option<DuplicateMergeReport> = if !dry_run {
        let in_mem = state.duplicate_merge_report.read().await.clone();
        let candidate =
            in_mem.or_else(|| load_duplicate_merge_report(&config.duplicate_merge_report_path()));
        candidate.filter(|r| {
            r.policy_version == DUPLICATE_MERGE_POLICY_VERSION
                && normalize_immich_url_key(&r.immich_url)
                    == normalize_immich_url_key(&config.immich_url)
                && tier.pending_count(&r.summary) > 0
        })
    } else {
        None
    };

    if report_opt.is_none() {
        run_merge_immich_duplicates_core(
            state.clone(),
            config.clone(),
            Arc::clone(&immich_target),
            true,
            limit,
            None,
            false,
        )
        .await?;
        if state.is_stopping() {
            state
                .finish_job(
                    "repair",
                    format!("[{}] 안전 일시정지되었습니다.", dry_label),
                )
                .await;
            return Ok(0);
        }
        report_opt = state.duplicate_merge_report.read().await.clone();
    }

    let mut report = report_opt.unwrap_or_else(|| DuplicateMergeReport {
        generated_at: chrono::Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        dry_run,
        policy_version: DUPLICATE_MERGE_POLICY_VERSION,
        summary: DuplicateMergeSummary::default(),
        entries: Vec::new(),
    });

    if dry_run {
        let candidate_count = tier.pending_count(&report.summary);
        state
            .finish_job(
                "repair",
                format!(
                    "[{} Dry-Run] 완료 — {} {}그룹 발견 (전체 분석 {}그룹)",
                    dry_label, noun, candidate_count, report.summary.total_groups
                ),
            )
            .await;
        return Ok(candidate_count);
    }

    let mut target_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            // Predicted partial-hold candidates must be merged first before bulk stacking.
            tier.matches_entry(e)
                && !e.partial_edit_candidate
                && !e.awaits_merge_before_stack()
                && matches!(
                    e.resolution,
                    DuplicateMergeResolution::Pending | DuplicateMergeResolution::PartiallyMerged
                )
        })
        .map(|(idx, _)| idx)
        .collect();

    if target_indices.is_empty() {
        state
            .finish_job(
                "repair",
                format!("[{}] 처리할 대기 중인 {} 그룹이 없습니다.", job_label, noun),
            )
            .await;
        return Ok(0);
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        target_indices.truncate(n as usize);
    }

    let total_targets = target_indices.len() as u64;
    let live_groups = immich_target.get_duplicates().await?;
    let live_by_id: HashMap<String, ImmichDuplicateGroupDto> = live_groups
        .into_iter()
        .map(|g| (g.duplicate_id.trim().to_string(), g))
        .collect();

    state
        .begin_phase("repair", JobState::Syncing, total_targets)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[{}] {} {}그룹에 대해 Immich 스택 묶기 및 중복 해제를 시작합니다.",
                job_label, noun, total_targets
            ),
        )
        .await;

    let mut stacked_count = 0u64;
    let mut skipped_count = 0u64;
    let mut failed_count = 0u64;

    for idx in target_indices {
        if state.is_stopping() {
            break;
        }

        let (dup_id, winner_id, winner_name, expected_pending_losers) = {
            let e = &report.entries[idx];
            let pending_losers: Vec<String> = e
                .losers
                .iter()
                .filter(|l| !l.trashed)
                .map(|l| l.asset.id.clone())
                .collect();
            (
                e.duplicate_id.trim().to_string(),
                e.winner.id.clone(),
                e.winner.original_file_name.clone(),
                pending_losers,
            )
        };

        let Some(live_group) = live_by_id.get(&dup_id) else {
            skipped_count += 1;
            {
                let entry = &mut report.entries[idx];
                // Keep classification flags intact and mark Dismissed so already-resolved groups
                // never leak back into the uncategorized `보류 · 검토 필요` bucket/tab.
                entry.resolution = DuplicateMergeResolution::Dismissed;
                entry.stack_dismiss_failed = false;
                entry.fingerprint = None;
                entry.reason = "Immich에서 이미 처리·해제된 그룹 (건너뜀)".to_string();
            }
            state
                .emit_event(
                    "repair",
                    JobState::Syncing,
                    Some(winner_name.clone()),
                    format!(
                        "[{}] Immich에서 이미 처리·해제된 그룹 건너뜀 ({})",
                        job_label, dup_id
                    ),
                )
                .await;
            state.processed_files.fetch_add(1, Ordering::SeqCst);
            continue;
        };

        match stack_verified_duplicate_group(
            &immich_target,
            live_group,
            Some(&winner_id),
            Some(&expected_pending_losers),
        )
        .await
        {
            Ok((created, dismiss_warn)) => {
                stacked_count += 1;
                if let Some(ref warn_msg) = dismiss_warn {
                    state
                        .emit_warn(
                            "repair",
                            JobState::Syncing,
                            Some(winner_name.clone()),
                            format!("[{}] {}", job_label, warn_msg),
                        )
                        .await;
                }
                let entry = &mut report.entries[idx];
                entry.resolution = DuplicateMergeResolution::Stacked;
                entry.stacked_id = Some(created.id.clone());
                if entry.renamed_from.is_none() {
                    entry.target_file_name = None;
                }
                entry.stack_dismiss_failed = dismiss_warn.is_some();
                entry.reason = dismiss_warn
                    .unwrap_or_else(|| "Immich 스택 생성 및 중복 해제 완료".to_string());

                let asset_count = 1 + expected_pending_losers.len();
                state
                    .emit_progress_throttled(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        || {
                            format!(
                                "[{}] 스택 묶음 완료: {} ({}장, stack={})",
                                job_label, winner_name, asset_count, created.id
                            )
                        },
                    )
                    .await;
            }
            Err(err) => {
                failed_count += 1;
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        format!(
                            "[{}] 안전 검증 실패로 건너뜀 ({}): {}",
                            job_label, dup_id, err
                        ),
                    )
                    .await;
            }
        }

        state.processed_files.fetch_add(1, Ordering::SeqCst);
    }

    report.recompute_summary();
    if let Err(err) = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &report) {
        state
            .emit_warn(
                "repair",
                JobState::Syncing,
                None,
                format!("[{}] 리포트 디스크 저장 경고: {}", job_label, err),
            )
            .await;
    }
    *state.duplicate_merge_report.write().await = Some(report);

    let finish_msg = if state.is_stopping() {
        format!(
            "[{}] 안전 일시정지되었습니다 (스택 완료 {}그룹 · 건너뜀 {}그룹 · 실패 {}그룹)",
            job_label, stacked_count, skipped_count, failed_count
        )
    } else {
        format!(
            "[{}] 완료 — 스택 묶음 {}그룹 (건너뜀 {}그룹 · 보류/실패 {}그룹)",
            job_label, stacked_count, skipped_count, failed_count
        )
    };
    state.finish_job("repair", finish_msg).await;

    Ok(stacked_count)
}

/// Scans for or reuses the duplicate-merge comparison report and non-destructively dismisses ONLY
/// groups verified as provably distinct images (`distinct_candidate == true`, never partial edits
/// or merge-pending `PartialHold` groups).
pub async fn run_dismiss_immich_distinct_with_limit(
    state: Arc<AppState>,
    config: AppConfig,
    dry_run: bool,
    limit: Option<u64>,
) -> Result<u64> {
    let immich_target = build_merge_immich_target(&state, &config)?;

    let mut report_opt: Option<DuplicateMergeReport> = if !dry_run {
        let in_mem = state.duplicate_merge_report.read().await.clone();
        let candidate =
            in_mem.or_else(|| load_duplicate_merge_report(&config.duplicate_merge_report_path()));
        candidate.filter(|r| {
            r.policy_version == DUPLICATE_MERGE_POLICY_VERSION
                && normalize_immich_url_key(&r.immich_url)
                    == normalize_immich_url_key(&config.immich_url)
                && r.summary.pending_distinct_groups > 0
        })
    } else {
        None
    };

    if report_opt.is_none() {
        run_merge_immich_duplicates_core(
            state.clone(),
            config.clone(),
            Arc::clone(&immich_target),
            true,
            limit,
            None,
            false,
        )
        .await?;
        if state.is_stopping() {
            state
                .finish_job("repair", "[다른 사진 분석] 안전 일시정지되었습니다.")
                .await;
            return Ok(0);
        }
        report_opt = state.duplicate_merge_report.read().await.clone();
    }

    let mut report = report_opt.unwrap_or_else(|| DuplicateMergeReport {
        generated_at: chrono::Utc::now().to_rfc3339(),
        immich_url: config.immich_url.clone(),
        dry_run,
        policy_version: DUPLICATE_MERGE_POLICY_VERSION,
        summary: DuplicateMergeSummary::default(),
        entries: Vec::new(),
    });

    if dry_run {
        let count = report.summary.pending_distinct_groups;
        state
            .finish_job(
                "repair",
                format!(
                    "[다른 사진 분석 Dry-Run] 완료 — 해제 후보 {}그룹 발견 (전체 분석 {}그룹)",
                    count, report.summary.total_groups
                ),
            )
            .await;
        return Ok(count);
    }

    let mut target_indices: Vec<usize> = report
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.distinct_candidate
                && !e.partial_edit_candidate
                && !e.awaits_merge_before_stack()
                && matches!(
                    e.resolution,
                    DuplicateMergeResolution::Pending | DuplicateMergeResolution::PartiallyMerged
                )
        })
        .map(|(idx, _)| idx)
        .collect();

    if target_indices.is_empty() {
        state
            .finish_job(
                "repair",
                "[다른 사진 일괄 중복 해제] 처리할 대기 중인 해제 후보 그룹이 없습니다.",
            )
            .await;
        return Ok(0);
    }

    if let Some(n) = limit.filter(|&n| n > 0) {
        target_indices.truncate(n as usize);
    }

    let total_targets = target_indices.len() as u64;
    let live_groups = immich_target.get_duplicates().await?;
    let live_by_id: HashMap<String, ImmichDuplicateGroupDto> = live_groups
        .into_iter()
        .map(|g| (g.duplicate_id.trim().to_string(), g))
        .collect();

    state
        .begin_phase("repair", JobState::Syncing, total_targets)
        .await;
    state
        .emit_event(
            "repair",
            JobState::Syncing,
            None,
            format!(
                "[다른 사진 일괄 중복 해제] 해제 후보 {}그룹에 대해 Immich 중복 해제를 시작합니다 (파일 삭제 없음).",
                total_targets
            ),
        )
        .await;

    let mut dismissed_count = 0u64;
    let mut skipped_count = 0u64;
    let mut failed_count = 0u64;

    for idx in target_indices {
        if state.is_stopping() {
            break;
        }

        let (dup_id, winner_id, winner_name, expected_pending_losers) = {
            let e = &report.entries[idx];
            let pending_losers: Vec<String> = e
                .losers
                .iter()
                .filter(|l| !l.trashed)
                .map(|l| l.asset.id.clone())
                .collect();
            (
                e.duplicate_id.trim().to_string(),
                e.winner.id.clone(),
                e.winner.original_file_name.clone(),
                pending_losers,
            )
        };

        let Some(live_group) = live_by_id.get(&dup_id) else {
            skipped_count += 1;
            {
                let entry = &mut report.entries[idx];
                // Keep classification flags intact and mark Dismissed so already-resolved groups
                // never leak back into the uncategorized `보류 · 검토 필요` bucket/tab.
                entry.resolution = DuplicateMergeResolution::Dismissed;
                entry.stack_dismiss_failed = false;
                entry.fingerprint = None;
                entry.reason = "Immich에서 이미 처리·해제된 그룹 (건너뜀)".to_string();
            }
            state
                .emit_event(
                    "repair",
                    JobState::Syncing,
                    Some(winner_name.clone()),
                    format!(
                        "[다른 사진 일괄 중복 해제] Immich에서 이미 처리·해제된 그룹 건너뜀 ({})",
                        dup_id
                    ),
                )
                .await;
            state.processed_files.fetch_add(1, Ordering::SeqCst);
            continue;
        };

        match dismiss_verified_duplicate_group(
            &immich_target,
            live_group,
            Some(&winner_id),
            Some(&expected_pending_losers),
        )
        .await
        {
            Ok(()) => {
                dismissed_count += 1;
                let entry = &mut report.entries[idx];
                entry.resolution = DuplicateMergeResolution::Dismissed;
                entry.stack_dismiss_failed = false;
                entry.reason = "다른 사진으로 판별되어 Immich 중복 해제 완료".to_string();
                state
                    .emit_progress_throttled(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        || format!("[다른 사진 일괄 중복 해제] 중복 해제 완료: {}", winner_name),
                    )
                    .await;
            }
            Err(err) => {
                failed_count += 1;
                state
                    .emit_warn(
                        "repair",
                        JobState::Syncing,
                        Some(winner_name.clone()),
                        format!(
                            "[다른 사진 일괄 중복 해제] 안전 검증 실패로 건너뜀 ({}): {}",
                            dup_id, err
                        ),
                    )
                    .await;
            }
        }

        state.processed_files.fetch_add(1, Ordering::SeqCst);
    }

    report.recompute_summary();
    if let Err(err) = save_duplicate_merge_report(&config.duplicate_merge_report_path(), &report) {
        state
            .emit_warn(
                "repair",
                JobState::Syncing,
                None,
                format!(
                    "[다른 사진 일괄 중복 해제] 리포트 디스크 저장 경고: {}",
                    err
                ),
            )
            .await;
    }
    *state.duplicate_merge_report.write().await = Some(report);

    let finish_msg = if state.is_stopping() {
        format!(
            "[다른 사진 일괄 중복 해제] 안전 일시정지되었습니다 (해제 완료 {}그룹 · 건너뜀 {}그룹 · 실패 {}그룹)",
            dismissed_count, skipped_count, failed_count
        )
    } else {
        format!(
            "[다른 사진 일괄 중복 해제] 완료 — 중복 해제 {}그룹 (건너뜀 {}그룹 · 보류/실패 {}그룹)",
            dismissed_count, skipped_count, failed_count
        )
    };
    state.finish_job("repair", finish_msg).await;

    Ok(dismissed_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::CheckpointDB;

    #[tokio::test]
    async fn test_merge_immich_duplicates_requires_configured_immich() {
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            immich_url: String::new(),
            immich_api_key: String::new(),
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let res = run_merge_immich_duplicates(state, cfg, true).await;
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Immich 서버 URL 또는 API Key가 설정되지 않았습니다"));
    }

    #[tokio::test]
    async fn test_burst_classification_and_bulk_stack_pipeline() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_pattern(w: u32, h: u32) -> RgbImage {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let r = ((x * 7 + y * 3) % 256) as u8;
                    let g = ((x * 3 + y * 11) % 256) as u8;
                    let b = (((x ^ y) * 13) % 256) as u8;
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        }

        fn shift_x(img: &RgbImage, dx: u32) -> RgbImage {
            let (w, h) = img.dimensions();
            let mut out = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    out.put_pixel(x, y, *img.get_pixel((x + dx) % w, y));
                }
            }
            out
        }

        let base = make_pattern(160, 120);
        let shifted = shift_x(&base, 3);
        let mut inverted = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels() {
            inverted.put_pixel(x, y, Rgb([255 - p[0], 255 - p[1], 255 - p[2]]));
        }

        let png_base = encode_png(&base);
        let png_shifted = encode_png(&shifted);
        let png_inverted = encode_png(&inverted);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("burst_pipe.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let duplicates_payload = json!([
            {
                "duplicateId": "dup-burst",
                "assets": [
                    {
                        "id": "b-loser",
                        "originalFileName": "IMG_6369.HEIC",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2000000,
                            "dateTimeOriginal": "2025-05-01T10:00:00Z"
                        }
                    },
                    {
                        "id": "b-winner",
                        "originalFileName": "IMG_6370.DNG",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 15000000,
                            "dateTimeOriginal": "2025-05-01T10:00:02Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-exact",
                "assets": [
                    {
                        "id": "e-winner",
                        "originalFileName": "photo_orig.png",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 5000000,
                            "dateTimeOriginal": "2025-05-02T12:00:00Z"
                        }
                    },
                    {
                        "id": "e-loser",
                        "originalFileName": "photo_orig (1).jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2000000,
                            "dateTimeOriginal": "2025-05-02T12:00:00Z"
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-unrelated",
                "assets": [
                    {
                        "id": "u-winner",
                        "originalFileName": "scene_a.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 3000000,
                            "dateTimeOriginal": "2025-05-03T12:00:00Z"
                        }
                    },
                    {
                        "id": "u-loser",
                        "originalFileName": "scene_b.jpg",
                        "type": "IMAGE",
                        "exifInfo": {
                            "make": "Apple",
                            "exifImageWidth": 4000,
                            "exifImageHeight": 3000,
                            "fileSizeInByte": 2500000,
                            "dateTimeOriginal": "2025-05-03T12:00:02Z"
                        }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(duplicates_payload))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        for (id, bytes) in [
            ("b-winner", &png_base),
            ("b-loser", &png_shifted),
            ("e-winner", &png_base),
            ("e-loser", &png_base),
            ("u-winner", &png_base),
            ("u-loser", &png_inverted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(bytes.clone()),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-run duplicate analysis classifies only dup-burst as burst_candidate
        let dry_merged = run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        assert_eq!(dry_merged, 1);

        {
            let report = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(report.summary.total_groups, 3);
            assert_eq!(report.summary.burst_candidate_groups, 1);
            assert_eq!(report.summary.pending_burst_groups, 1);

            let burst_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-burst")
                .unwrap();
            assert_eq!(burst_e.verdict, DuplicateMergeVerdict::HeldBack);
            assert!(burst_e.burst_candidate);
            assert!(burst_e.burst_reason.is_some());

            let exact_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-exact")
                .unwrap();
            assert_eq!(exact_e.verdict, DuplicateMergeVerdict::ReadyToMerge);
            assert!(!exact_e.burst_candidate);

            let unrel_e = report
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-unrelated")
                .unwrap();
            assert_eq!(unrel_e.verdict, DuplicateMergeVerdict::HeldBack);
            assert!(!unrel_e.burst_candidate);
        }

        // 2. Bulk burst stack stacks ONLY dup-burst and dismisses only dup-burst
        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(body_json(json!({
                "assetIds": ["b-winner", "b-loser"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-burst-1",
                "primaryAssetId": "b-winner"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-burst"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let stacked = run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, None)
            .await
            .unwrap();
        assert_eq!(stacked, 1);

        let updated = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(updated.summary.stacked_groups, 1);
        assert_eq!(updated.summary.pending_burst_groups, 0);
        let burst_e = updated
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        assert_eq!(burst_e.resolution, DuplicateMergeResolution::Stacked);
        assert_eq!(burst_e.stacked_id.as_deref(), Some("stack-burst-1"));
    }

    #[tokio::test]
    async fn test_execution_reuses_unchanged_dry_run_holds_and_reverifies_changed_groups() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }
        let mut base = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels_mut() {
            *p = Rgb([
                ((x * 7 + y * 3) % 256) as u8,
                ((x * 3 + y * 11) % 256) as u8,
                (((x ^ y) * 13) % 256) as u8,
            ]);
        }
        let mut shifted = RgbImage::new(160, 120);
        let mut inverted = RgbImage::new(160, 120);
        for (x, y, p) in base.enumerate_pixels() {
            shifted.put_pixel(x, y, *base.get_pixel((x + 3) % 160, y));
            inverted.put_pixel(x, y, Rgb([255 - p[0], 255 - p[1], 255 - p[2]]));
        }

        let asset = |id: &str, name: &str, size: i64, ts: &str, checksum: &str| {
            json!({
                "id": id,
                "originalFileName": name,
                "type": "IMAGE",
                "checksum": checksum,
                "exifInfo": {
                    "make": "Apple",
                    "exifImageWidth": 4000,
                    "exifImageHeight": 3000,
                    "fileSizeInByte": size,
                    "dateTimeOriginal": ts
                }
            })
        };
        let payload = |u_loser_checksum: &str| {
            json!([
                {
                    "duplicateId": "dup-burst",
                    "assets": [
                        asset("b-loser", "IMG_6369.HEIC", 2_000_000, "2025-05-01T10:00:00Z", "c1"),
                        asset("b-winner", "IMG_6370.DNG", 15_000_000, "2025-05-01T10:00:02Z", "c2")
                    ]
                },
                {
                    "duplicateId": "dup-unrelated",
                    "assets": [
                        asset("u-winner", "scene_a.jpg", 3_000_000, "2025-05-03T12:00:00Z", "c3"),
                        asset("u-loser", "scene_b.jpg", 2_500_000, "2025-05-03T12:00:02Z", u_loser_checksum)
                    ]
                }
            ])
        };

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("reuse.db").to_str().unwrap().to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        async fn mount_base(server: &MockServer, dups: serde_json::Value) {
            Mock::given(method("GET"))
                .and(path("/api/duplicates"))
                .respond_with(ResponseTemplate::new(200).set_body_json(dups))
                .mount(server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/albums"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
                .mount(server)
                .await;
        }

        mount_base(&server, payload("c4")).await;
        for (id, img) in [
            ("b-winner", &base),
            ("b-loser", &shifted),
            ("u-winner", &base),
            ("u-loser", &inverted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(encode_png(img)),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-run: both groups are deterministic holds and get fingerprints.
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        let dry = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(dry.policy_version, DUPLICATE_MERGE_POLICY_VERSION);
        let dry_burst = dry
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap()
            .clone();
        let dry_unrel = dry
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap()
            .clone();
        assert!(dry_burst.burst_candidate && dry_burst.fingerprint.is_some());
        assert!(!dry_unrel.is_stack_candidate());
        assert!(
            dry_unrel.stack_reject_reason.is_some(),
            "held image group must record why it is not a stack candidate"
        );
        assert!(dry_unrel.fingerprint.is_some());

        // 2. Execute with thumbnails unavailable: unchanged groups are carried over verbatim
        //    (re-verification would have produced a thumbnail fail-closed hold instead).
        server.reset().await;
        mount_base(&server, payload("c4")).await;
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        let exec = state.duplicate_merge_report.read().await.clone().unwrap();
        let ex_burst = exec
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        let ex_unrel = exec
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap();
        assert!(ex_burst.burst_candidate);
        assert_eq!(ex_burst.burst_reason, dry_burst.burst_reason);
        assert_eq!(ex_unrel.reason, dry_unrel.reason);
        assert_eq!(exec.summary.burst_candidate_groups, 1);
        assert_eq!(exec.summary.held_back_groups, 1);

        // 3. A changed asset checksum invalidates the fingerprint and forces re-verification.
        server.reset().await;
        mount_base(&server, payload("c4-edited")).await;
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        let exec2 = state.duplicate_merge_report.read().await.clone().unwrap();
        let ex2_unrel = exec2
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-unrelated")
            .unwrap();
        assert!(
            ex2_unrel.reason.contains("Winner 썸네일"),
            "changed group must be re-verified: {}",
            ex2_unrel.reason
        );
        assert!(
            ex2_unrel.fingerprint.is_none(),
            "transient thumbnail holds are never reusable"
        );
        let ex2_burst = exec2
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-burst")
            .unwrap();
        assert!(
            ex2_burst.burst_candidate,
            "unchanged group stays carried over"
        );
    }

    #[tokio::test]
    async fn test_hires_preview_fetched_once_per_asset_for_multi_loser_group() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mut img = RgbImage::new(160, 120);
        for (x, y, p) in img.enumerate_pixels_mut() {
            *p = Rgb([
                ((x * 7 + y * 3) % 256) as u8,
                ((x * 3 + y * 11) % 256) as u8,
                (((x ^ y) * 13) % 256) as u8,
            ]);
        }
        let mut png = Vec::new();
        img.write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("hires_once.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let asset = |id: &str, name: &str, size: i64| {
            json!({
                "id": id,
                "originalFileName": name,
                "type": "IMAGE",
                "exifInfo": {
                    "make": "Apple",
                    "exifImageWidth": 4000,
                    "exifImageHeight": 3000,
                    "fileSizeInByte": size,
                    "dateTimeOriginal": "2025-06-01T09:00:00Z"
                }
            })
        };
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-multi",
                "assets": [
                    asset("m-winner", "holiday.jpg", 9_000_000),
                    asset("m-loser1", "holiday_copy.jpg", 2_000_000),
                    asset("m-loser2", "holiday_export.jpg", 1_500_000)
                ]
            }])))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for id in ["m-winner", "m-loser1", "m-loser2"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "thumbnail"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png.clone()),
                )
                .mount(&server)
                .await;
            // Previously the winner preview was downloaded once per loser (2x here).
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "preview"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png.clone()),
                )
                .expect(1)
                .mount(&server)
                .await;
        }

        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        let report = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(report.summary.ready_groups, 1);
        assert!(report.entries[0].losers.iter().all(|l| l.verified));
        server.verify().await;
    }

    #[tokio::test]
    async fn test_hires_transient_error_never_stacks_thumbnail_identical_copies() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        let mut base = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                base.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 7 + y * 3) % 256) as u8,
                        ((x * 3 + y * 11) % 256) as u8,
                        (((x ^ y) * 13) % 256) as u8,
                    ]),
                );
            }
        }
        let png_base = encode_png(&base);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("hires_fail.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-hires-500",
                "assets": [
                    {
                        "id": "w1",
                        "originalFileName": "IMG_6369.HEIC",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 5000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "l1",
                        "originalFileName": "IMG_6370.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            }])))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        // 250px thumbnails succeed (identical -> passes 1st-pass verify_visual_duplicate_pair)
        for id in ["w1", "l1"] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "thumbnail"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(png_base.clone()),
                )
                .mount(&server)
                .await;
            // 2nd-pass preview fails with 500 -> TransientError
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .and(query_param("size", "preview"))
                .respond_with(ResponseTemplate::new(500).set_body_string("preview error"))
                .mount(&server)
                .await;
        }

        run_merge_immich_duplicates(state.clone(), cfg, true)
            .await
            .unwrap();
        let report = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(report.summary.total_groups, 1);
        assert_eq!(report.summary.burst_candidate_groups, 0);
        assert!(!report.entries[0].burst_candidate);
        // Stack classification falls back to thumbnails on transient preview errors (stacking is
        // reversible), but thumbnail-identical frames are still rejected as copies, not bursts.
        assert!(report.entries[0]
            .stack_reject_reason
            .as_deref()
            .is_some_and(|r| r.contains("동일 사본")));
        assert!(
            report.entries[0].fingerprint.is_none(),
            "transient holds are never reusable"
        );
    }

    #[tokio::test]
    async fn test_partial_hold_to_partially_merged_burst_lifecycle_and_limit_cache_reuse() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        let mut base = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                base.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 7 + y * 3) % 256) as u8,
                        ((x * 3 + y * 11) % 256) as u8,
                        (((x ^ y) * 13) % 256) as u8,
                    ]),
                );
            }
        }
        let mut shifted = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                shifted.put_pixel(x, y, *base.get_pixel((x + 3) % 160, y));
            }
        }
        let png_base = encode_png(&base);
        let png_shifted = encode_png(&shifted);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("partial_burst.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        // Group 1: Winner + Exact copy + Burst frame -> PartialHold on Dry-Run, PartiallyMerged on Execute
        // Group 2: Pure burst group (testing --limit 1 preservation + stale live_by_id cleanup)
        let dup_payload = json!([
            {
                "duplicateId": "dup-partial",
                "assets": [
                    {
                        "id": "p-win",
                        "originalFileName": "IMG_5000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-exact",
                        "originalFileName": "IMG_5000.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-burst",
                        "originalFileName": "IMG_5001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            },
            {
                "duplicateId": "dup-gone-in-immich",
                "assets": [
                    {
                        "id": "g-win",
                        "originalFileName": "IMG_8000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-02T10:00:00Z" }
                    },
                    {
                        "id": "g-burst",
                        "originalFileName": "IMG_8001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-02T10:00:02Z" }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(dup_payload))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        for (id, bytes) in [
            ("p-win", &png_base),
            ("p-exact", &png_base),
            ("p-burst", &png_shifted),
            ("g-win", &png_base),
            ("g-burst", &png_shifted),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{}/thumbnail", id)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "image/png")
                        .set_body_bytes(bytes.clone()),
                )
                .mount(&server)
                .await;
        }

        // 1. Dry-Run: dup-partial is PartialHold and shown as a predicted (post-merge) burst
        //    candidate, but it must NOT be counted as stack-ready until the exact copy is merged.
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            let partial = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-partial")
                .unwrap();
            assert_eq!(partial.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(partial.burst_candidate);
            assert!(partial.awaits_merge_before_stack());
            assert_eq!(rep.summary.burst_candidate_groups, 2);
            assert_eq!(rep.summary.pending_burst_groups, 1);
            assert_eq!(rep.summary.partial_hold_groups, 0);
            let gone = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-gone-in-immich")
                .unwrap();
            assert!(gone.burst_candidate);
            assert!(
                gone.fingerprint.is_some(),
                "deterministic hold must be fingerprinted for reuse"
            );
        }

        // 2. Execute merge: p-exact is trashed -> dup-partial becomes PartiallyMerged AND burst_candidate!
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.trashed_assets, 1);
            assert_eq!(rep.summary.pending_burst_groups, 2);
            let partial = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-partial")
                .unwrap();
            assert_eq!(
                partial.resolution,
                DuplicateMergeResolution::PartiallyMerged
            );
            assert!(partial.burst_candidate);
        }

        // 3. Bulk burst stack with limit=1 reuses existing report (keeping all entries),
        //    clears stale burst_candidate if dup-gone-in-immich is missing from live Immich,
        //    and stacks dup-partial with ONLY [p-win, p-burst] while preserving trashed_assets == 1.
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "duplicateId": "dup-partial",
                "assets": [
                    {
                        "id": "p-win",
                        "originalFileName": "IMG_5000.DNG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 15000000, "dateTimeOriginal": "2025-05-01T10:00:00Z" }
                    },
                    {
                        "id": "p-burst",
                        "originalFileName": "IMG_5001.JPG",
                        "type": "IMAGE",
                        "exifInfo": { "make": "Apple", "exifImageWidth": 4000, "exifImageHeight": 3000, "fileSizeInByte": 2100000, "dateTimeOriginal": "2025-05-01T10:00:02Z" }
                    }
                ]
            }])))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .and(body_json(json!({
                "assetIds": ["p-win", "p-burst"]
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-partial-rem",
                "primaryAssetId": "p-win"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-partial"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        // First run with limit = Some(1): dup-gone-in-immich is first (HeldBack sorted before PartialHold),
        // gets cleared as gone from live_by_id while dup-partial stays intact in the reused report!
        let stacked_limit1 =
            run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, Some(1))
                .await
                .unwrap();
        assert_eq!(stacked_limit1, 0);
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(
                rep.entries.len(),
                2,
                "limit=1 must reuse full report without truncating entries"
            );
            let gone = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-gone-in-immich")
                .unwrap();
            assert_eq!(
                gone.resolution,
                DuplicateMergeResolution::Dismissed,
                "missing live group must transition to Dismissed without leaking into held_back_groups"
            );
            assert!(gone.fingerprint.is_none());
            assert_eq!(rep.summary.held_back_groups, 0);
            assert_eq!(rep.summary.pending_burst_groups, 1);
        }

        // Second run stacks the remaining dup-partial and preserves trashed_assets == 1
        let stacked_next =
            run_stack_immich_bursts_with_limit(state.clone(), cfg.clone(), false, None)
                .await
                .unwrap();
        assert_eq!(stacked_next, 1);
        let rep_final = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(rep_final.summary.stacked_groups, 1);
        assert_eq!(rep_final.summary.pending_burst_groups, 0);
        assert_eq!(rep_final.summary.trashed_assets, 1);
    }

    #[test]
    fn test_same_unique_stem_hires_prefetch_and_resolution_vs_distinct_filenames() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_sharp_1px_pair(size: u32) -> (Vec<u8>, Vec<u8>) {
            let mut img = RgbImage::new(size, size);
            let max_i = size - 1;
            let x0 = size / 2 - 4;
            let x1 = size / 2 + 4;
            let y0 = size / 2 - 8;
            let y1 = size / 2 + 8;
            for y in 0..size {
                for x in 0..size {
                    let r = (x * 255 / max_i) as u8;
                    let g = (y * 255 / max_i) as u8;
                    let b = 255u8.saturating_sub(((x + y) * 255 / (2 * max_i)) as u8);
                    if (x0..x1).contains(&x) && (y0..y1).contains(&y) {
                        img.put_pixel(x, y, Rgb([250, 250, 250]));
                    } else {
                        img.put_pixel(x, y, Rgb([r, g, b]));
                    }
                }
            }
            let mut shifted = RgbImage::new(size, size);
            for y in 0..size {
                for x in 0..size {
                    shifted.put_pixel(x, y, *img.get_pixel((x + 1).min(max_i), y));
                }
            }
            (encode_png(&img), encode_png(&shifted))
        }

        // Match Immich's separate thumbnail (128x128) and preview (256x256) grids with an exact
        // 1px shift on each grid.
        let (thumb_a, thumb_b) = make_sharp_1px_pair(128);
        let (prev_a, prev_b) = make_sharp_1px_pair(256);
        let sig_a = decode_image_signature(&thumb_a).unwrap();
        let sig_b = decode_image_signature(&thumb_b).unwrap();
        let hi_a = decode_high_res_image_signature(&prev_a).unwrap();
        let hi_b = decode_high_res_image_signature(&prev_b).unwrap();

        let make_plan = |dup_id: &str, w_id: &str, w_name: &str, l_id: &str, l_name: &str| {
            let group: ImmichDuplicateGroupDto = serde_json::from_value(json!({
                "duplicateId": dup_id,
                "assets": [
                    { "id": w_id, "originalFileName": w_name, "type": "IMAGE" },
                    { "id": l_id, "originalFileName": l_name, "type": "IMAGE" }
                ]
            }))
            .unwrap();
            match evaluate_duplicate_group(&group) {
                DuplicateGroupEvaluation::Merge(plan) => plan,
                other => panic!("expected Merge plan, got {other:?}"),
            }
        };

        let same_stem_plan = make_plan(
            "dup-same-stem",
            "ss-win",
            "IMG_7777.HEIC",
            "ss-lose",
            "IMG_7777.JPG",
        );
        let distinct_plan = make_plan(
            "dup-distinct",
            "dt-win",
            "1525668613687.jpg",
            "dt-lose",
            "1531112678965.jpg",
        );

        let chunk = vec![same_stem_plan, distinct_plan];
        let mut chunk_sigs: HashMap<String, (Option<ImageSignature>, bool, bool)> = HashMap::new();
        chunk_sigs.insert("ss-win".to_string(), (Some(sig_a.clone()), false, false));
        chunk_sigs.insert("ss-lose".to_string(), (Some(sig_b.clone()), false, false));
        chunk_sigs.insert("dt-win".to_string(), (Some(sig_a), false, false));
        chunk_sigs.insert("dt-lose".to_string(), (Some(sig_b), false, false));

        let prefetch = plan_hires_prefetch(&chunk, &chunk_sigs);
        assert_eq!(
            prefetch,
            vec!["ss-win".to_string(), "ss-lose".to_string()],
            "only same-unique-stem pair should pass 1st pass and trigger high-res prefetch"
        );

        let mut hires_cache: HashMap<String, HiresSig> = HashMap::new();
        hires_cache.insert("ss-win".to_string(), HiresSig::Ready(hi_a.clone()));
        hires_cache.insert("ss-lose".to_string(), HiresSig::Ready(hi_b.clone()));
        hires_cache.insert("dt-win".to_string(), HiresSig::Ready(hi_a));
        hires_cache.insert("dt-lose".to_string(), HiresSig::Ready(hi_b));

        let same_stem_ctx = DuplicatePairContext {
            same_unique_stem: true,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: crate::visual::ContentDomain::NaturalPhoto,
            domain_b: crate::visual::ContentDomain::NaturalPhoto,
        };
        let distinct_ctx = DuplicatePairContext {
            same_unique_stem: false,
            same_subsec_exif_and_dims: false,
            same_sec_exif_and_dims: false,
            same_sec_capture_and_near_dims: false,
            domain_a: crate::visual::ContentDomain::GraphicOrDocument,
            domain_b: crate::visual::ContentDomain::GraphicOrDocument,
        };
        assert!(matches!(
            resolve_hires_outcome(
                "ss-win",
                "ss-lose",
                same_stem_ctx,
                &chunk_sigs,
                &hires_cache
            )
            .0,
            HighResPreviewOutcome::Passed(_)
        ));
        assert!(matches!(
            resolve_hires_outcome("dt-win", "dt-lose", distinct_ctx, &chunk_sigs, &hires_cache).0,
            HighResPreviewOutcome::Rejected(_, _)
        ));
    }

    #[tokio::test]
    async fn test_secondary_subcluster_merge_in_screenshot_and_burst_groups_and_partial_edit() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_natural(w: u32, h: u32) -> RgbImage {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let r = ((x * 7 + y * 3) % 256) as u8;
                    let g = ((x * 3 + y * 11) % 256) as u8;
                    let b = (((x ^ y) * 13) % 256) as u8;
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        }

        let nat_a = make_natural(240, 180);
        let mut nat_b = RgbImage::new(240, 180);
        for y in 0..180 {
            for x in 0..240 {
                nat_b.put_pixel(x, y, *nat_a.get_pixel((x + 6) % 240, y));
            }
        }
        let mut nat_edit = nat_a.clone();
        for y in 80..98 {
            for x in 110..128 {
                nat_edit.put_pixel(x, y, Rgb([245, 240, 230]));
            }
        }
        // Two visibly distinct screenshot-like images (different color bars)
        let mut ss_a = RgbImage::from_pixel(160, 280, Rgb([250, 250, 250]));
        let mut ss_b = RgbImage::from_pixel(160, 280, Rgb([20, 20, 25]));
        for y in 40..200 {
            for x in 20..140 {
                if (y / 12) % 2 == 0 {
                    ss_a.put_pixel(x, y, Rgb([10, 10, 10]));
                } else {
                    ss_b.put_pixel(x, y, Rgb([240, 240, 240]));
                }
            }
        }

        let bytes_nat_a = encode_png(&nat_a);
        let bytes_nat_b = encode_png(&nat_b);
        let bytes_nat_edit = encode_png(&nat_edit);
        let bytes_ss_a = encode_png(&ss_a);
        let bytes_ss_b = encode_png(&ss_b);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("subcluster.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let duplicates_payload = json!([
            {
                "duplicateId": "dup-ss-sub",
                "assets": [
                    { "id": "ss-6800", "originalFileName": "IMG_6800.PNG", "type": "IMAGE",
                      "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 500000, "dateTimeOriginal": "2025-05-01T10:00:00Z" } },
                    { "id": "ss-6799-png", "originalFileName": "IMG_6799.PNG", "type": "IMAGE",
                      "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 400000, "dateTimeOriginal": "2025-05-01T09:59:50Z" } },
                    { "id": "ss-6799-jpg", "originalFileName": "IMG_6799.jpg", "type": "IMAGE",
                      "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 200000, "dateTimeOriginal": "2025-05-01T09:59:50Z" } }
                ]
            },
            {
                "duplicateId": "dup-burst-sub",
                "assets": [
                    { "id": "b-2824", "originalFileName": "IMG_2824.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 900000, "dateTimeOriginal": "2021-04-11T13:12:14Z" } },
                    { "id": "b-2825-a", "originalFileName": "IMG_2825.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 850000, "dateTimeOriginal": "2021-04-11T13:12:15Z" } },
                    { "id": "b-2825-b", "originalFileName": "IMG_2825.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 800000, "dateTimeOriginal": "2021-04-12T14:27:47Z" } }
                ]
            },
            {
                "duplicateId": "dup-partial-edit",
                "assets": [
                    { "id": "pe-orig", "originalFileName": "IMG_9001.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 900000, "dateTimeOriginal": "2024-01-01T10:00:00Z" } },
                    { "id": "pe-edit", "originalFileName": "IMG_9001_EDIT.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 850000, "dateTimeOriginal": "2024-01-01T10:01:00Z" } }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(duplicates_payload))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for (aid, body) in [
            ("ss-6800", &bytes_ss_a),
            ("ss-6799-png", &bytes_ss_b),
            ("ss-6799-jpg", &bytes_ss_b),
            ("b-2824", &bytes_nat_a),
            ("b-2825-a", &bytes_nat_b),
            ("b-2825-b", &bytes_nat_b),
            ("pe-orig", &bytes_nat_a),
            ("pe-edit", &bytes_nat_edit),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{aid}/thumbnail")))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "image/png"))
                .mount(&server)
                .await;
        }
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .expect(2) // ss-6799-jpg AND b-2825-b ONLY
            .mount(&server)
            .await;

        // 1. Dry-Run
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.policy_version, DUPLICATE_MERGE_POLICY_VERSION);

            let ss = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-ss-sub")
                .unwrap();
            assert_eq!(ss.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(!ss.burst_candidate && !ss.similar_scene_candidate);
            assert!(
                ss.losers
                    .iter()
                    .find(|l| l.asset.id == "ss-6799-jpg")
                    .unwrap()
                    .verified
            );
            assert!(
                !ss.losers
                    .iter()
                    .find(|l| l.asset.id == "ss-6799-png")
                    .unwrap()
                    .verified
            );

            let bs = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-burst-sub")
                .unwrap();
            assert_eq!(bs.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(bs.burst_candidate);
            assert!(
                bs.losers
                    .iter()
                    .find(|l| l.asset.id == "b-2825-b")
                    .unwrap()
                    .verified
            );

            let pe = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-partial-edit")
                .unwrap();
            assert_eq!(pe.verdict, DuplicateMergeVerdict::HeldBack);
            assert!(pe.partial_edit_candidate);
            assert!(!pe.burst_candidate && !pe.similar_scene_candidate);
            assert_eq!(rep.summary.partial_edit_groups, 1);
        }

        // 2. Execute: ONLY ss-6799-jpg and b-2825-b are trashed; partial_edit stays HeldBack
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            let ss = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-ss-sub")
                .unwrap();
            assert_eq!(ss.resolution, DuplicateMergeResolution::PartiallyMerged);
            assert!(
                ss.losers
                    .iter()
                    .find(|l| l.asset.id == "ss-6799-jpg")
                    .unwrap()
                    .trashed
            );
            assert!(
                !ss.losers
                    .iter()
                    .find(|l| l.asset.id == "ss-6799-png")
                    .unwrap()
                    .trashed
            );

            let bs = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-burst-sub")
                .unwrap();
            assert_eq!(bs.resolution, DuplicateMergeResolution::PartiallyMerged);
            assert!(
                bs.losers
                    .iter()
                    .find(|l| l.asset.id == "b-2825-b")
                    .unwrap()
                    .trashed
            );
            assert!(bs.burst_candidate);
        }
    }

    #[tokio::test]
    async fn test_secondary_subcluster_failure_directionality_nonchaining_and_prefetch() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn encode_png(img: &RgbImage) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        }

        fn make_natural(w: u32, h: u32) -> RgbImage {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let fx = x as f32 / w.max(1) as f32;
                    let fy = y as f32 / h.max(1) as f32;
                    let (r, g, b) = if fy < 0.35 {
                        let dx = fx - 0.78;
                        let dy = fy - 0.18;
                        if dx * dx + dy * dy < 0.015 {
                            (255, 240, 120)
                        } else {
                            (
                                (40.0 + fx * 60.0) as u8,
                                (110.0 + fy * 160.0) as u8,
                                (200.0 - fy * 60.0) as u8,
                            )
                        }
                    } else if fy < 0.7 {
                        let ridge = 0.50 + 0.08 * (fx * 12.0).sin();
                        if fy < ridge {
                            (90, 120, 95)
                        } else {
                            (50, 145, 70)
                        }
                    } else {
                        (
                            (180.0 - fx * 90.0) as u8,
                            (120.0 + (fy - 0.7) * 180.0) as u8,
                            (70.0 + fx * 100.0) as u8,
                        )
                    };
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        }

        // (a) Secondary-only merge failure (DELETE returns 500) -> HeldBack, Pending, 0 trashed, 0 merged
        let mut ss_a = RgbImage::from_pixel(160, 280, Rgb([250, 250, 250]));
        let mut ss_b = RgbImage::from_pixel(160, 280, Rgb([20, 20, 25]));
        for y in 40..200 {
            for x in 20..140 {
                if (y / 12) % 2 == 0 {
                    ss_a.put_pixel(x, y, Rgb([10, 10, 10]));
                } else {
                    ss_b.put_pixel(x, y, Rgb([240, 240, 240]));
                }
            }
        }
        let bytes_ss_a = encode_png(&ss_a);
        let bytes_ss_b = encode_png(&ss_b);

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("sec_fail.db").to_str().unwrap().to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-sec-fail",
                    "assets": [
                        { "id": "sf-6800", "originalFileName": "IMG_6800.PNG", "type": "IMAGE",
                          "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 500000, "dateTimeOriginal": "2025-05-01T10:00:00Z" } },
                        { "id": "sf-6799-png", "originalFileName": "IMG_6799.PNG", "type": "IMAGE",
                          "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 400000, "dateTimeOriginal": "2025-05-01T09:59:50Z" } },
                        { "id": "sf-6799-jpg", "originalFileName": "IMG_6799.jpg", "type": "IMAGE",
                          "exifInfo": { "exifImageWidth": 160, "exifImageHeight": 280, "fileSizeInByte": 200000, "dateTimeOriginal": "2025-05-01T09:59:50Z" } }
                    ]
                }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for (aid, body) in [
            ("sf-6800", &bytes_ss_a),
            ("sf-6799-png", &bytes_ss_b),
            ("sf-6799-jpg", &bytes_ss_b),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{aid}/thumbnail")))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "image/png"))
                .mount(&server)
                .await;
        }
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        run_merge_immich_duplicates(state.clone(), cfg, false)
            .await
            .unwrap();
        let rep = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(rep.summary.merged_groups, 0);
        assert_eq!(rep.summary.trashed_assets, 0);
        let e = &rep.entries[0];
        assert_eq!(e.verdict, DuplicateMergeVerdict::HeldBack);
        assert_eq!(e.resolution, DuplicateMergeResolution::Pending);
        assert!(!e.burst_candidate && !e.similar_scene_candidate);
        assert!(e.losers.iter().all(|l| !l.verified && !l.trashed));

        // (b) Reverse crop directionality in find_secondary_subcluster_plans:
        // Uncropped JPG (240x180) vs cropped higher-tier HEIC (180x180 -> wait, use 232x176 slight crop
        // within 5% of 240x180 pixels so HEIC beats JPG in evaluate_duplicate_group!)
        let nat = make_natural(240, 180);
        let slight_crop = image::imageops::crop_imm(&nat, 4, 2, 232, 176).to_image();
        let sig_nat = decode_image_signature(&encode_png(&nat)).unwrap();
        let sig_scrop = decode_image_signature(&encode_png(&slight_crop)).unwrap();
        let uncropped_jpg: ImmichDuplicateAssetDto = serde_json::from_value(json!({
            "id": "rc-jpg",
            "originalFileName": "IMG_1000.JPG",
            "type": "IMAGE",
            "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 500000 }
        }))
        .unwrap();
        let cropped_heic: ImmichDuplicateAssetDto = serde_json::from_value(json!({
            "id": "rc-heic",
            "originalFileName": "IMG_1000.HEIC",
            "type": "IMAGE",
            "exifInfo": { "make": "Apple", "exifImageWidth": 232, "exifImageHeight": 176, "fileSizeInByte": 480000 }
        }))
        .unwrap();
        // Force high-res=true on both so we test pure directional rejection
        let mut sigs_rc: HashMap<String, (Option<ImageSignature>, bool, bool)> = HashMap::new();
        sigs_rc.insert("rc-jpg".to_string(), (Some(sig_nat.clone()), true, false));
        sigs_rc.insert(
            "rc-heic".to_string(),
            (Some(sig_scrop.clone()), true, false),
        );
        let mut dummy_hi_sims = HashMap::new();
        let (rc_plans, _, _) = find_secondary_subcluster_plans(
            "dup-rc",
            &[uncropped_jpg.clone(), cropped_heic.clone()],
            &sigs_rc,
            &HashMap::new(),
            &mut dummy_hi_sims,
        );
        // Verify evaluate_duplicate_group does flip winner to cropped_heic, and our directed check blocks it
        if let DuplicateGroupEvaluation::Merge(p) =
            evaluate_duplicate_group(&ImmichDuplicateGroupDto {
                duplicate_id: "dup-rc".to_string(),
                assets: vec![uncropped_jpg, cropped_heic],
            })
        {
            if p.winner.id == "rc-heic"
                && verify_duplicate_pair_advanced(
                    &sig_scrop,
                    &sig_nat,
                    DuplicatePairContext {
                        same_unique_stem: true,
                        same_subsec_exif_and_dims: false,
                        same_sec_exif_and_dims: false,
                        same_sec_capture_and_near_dims: false,
                        domain_a: crate::visual::ContentDomain::NaturalPhoto,
                        domain_b: crate::visual::ContentDomain::NaturalPhoto,
                    },
                )
                .is_err()
            {
                assert!(
                    rc_plans.is_empty(),
                    "must never delete uncropped JPG in favor of cropped HEIC"
                );
            }
        }

        // (c) 3-asset non-chaining: A == B (within shift/crop) and B == C, while A != C (brighter +14 twice)
        let make_bright = |delta: u8| {
            let mut im = nat.clone();
            let map_c = |c: u8| (40u16 + (c as u16 * 160 / 255)) as u8;
            for p in im.pixels_mut() {
                *p = Rgb([
                    map_c(p[0]).saturating_add(delta),
                    map_c(p[1]).saturating_add(delta),
                    map_c(p[2]).saturating_add(delta),
                ]);
            }
            decode_image_signature(&encode_png(&im)).unwrap()
        };
        let sig_c_a = make_bright(0);
        let sig_c_b = make_bright(14); // ~0.055 color_mae from A (passes same_unique_stem color-profile check)
        let sig_c_c = make_bright(28); // ~0.110 color_mae from A (exceeds 0.08 max -> fails direct check!), ~0.055 from B
        let asset_a: ImmichDuplicateAssetDto = serde_json::from_value(json!({
            "id": "ch-a", "originalFileName": "IMG_2000.HEIC", "type": "IMAGE",
            "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 900000 }
        }))
        .unwrap();
        let asset_b: ImmichDuplicateAssetDto = serde_json::from_value(json!({
            "id": "ch-b", "originalFileName": "IMG_2000.JPG", "type": "IMAGE",
            "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 700000 }
        }))
        .unwrap();
        let asset_c: ImmichDuplicateAssetDto = serde_json::from_value(json!({
            "id": "ch-c", "originalFileName": "IMG_2000.jpeg", "type": "IMAGE",
            "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 500000 }
        }))
        .unwrap();
        assert!(passes_first_pass_any_direction(
            &asset_a, &sig_c_a, &asset_b, &sig_c_b
        ));
        assert!(passes_first_pass_any_direction(
            &asset_b, &sig_c_b, &asset_c, &sig_c_c
        ));
        assert!(!passes_first_pass_any_direction(
            &asset_a, &sig_c_a, &asset_c, &sig_c_c
        ));
        let mut sigs_chain: HashMap<String, (Option<ImageSignature>, bool, bool)> = HashMap::new();
        sigs_chain.insert("ch-a".to_string(), (Some(sig_c_a.clone()), true, false));
        sigs_chain.insert("ch-b".to_string(), (Some(sig_c_b.clone()), true, false));
        sigs_chain.insert("ch-c".to_string(), (Some(sig_c_c.clone()), true, false));
        let (chain_plans, _, _) = find_secondary_subcluster_plans(
            "dup-chain",
            &[asset_a, asset_b, asset_c],
            &sigs_chain,
            &HashMap::new(),
            &mut HashMap::new(),
        );
        assert_eq!(chain_plans.len(), 1);
        assert_eq!(chain_plans[0].winner.id, "ch-a");
        assert_eq!(
            chain_plans[0].loser_ids,
            vec!["ch-b".to_string()],
            "ch-c must NOT be chained under winner ch-a when direct (ch-a, ch-c) check fails"
        );

        // (d) plan_hires_prefetch includes a loser that passed 1st-pass against p.winner when it
        // pairs with another loser that failed 1st-pass against p.winner.
        let group_pref: ImmichDuplicateGroupDto = serde_json::from_value(json!({
            "duplicateId": "dup-pref-cross",
            "assets": [
                { "id": "pw-win", "originalFileName": "IMG_3000.HEIC", "type": "IMAGE",
                  "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 900000 } },
                { "id": "pw-l1", "originalFileName": "IMG_3000.JPG", "type": "IMAGE",
                  "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 850000 } },
                { "id": "pw-l2", "originalFileName": "IMG_3000.jpeg", "type": "IMAGE",
                  "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 700000 } }
            ]
        }))
        .unwrap();
        let DuplicateGroupEvaluation::Merge(pref_plan) = evaluate_duplicate_group(&group_pref)
        else {
            panic!("expected merge plan");
        };
        assert_eq!(pref_plan.winner.id, "pw-win");
        let mut sigs_pref: HashMap<String, (Option<ImageSignature>, bool, bool)> = HashMap::new();
        sigs_pref.insert("pw-win".to_string(), (Some(sig_c_a), false, false));
        sigs_pref.insert("pw-l1".to_string(), (Some(sig_c_b), false, false));
        sigs_pref.insert("pw-l2".to_string(), (Some(sig_c_c), false, false));
        let pref_ids = plan_hires_prefetch(&[pref_plan], &sigs_pref);
        assert!(
            pref_ids.contains(&"pw-l1".to_string()) && pref_ids.contains(&"pw-l2".to_string()),
            "cross-pair (pw-l1, pw-l2) must be prefetched even though pw-l1 passed 1st-pass against pw-win: {pref_ids:?}"
        );
    }

    #[tokio::test]
    async fn test_policy_v6_burst_precedence_and_partial_hold_partial_edit() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("v6.db").to_str().unwrap().to_string(),
            immich_url: server.uri(),
            immich_api_key: "k".to_string(),
            enable_immich_db_rename: false,
            rate_limit_rps: 200.0,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        let make_nat = |w: u32, h: u32| {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let fx = x as f32 / w as f32;
                    let fy = y as f32 / h as f32;
                    let r =
                        ((fx * 180.0 + (fy * 12.0).sin() * 35.0 + 35.0).clamp(0.0, 255.0)) as u8;
                    let g =
                        ((fy * 180.0 + (fx * 10.0).cos() * 35.0 + 35.0).clamp(0.0, 255.0)) as u8;
                    let b = (((fx + fy) * 90.0 + ((fx * fy) * 20.0).sin() * 40.0 + 40.0)
                        .clamp(0.0, 255.0)) as u8;
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        };
        let encode_png = |img: &RgbImage| {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .unwrap();
            buf
        };

        let nat_a = make_nat(240, 180);
        // Burst frame: 0.4s apart with localized subject change on static background
        let mut nat_burst = nat_a.clone();
        for y in 72..108 {
            for x in 100..136 {
                nat_burst.put_pixel(x, y, Rgb([240, 235, 225]));
            }
        }
        // Small-area masked PNG export of a HEIC photo (pm >= 0.04, p98 <= 0.015)
        let mut nat_masked = nat_a.clone();
        for y in 84..94 {
            for x in 110..120 {
                nat_masked.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }

        let bytes_a = encode_png(&nat_a);
        let bytes_burst = encode_png(&nat_burst);
        let bytes_masked = encode_png(&nat_masked);

        let duplicates_payload = json!([
            {
                "duplicateId": "dup-v6-burst-pe",
                "assets": [
                    { "id": "bp-w", "originalFileName": "P20210413_020829941_A.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 900000, "dateTimeOriginal": "2021-04-13T02:08:29.941Z" } },
                    { "id": "bp-l", "originalFileName": "P20210413_020829523_B.JPG", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 850000, "dateTimeOriginal": "2021-04-13T02:08:29.523Z" } }
                ]
            },
            {
                "duplicateId": "dup-v6-ph-mask",
                "assets": [
                    { "id": "pm-heic", "originalFileName": "IMG_6835.HEIC", "type": "IMAGE",
                      "exifInfo": { "make": "Apple", "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 2000000, "dateTimeOriginal": "2022-07-03T08:49:57Z" } },
                    { "id": "pm-png", "originalFileName": "IMG_6859.PNG", "type": "IMAGE",
                      "exifInfo": { "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 1500000, "dateTimeOriginal": "2022-07-06T03:39:16Z" } },
                    { "id": "pm-jpg", "originalFileName": "IMG_6859.jpg", "type": "IMAGE",
                      "exifInfo": { "exifImageWidth": 240, "exifImageHeight": 180, "fileSizeInByte": 800000, "dateTimeOriginal": "2022-07-06T03:39:16Z" } }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(duplicates_payload))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for (aid, body) in [
            ("bp-w", &bytes_a),
            ("bp-l", &bytes_burst),
            ("pm-heic", &bytes_a),
            ("pm-png", &bytes_masked),
            ("pm-jpg", &bytes_masked),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{aid}/thumbnail")))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "image/png"))
                .mount(&server)
                .await;
        }

        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1) // pm-jpg ONLY
            .mount(&server)
            .await;

        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.policy_version, DUPLICATE_MERGE_POLICY_VERSION);
            assert_eq!(rep.summary.partial_edit_groups, 1);
            assert_eq!(rep.summary.held_back_groups, 0);
            assert_eq!(rep.summary.partial_hold_groups, 0);

            let bp = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v6-burst-pe")
                .unwrap();
            assert!(bp.burst_candidate, "0.4s burst must be classified as burst");
            assert!(
                !bp.partial_edit_candidate,
                "0.4s burst must NOT be flagged as partial_edit"
            );

            let pm = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v6-ph-mask")
                .unwrap();
            assert_eq!(pm.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(
                pm.partial_edit_candidate,
                "PartialHold with 1 surviving small-area masked PNG must be flagged as partial_edit"
            );
            assert!(!pm.burst_candidate && !pm.similar_scene_candidate);
            assert!(
                pm.losers
                    .iter()
                    .find(|l| l.asset.id == "pm-jpg")
                    .unwrap()
                    .verified
            );
            assert!(
                !pm.losers
                    .iter()
                    .find(|l| l.asset.id == "pm-png")
                    .unwrap()
                    .verified
            );
        }

        // Execution mode: trash pm-jpg only, retain pm-heic/pm-png as PartialHold + partial_edit
        run_merge_immich_duplicates(state.clone(), cfg, false)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.partial_edit_groups, 1);
            let pm = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v6-ph-mask")
                .unwrap();
            assert_eq!(pm.verdict, DuplicateMergeVerdict::PartialHold);
            assert_eq!(pm.resolution, DuplicateMergeResolution::PartiallyMerged);
            assert!(pm.partial_edit_candidate);
            assert!(!pm.burst_candidate && !pm.similar_scene_candidate);
            assert!(
                pm.losers
                    .iter()
                    .find(|l| l.asset.id == "pm-jpg")
                    .unwrap()
                    .trashed
            );
            assert!(
                !pm.losers
                    .iter()
                    .find(|l| l.asset.id == "pm-png")
                    .unwrap()
                    .trashed
            );
        }
    }

    #[tokio::test]
    async fn test_policy_v7_distinct_dismiss_and_similar_scene_bulk_stack() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn enc(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), fmt).unwrap();
            buf
        }

        fn make_scene(w: u32, h: u32, shift: i32) -> RgbImage {
            let mut img = RgbImage::new(w, h);
            for y in 0..h {
                for x in 0..w {
                    let sx = (x as i32 + shift).clamp(0, w as i32 - 1) as u32;
                    let r = ((sx * 3 + y * 5) % 256) as u8;
                    let g = ((sx * 7 + y * 2) % 256) as u8;
                    let b = ((sx * 2 + y * 9) % 256) as u8;
                    img.put_pixel(x, y, Rgb([r, g, b]));
                }
            }
            img
        }

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp.path().join("dup_v7.db").to_str().unwrap().to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            enable_immich_db_rename: false,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        // 1. GraphicOrDocument screenshot pair with clear content diff -> DistinctCandidate
        let ss_a = make_scene(120, 240, 0);
        let mut ss_b = ss_a.clone();
        for y in 20..56 {
            for x in 10..110 {
                ss_b.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        // 2. NaturalPhoto retake 30s apart -> SimilarScene
        let photo_a = make_scene(160, 120, 0);
        let photo_b = make_scene(160, 120, 6);
        // 3. PartialEdit (NaturalPhoto + small masked PNG) -> PartialEdit only
        let mut pe_base = RgbImage::new(160, 120);
        for y in 0..120 {
            for x in 0..160 {
                pe_base.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 3 + y * 2) % 200) as u8,
                        ((x * 2 + y * 5) % 200) as u8,
                        ((x * 5 + y * 3) % 200) as u8,
                    ]),
                );
            }
        }
        let mut pe_masked = pe_base.clone();
        for y in 48..64 {
            for x in 60..84 {
                pe_masked.put_pixel(x, y, Rgb([255, 255, 255]));
            }
        }

        let groups_json = json!([
            {
                "duplicateId": "dup-v7-distinct",
                "assets": [
                    {
                        "id": "d-1", "originalFileName": "Screenshot_20250501-100000.png",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-01T10:00:00Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": { "exifImageWidth": 120, "exifImageHeight": 240, "fileSizeInByte": 50000 }
                    },
                    {
                        "id": "d-2", "originalFileName": "Screenshot_20250501-100030.png",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-01T10:00:30Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": { "exifImageWidth": 120, "exifImageHeight": 240, "fileSizeInByte": 49000 }
                    }
                ]
            },
            {
                "duplicateId": "dup-v7-similar",
                "assets": [
                    {
                        "id": "s-1", "originalFileName": "IMG_1001.JPG",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-01T10:00:00Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": {
                            "dateTimeOriginal": "2025-05-01T10:00:00Z",
                            "make": "Apple", "model": "iPhone",
                            "exifImageWidth": 160, "exifImageHeight": 120, "fileSizeInByte": 80000
                        }
                    },
                    {
                        "id": "s-2", "originalFileName": "IMG_1002.JPG",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-01T10:00:30Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": {
                            "dateTimeOriginal": "2025-05-01T10:00:30Z",
                            "make": "Apple", "model": "iPhone",
                            "exifImageWidth": 160, "exifImageHeight": 120, "fileSizeInByte": 79000
                        }
                    }
                ]
            },
            {
                "duplicateId": "dup-v7-partial-edit",
                "assets": [
                    {
                        "id": "p-1", "originalFileName": "IMG_6835.HEIC",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-01T10:00:00Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": {
                            "dateTimeOriginal": "2025-05-01T10:00:00Z",
                            "make": "Apple", "model": "iPhone",
                            "exifImageWidth": 160, "exifImageHeight": 120, "fileSizeInByte": 90000
                        }
                    },
                    {
                        "id": "p-2", "originalFileName": "IMG_6859.PNG",
                        "type": "IMAGE", "fileCreatedAt": "2025-05-04T10:00:00Z",
                        "isTrashed": false, "isOffline": false,
                        "exifInfo": {
                            "dateTimeOriginal": "2025-05-04T10:00:00Z",
                            "exifImageWidth": 160, "exifImageHeight": 120, "fileSizeInByte": 88000
                        }
                    }
                ]
            }
        ]);

        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(groups_json))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for (id, bytes, mime) in [
            ("d-1", enc(&ss_a, ImageFormat::Png), "image/png"),
            ("d-2", enc(&ss_b, ImageFormat::Png), "image/png"),
            ("s-1", enc(&photo_a, ImageFormat::Jpeg), "image/jpeg"),
            ("s-2", enc(&photo_b, ImageFormat::Jpeg), "image/jpeg"),
            ("p-1", enc(&pe_base, ImageFormat::Png), "image/png"),
            ("p-2", enc(&pe_masked, ImageFormat::Png), "image/png"),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{id}/thumbnail")))
                .respond_with(ResponseTemplate::new(200).set_body_raw(bytes, mime))
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/api/stacks"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "id": "stack-sim-1",
                "primaryAssetId": "s-1",
                "assets": []
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-v7-similar"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-v7-distinct"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-v7-partial-edit"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&server)
            .await;

        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.policy_version, DUPLICATE_MERGE_POLICY_VERSION);
            assert_eq!(rep.summary.held_back_groups, 0);
            assert_eq!(rep.summary.partial_hold_groups, 0);
            assert_eq!(rep.summary.partial_edit_groups, 1);
            assert_eq!(rep.summary.distinct_candidate_groups, 1);
            assert_eq!(rep.summary.pending_distinct_groups, 1);
            assert_eq!(rep.summary.similar_scene_groups, 1);
            assert_eq!(rep.summary.pending_similar_scene_groups, 1);
            let d = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v7-distinct")
                .unwrap();
            assert!(d.distinct_candidate && !d.similar_scene_candidate && !d.burst_candidate);
            let p = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v7-partial-edit")
                .unwrap();
            assert!(p.partial_edit_candidate && !p.distinct_candidate);
        }

        let stacked =
            run_stack_immich_similar_scenes_with_limit(state.clone(), cfg.clone(), false, None)
                .await
                .unwrap();
        assert_eq!(stacked, 1);
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.pending_similar_scene_groups, 0);
            assert_eq!(rep.summary.stacked_groups, 1);
            assert_eq!(rep.summary.pending_distinct_groups, 1);
        }

        let dismissed = run_dismiss_immich_distinct_with_limit(state.clone(), cfg, false, None)
            .await
            .unwrap();
        assert_eq!(dismissed, 1);
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.pending_distinct_groups, 0);
            assert_eq!(rep.summary.dismissed_groups, 1);
            let p = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-v7-partial-edit")
                .unwrap();
            assert_eq!(p.resolution, DuplicateMergeResolution::Pending);
        }
    }

    #[tokio::test]
    async fn test_policy_v7_partial_hold_gating_and_missing_or_mutated_live_group() {
        use image::{ImageFormat, Rgb, RgbImage};
        use serde_json::json;
        use std::io::Cursor;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn enc(img: &RgbImage, fmt: ImageFormat) -> Vec<u8> {
            let mut buf = Vec::new();
            img.write_to(&mut Cursor::new(&mut buf), fmt).unwrap();
            buf
        }

        let server = MockServer::start().await;
        let tmp = tempfile::TempDir::new().unwrap();
        let db = CheckpointDB::connect(":memory:").await.unwrap();
        let cfg = AppConfig {
            db_path: tmp
                .path()
                .join("dup_v7_gate.db")
                .to_str()
                .unwrap()
                .to_string(),
            immich_url: server.uri(),
            immich_api_key: "test-key".to_string(),
            enable_immich_db_rename: false,
            ..Default::default()
        };
        let state = AppState::new(db, cfg.clone());

        // Screenshot A + exact copy A' + distinct screenshot B -> PartialHold + distinct_candidate
        let mut ss_a = RgbImage::new(120, 240);
        for y in 0..240u32 {
            for x in 0..120u32 {
                ss_a.put_pixel(
                    x,
                    y,
                    Rgb([
                        ((x * 3 + y * 5) % 256) as u8,
                        ((x * 7 + y * 2) % 256) as u8,
                        ((x * 2 + y * 9) % 256) as u8,
                    ]),
                );
            }
        }
        let mut ss_b = ss_a.clone();
        for y in 20..56 {
            for x in 10..110 {
                ss_b.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }

        let mk_ss = |id: &str, name: &str, ts: &str, size: u64| {
            json!({
                "id": id,
                "originalFileName": name,
                "type": "IMAGE",
                "fileCreatedAt": ts,
                "isTrashed": false,
                "isOffline": false,
                "exifInfo": { "exifImageWidth": 120, "exifImageHeight": 240, "fileSizeInByte": size }
            })
        };

        let dry_groups = json!([
            {
                "duplicateId": "dup-ph-distinct",
                "assets": [
                    mk_ss("ph-w", "Screenshot_20250501-100000.png", "2025-05-01T10:00:00Z", 50000),
                    mk_ss("ph-dup", "Screenshot_20250501-100000(1).png", "2025-05-01T10:00:00Z", 49500),
                    mk_ss("ph-b", "Screenshot_20250501-100030.png", "2025-05-01T10:00:30Z", 49000)
                ]
            },
            {
                "duplicateId": "dup-missing",
                "assets": [
                    mk_ss("ms-1", "Screenshot_20250502-100000.png", "2025-05-02T10:00:00Z", 50000),
                    mk_ss("ms-2", "Screenshot_20250502-100030.png", "2025-05-02T10:00:30Z", 49000)
                ]
            },
            {
                "duplicateId": "dup-mutated",
                "assets": [
                    mk_ss("mt-1", "Screenshot_20250503-100000.png", "2025-05-03T10:00:00Z", 50000),
                    mk_ss("mt-2", "Screenshot_20250503-100030.png", "2025-05-03T10:00:30Z", 49000)
                ]
            }
        ]);

        let g_handle = Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(dry_groups))
            .mount_as_scoped(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/albums"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(&server)
            .await;
        for (id, img) in [
            ("ph-w", &ss_a),
            ("ph-dup", &ss_a),
            ("ph-b", &ss_b),
            ("ms-1", &ss_a),
            ("ms-2", &ss_b),
            ("mt-1", &ss_a),
            ("mt-2", &ss_b),
        ] {
            Mock::given(method("GET"))
                .and(path(format!("/api/assets/{id}/thumbnail")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_raw(enc(img, ImageFormat::Png), "image/png"),
                )
                .mount(&server)
                .await;
        }
        Mock::given(method("DELETE"))
            .and(path("/api/assets"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        // 1. Dry-run: PartialHold pending distinct group must NOT be counted in pending_distinct_groups
        run_merge_immich_duplicates(state.clone(), cfg.clone(), true)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.distinct_candidate_groups, 3);
            assert_eq!(rep.summary.pending_distinct_groups, 2);
            assert_eq!(rep.summary.held_back_groups, 0);
            assert_eq!(rep.summary.partial_hold_groups, 0);
            let ph = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-ph-distinct")
                .unwrap();
            assert_eq!(ph.verdict, DuplicateMergeVerdict::PartialHold);
            assert!(ph.awaits_merge_before_stack());
            assert!(ph.distinct_candidate);
        }

        // 2. Execute merge: merges ph-dup, transitions dup-ph-distinct to PartiallyMerged -> now pending!
        run_merge_immich_duplicates(state.clone(), cfg.clone(), false)
            .await
            .unwrap();
        {
            let rep = state.duplicate_merge_report.read().await.clone().unwrap();
            assert_eq!(rep.summary.pending_distinct_groups, 3);
            let ph = rep
                .entries
                .iter()
                .find(|e| e.duplicate_id == "dup-ph-distinct")
                .unwrap();
            assert_eq!(ph.resolution, DuplicateMergeResolution::PartiallyMerged);
            assert!(!ph.awaits_merge_before_stack());
        }

        // 3. Swap live /api/duplicates:
        //    - dup-ph-distinct: only surviving [ph-w, ph-b] -> should be dismissed
        //    - dup-missing: removed from Immich -> skipped, marked Dismissed (NOT held_back!)
        //    - dup-mutated: extra asset mt-3 added -> fail closed, NOT dismissed!
        drop(g_handle);
        Mock::given(method("GET"))
            .and(path("/api/duplicates"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {
                    "duplicateId": "dup-ph-distinct",
                    "assets": [
                        mk_ss("ph-w", "Screenshot_20250501-100000.png", "2025-05-01T10:00:00Z", 50000),
                        mk_ss("ph-b", "Screenshot_20250501-100030.png", "2025-05-01T10:00:30Z", 49000)
                    ]
                },
                {
                    "duplicateId": "dup-mutated",
                    "assets": [
                        mk_ss("mt-1", "Screenshot_20250503-100000.png", "2025-05-03T10:00:00Z", 50000),
                        mk_ss("mt-2", "Screenshot_20250503-100030.png", "2025-05-03T10:00:30Z", 49000),
                        mk_ss("mt-3", "Screenshot_20250503-100045.png", "2025-05-03T10:00:45Z", 48000)
                    ]
                }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-ph-distinct"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/duplicates/dup-mutated"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&server)
            .await;

        let dismissed = run_dismiss_immich_distinct_with_limit(state.clone(), cfg, false, None)
            .await
            .unwrap();
        assert_eq!(dismissed, 1);

        let rep = state.duplicate_merge_report.read().await.clone().unwrap();
        assert_eq!(
            rep.summary.held_back_groups, 0,
            "skipped missing group must NOT leak into held_back_groups"
        );
        assert_eq!(rep.summary.partial_hold_groups, 0);
        assert_eq!(rep.summary.dismissed_groups, 2);
        assert_eq!(rep.summary.pending_distinct_groups, 1);

        let ms = rep
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-missing")
            .unwrap();
        assert_eq!(ms.resolution, DuplicateMergeResolution::Dismissed);
        assert!(ms.distinct_candidate);
        assert!(ms.fingerprint.is_none());

        let mt = rep
            .entries
            .iter()
            .find(|e| e.duplicate_id == "dup-mutated")
            .unwrap();
        assert_eq!(mt.resolution, DuplicateMergeResolution::Pending);
    }
}
