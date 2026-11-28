# Immich 휴지통 역검증(Trash Reverse-Audit) 설계서

- **작성일**: 2026-11-27 (보완 반영)
- **대상 모듈**: `Cargo.toml`, `src/lib.rs`, `src/trash_audit.rs` (신규), `src/targets/immich.rs`, `src/state.rs`, `src/web.rs`, `src/ui.html`, `src/main.rs`
- **목표**: 중복 사진 병합 및 휴지통 이동 기능의 결과로 휴지통에 들어간 **패자(Loser) 사진(`IMAGE`)**에 대해, 현재 활성 사진첩(타임라인 + 보관함, 비휴지통)에 시각적으로 동일하면서 동등 이상 화질의 승자(Winner)가 실제로 살아 있는지 역으로 판별한다.
  - **역할 경계 (삭제 게이트 아님)**: 이 기능은 **중복 병합 패자 사진의 안전 일괄 정리 여부를 판별하는 선택형 평가기(Audit Helper)**이다. "중복 사진이 있어야만 영구 삭제할 수 있다"는 전제나 삭제 게이트로 작동하지 않으며, 사용자가 직접 삭제한 단독 사진(`no_match`)을 포함해 어떤 항목이든 대시보드의 단건 `[영구 삭제]`나 Immich 기본 휴지통 비우기로 자유롭게 삭제할 수 있다.
  - 자동 일괄 영구 삭제(`force: true`)의 범위만 "활성 보관본 생존이 확인된 중복 패자(`safe_duplicate`)"로 한정하고, 그 외 항목(`needs_review`, `no_match`)은 자동 삭제에서만 제외해 사용자가 좌(휴지통) ↔ 우(사진첩 최유사본) 비교를 보고 직접 `[영구 삭제]` 또는 `[사진첩으로 복원]`을 결정할 수 있게 한다.

---

## 1. 범위 및 핵심 원칙

1. **중복 병합 패자 판별기 원칙 (Non-Gate)**
   - 이 도구는 일반 삭제 경로(`run_delete`, Immich UI 삭제, 대시보드 단건 `[영구 삭제]`)에 어떤 제약도 걸지 않는다.
   - `no_match`는 "삭제 금지"나 "유실 확정"이 아니라 **"보관함에 유사본 없음 (단독 삭제본 — 사용자가 직접 버린 사진일 수 있음)"**이라는 중립적 상태이며, 단지 *자동 일괄 삭제* 대상에서 제외될 뿐 사용자가 원하면 즉시 단건 `[영구 삭제]`할 수 있다.
2. **사진(`IMAGE`) 전용 자동 판정, 동영상(`VIDEO`) 자동 삭제 제외**
   - 휴지통 전체를 조회하되 `normalized_asset_media_kind(&asset) != "IMAGE"`(동영상·오디오 등)는 자동 역검증 및 일괄 영구 삭제 대상에서 제외한다.
   - 제외된 동영상 건수는 리포트 요약(`skipped_videos`)에 별도 표시해 사용자가 휴지통 잔여 항목을 정확히 파악할 수 있게 한다.
3. **보수적(Fail-Safe) 자동 일괄 삭제 가드**
   - 썸네일 로딩/디코딩 실패, 종횡비 불일치(크롭 의심), **화질 역전(휴지통이 더 고해상도이거나 RAW 원본)**, **색상 차이(컬러 원본 vs 흑백/강한 색보정)**, 일시적 API 오류 등 불확실한 경우는 자동 일괄 삭제 대상(`safe_duplicate`)에 넣지 않고 `needs_review` 또는 `no_match`로 분류해 사용자 판단에 맡긴다.
   - 일괄 영구 삭제(`force: true`) 실행 직전, 매칭된 활성 사진(`matched_asset_id`)을 `GET /api/assets/{id}`로 **최종 재조회**하여 아직 살아 있는지(`exists && !is_trashed`) 확인한 뒤 통과한 항목만 삭제한다.
4. **API Key 비노출 원칙**
   - 브라우저가 Immich 썸네일을 직접 요청하지 않고, `cloud-prism` 서버의 프록시 엔드포인트(`GET /api/immich/thumbnail/:asset_id`)를 통해 스트리밍한다.

---

## 2. 역검증 파이프라인 아키텍처 (`src/trash_audit.rs`)

### 2.1 1단계: 메타데이터 수집 및 경량 활성 사진 인덱스 구축 (타임라인 + 보관함 포함)
1. **휴지통 자산 수집 (`ImmichTarget::search_trashed_assets_page`)**
   - `POST /api/search/metadata` (`withDeleted: true`, `trashedAfter: "1970-01-01T00:00:00.000Z"`, `withExif: true`, `size: 500`)를 `visibility: None`과 `visibility: Some("archive")` 두 패스로 순회(미지원 파라미터로 HTTP `400`/`422` 반환 시 안전하게 스킵)하고 `id` 기준 중복 제거한다.
   - `is_trashed == true`인 항목 중 `IMAGE`만 `trashed_images`로 수집하고, `VIDEO` 등은 `skipped_videos`로 카운트한다.
2. **경량 활성 사진첩 인덱스 구축 (`ImmichTarget::search_active_images_page`)**
   - `POST /api/search/metadata` (`isTrashed: false`, `type: "IMAGE"`, `withExif: true`, `size: 500`)를 `visibility: None`과 `visibility: Some("archive")` 두 패스로 순회한다. (기존 중복 병합 로직이 Winner를 보관함 `archive`로 옮길 수 있으므로, 보관함 자산을 빠뜨리지 않도록 반드시 포함)
   - 수만 장 라이브러리에서도 TrueNAS RAM 점유를 최소화하기 위해 전체 DTO 대신 경량 `ActiveImageMeta` (`id`, `original_file_name`, `width`, `height`, `file_size`, `capture_time`, `capture_epoch`, `duplicate_id`, `format_tier`)만 보관한다.
   - 메모리 인덱스 4종 구축:
     - `active_by_id: HashMap<String, ActiveImageMeta>`
     - `active_by_duplicate_id: HashMap<String, Vec<String>>`
     - `active_by_stem: HashMap<String, Vec<String>>` (`normalize_filename_stem`, 길이 ≥ 4)
     - `active_by_time_bucket: HashMap<i64, Vec<String>>` (촬영 epoch 초를 10초 단위로 버킷팅)

### 2.2 2단계: 휴지통 사진별 후보 탐색 (제한 동시성 + 관측성 카운터)
각 휴지통 사진 `T`에 대해 우선순위대로 중복 없이 최대 5개의 활성 후보(`id != T.id`, `!is_trashed`)를 모은다. 각 후보에는 출처 태그(`CandidateSource`: `DuplicateId`, `SmartSearch`, `FilenameStem`, `CaptureTime`)를 기록한다.

1. **Immich `duplicateId` 일치**: `T.duplicate_id`가 존재하면 `active_by_duplicate_id`에서 조회.
2. **Immich Smart Search 역조회 (`POST /api/search/smart`)**:
   - 요청 본문: `{"queryAssetId": T.id, "type": "IMAGE", "isTrashed": false, "withExif": true, "size": 5}`
   - Immich 서버에 이미 저장된 CLIP 임베딩을 재활용한다.
   - HTTP `400` / `404` / `422` (임베딩 없음 또는 구버전/휴지통 ID 미지원) 시 에러로 중단하지 않고 빈 결과로 폴백한다.
   - **관측성 추적**: `smart_search_succeeded` (1건 이상 후보 반환) vs `smart_search_empty_or_unsupported` (빈 응답 또는 400/404/422) 건수를 리포트 요약에 기록해 사용자가 CLIP 역검색 작동 여부를 한눈에 확인할 수 있게 한다.
   - 반환된 자산 중 `active_by_id`에 존재하거나 `!is_trashed && normalized_asset_media_kind == "IMAGE"`인 항목만 채택한다.
3. **파일명 Stem + 촬영시각 폴백**:
   - `normalize_filename_stem(&T.original_file_name)`가 일치하는 활성 사진 중, 촬영시각이 ±24시간 이내(시간대 오차 허용)이거나 stem 길이가 16자 이상인 항목.
4. **동일 촬영시각 폴백**:
   - `asset_capture_epoch_secs(&T)`가 존재할 때 `bucket - 1 ..= bucket + 1` 범위에서 촬영시각 차이가 `<= 5초`인 항목.

- **동시성 제어**: 휴지통 사진 목록을 16건 청크 단위로 나누어 `stream::iter(...).buffer_unordered(4)`로 병렬 검증하고, 청크마다 `state.is_stopping()` 체크 및 진행률 이벤트를 발행한다. 활성 사진 썸네일 시그니처 캐시는 `Arc<tokio::sync::RwLock<HashMap<String, Option<ImageSignature>>>>`로 공유해 중복 다운로드를 방지한다.

### 2.3 3단계: 썸네일 기반 시각·색상 확정 (Pure-Rust `image`)
- `Cargo.toml` 의존성: `image = { version = "0.25", default-features = false, features = ["jpeg", "png", "webp"] }`
- `ImmichTarget::fetch_thumbnail_bytes(asset_id)`로 `GET /api/assets/{id}/thumbnail?size=thumbnail`을 조회한다.
- **시그니처 추출 (`decode_image_signature(&[u8]) -> Option<ImageSignature>`)**:
  - 디코딩된 썸네일 크기 `(width, height)`로 종횡비 `aspect_ratio = width as f64 / height as f64` 계산.
  - **dHash (64-bit)**: 9×8 그레이스케일 리사이즈(`Triangle`) 후 가로 인접 픽셀 비교(`p[x] < p[x+1]`)로 64비트 해시 생성.
  - **RGB 3채널 정규화 벡터 (`16×16×3 = 768차원`) + 원시 RGB 평균차용 배열**:
    - 16×16 RGB8 리사이즈(`Triangle`) 후 768개 채널 값(`0.0..=1.0`)을 보관하고, 평균 0·단위 노름으로 정규화(Zero-mean Unit-norm)한 벡터를 생성한다.
    - 두 정규화 벡터의 내적이 곧 **RGB 3채널 피어슨 상관계수(`rgb_correlation`, `-1.0..=1.0`)**가 되며, 원시 RGB 픽셀의 평균 절대 오차 **`color_mae` (`0.0..=1.0`)** 및 채도 차이 **`chroma_mae` (`0.0..=1.0`, 각 픽셀의 `(R-G, G-B, B-R)` 차이 평균)**를 함께 계산한다.
    - 단색 이미지 등 표준편차가 거의 0(`< 1e-6`)인 경우 0 나눗셈/`NaN`을 방지하고 `rgb_correlation = 0.0` 처리해 안전하게 `needs_review`로 보낸다.
- **비교 지표 (`VisualSimilarity`)**:
  - `dhash_distance: u32` (`0..=64`)
  - `rgb_correlation: f32` (`-1.0..=1.0`, UI 표시 시 `0.0..=1.0` 클램프)
  - `chroma_mae: f32` (`0.0..=1.0` — 컬러 원본 vs 흑백/강한 색보정 구분)
  - `aspect_ratio_diff: f64` (`|ar_a - ar_b| / max(ar_a, ar_b)`)
- **최적 후보 선택**: 모든 후보의 `VisualSimilarity`를 계산해 `rgb_correlation`이 가장 높은 후보(동점 시 `dhash_distance` 최소, `chroma_mae` 최소)를 대표 매치로 선정한다.

### 2.4 4단계: 3단계 최종 판정 기준 (`TrashAuditVerdict`)

**화질 역전 가드 정의**:
- `trashed_pixels = trashed.width * trashed.height`, `matched_pixels = matched.width * matched.height` (둘 다 `> 0`일 때 비교)
- `resolution_downgrade = trashed_pixels > 0 && matched_pixels > 0 && (trashed_pixels as f64) > (matched_pixels as f64) * 1.15` (휴지통 사진이 보관본보다 픽셀 수 15% 초과)
- `raw_downgrade = format_quality_tier(&trashed.original_file_name) == 4 && format_quality_tier(&matched.original_file_name) < 4` (휴지통이 RAW 원본인데 보관본이 일반 포맷)

| 판정 (`verdict`) | 조건 | 자동 일괄 영구 삭제 여부 |
| :--- | :--- | :---: |
| **`safe_duplicate`** (중복 확인됨) | 다음 **모두** 충족:<br>1) 휴지통·후보 썸네일 모두 정상 디코딩<br>2) `dhash_distance <= 6`<br>3) `rgb_correlation >= 0.96`<br>4) `chroma_mae <= 0.08` (컬러↔흑백·강한 필터 차단)<br>5) `aspect_ratio_diff <= 0.05` (크롭본 차단)<br>6) `!resolution_downgrade && !raw_downgrade` (화질 역전 차단) | O (2단계 실행 시 최종 생존 재확인 후 삭제) |
| **`needs_review`** (확인 필요) | `safe_duplicate`가 아니면서 다음 중 하나:<br>1) 휴지통 썸네일 조회/디코딩 실패<br>2) 시각 유사도는 통과했으나 **화질 역전(`resolution_downgrade`/`raw_downgrade`)**·**크롭(`aspect_ratio_diff > 0.05`)**·**색감 차이(`chroma_mae > 0.08`)**로 강등 (구체 사유 기록)<br>3) 중간 유사도 구간(`dhash_distance <= 14` 또는 `rgb_correlation >= 0.85`)<br>4) `duplicateId`가 일치하는 활성 후보가 있으나 시각 기준 미달 | X (자동 삭제 제외 · 좌우 비교 후 직접 삭제/복원) |
| **`no_match`** (유사본 없음 · 단독 삭제본) | 활성 후보가 없거나, 최고 후보가 `dhash_distance > 14 && rgb_correlation < 0.85` (사용자가 직접 삭제한 단독 사진일 수 있으므로 자동 삭제에서만 제외하고, 단건 `[영구 삭제]`/`[복원]`으로 자유롭게 처리 가능. Smart Search 1위 후보가 있다면 참고용으로 우측에 함께 표시) | X (자동 삭제 제외 · 직접 삭제/복원) |

---

## 3. 데이터 모델 · 영속 저장 · API 설계

### 3.1 리포트 모델 및 저장 (`src/trash_audit.rs`, `src/state.rs`)
- 저장 경로: `db_path` 상위 디렉터리의 `trash_audit_report.json` (예: `/data/trash_audit_report.json`, `.tmp` 작성 후 원자적 `rename`).
- `AppState`에 `pub trash_audit_report: RwLock<Option<TrashAuditReport>>` 추가, 기동 시 파일이 있으면 자동 로드한다.
- 주요 필드:
  - `TrashAuditSummary`: `total_trashed_images`, `skipped_videos`, `safe_duplicate`, `needs_review`, `no_match`, `pending_safe_duplicate`, `deleted_count`, `restored_count`, `smart_search_hits`, `smart_search_fallback`
  - `TrashAuditReport`: `generated_at`, `immich_url`, `summary: TrashAuditSummary`, `entries: Vec<TrashAuditEntry>`
  - `TrashAuditEntry`:
    - `trashed: TrashAuditAssetSummary` (`id`, `original_file_name`, `width`, `height`, `file_size`, `capture_time`, `duplicate_id`)
    - `matched: Option<TrashAuditAssetSummary>`
    - `verdict: TrashAuditVerdict` (`safe_duplicate` | `needs_review` | `no_match`)
    - `resolution: TrashAuditResolution` (`pending` | `deleted` | `restored`)
    - `match_source: Option<String>` (`duplicate_id` | `smart_search` | `filename_stem` | `capture_time`)
    - `dhash_distance: Option<u32>`
    - `similarity_score: Option<f32>` (`0.0 ~ 1.0`)
    - `chroma_mae: Option<f32>`
    - `aspect_ratio_diff: Option<f64>`
    - `reason: String`

### 3.2 REST API 엔드포인트 (`src/web.rs`)
1. **기존 `POST /api/jobs/repair` 확장**:
   - `RepairMode::AuditImmichTrash` (`"audit_immich_trash"`) 추가.
   - `dry_run: true`: 전체 역검증 스캔 수행 후 리포트 저장(삭제 없음).
   - `dry_run: false`:
     - 이미 저장된 리포트에 `verdict == SafeDuplicate && resolution == Pending` 항목이 있고 `limit` 미지정이면 **기존 리포트의 안전 항목을 대상으로 바로 최종 생존 재확인 후 100건 단위 영구 삭제** 수행(사용자가 확인한 바로 그 집합만 신속·안전 삭제).
     - 저장된 리포트가 없으면 전체 역검증 스캔 후 `SafeDuplicate` 항목을 영구 삭제한다.
2. **`GET /api/trash-audit/report`**:
   - 최신 `TrashAuditReport` JSON 반환 (없으면 `{"report": null}`).
   - `GET /api/status`의 `repair_info`에는 경량 `trash_audit_summary`만 포함(전체 `entries` 배열은 폴링 페이로드에서 제외).
3. **`GET /api/immich/thumbnail/:asset_id`**:
   - `asset_id` 형식 검증(영숫자/`-`/`_`만 허용, 경로 탈출 차단).
   - 서버 측 `ImmichTarget::fetch_thumbnail_bytes` 호출 후 원본 `Content-Type`과 `Cache-Control: private, max-age=300` 헤더로 반환.
4. **`POST /api/trash-audit/action`**:
   - 요청: `{ "asset_id": "<uuid>", "action": "restore" | "delete" }`
   - **동시성 잠금**: `*state.job_state.read().await != JobState::Idle`이면 `409 Conflict`를 반환해 일괄 작업과의 상태 경합을 방지한다.
   - 단일 자산에 대해 즉시 `restore_trashed_assets` 또는 `delete_assets(force: true)` 실행.
   - 성공 시 메모리·디스크 리포트의 해당 항목 `resolution`과 `summary` 카운트를 갱신하고 업데이트된 항목 + 요약을 반환.

---

## 4. 웹 대시보드 UI (`src/ui.html`)

- `#repairToolsCard` 내 **5번 카드 (`#trashAuditCard`) — 요약 & 진입점 전용**:
  - **상단 버튼**:
    - `1단계: 휴지통 중복 패자 역검증 스캔 (Dry-Run)` → `startRepairJob('audit_immich_trash', true)`
    - `2단계: '중복 확인됨' 항목만 일괄 영구 삭제` → 삭제 예정 건수 확인 대화상자(`confirm`) 후 `startRepairJob('audit_immich_trash', false)`
    - `비교 리포트 열기 (N건)` (`#btnOpenTrashAuditModal`, `btn-primary`, 스캔 리포트가 없으면 비활성) → `#trashAuditModal` 수동 열기
  - **요약 배지 바 (`#trashAuditSummaryBar`)**: `GET /api/status`의 경량 `repair_info.trash_audit_summary`만으로 즉시 렌더링(`스캔 사진 N건 · 중복 확인 X건 · 확인 필요 Y건 · 유사본 없음(단독) Z건 · 동영상 제외 V건 · CLIP 조회 S건 / 폴백 F건`). 분류 배지 클릭 시 해당 필터가 선택된 상태로 모달을 바로 연다.
- **대형 비교 리포트 모달 (`#trashAuditModal` / `#trashAuditPanel`) — 독립 내부 스크롤**:
  - `width: min(1240px, 94vw)`, `height: min(88vh, 920px)`의 3단 Flex 구조(고정 헤더 + 고정 요약/필터 바 + 내부 스크롤 목록). 모달이 열리면 배경 스크롤을 잠그고, `Esc` / 배경 클릭 / 닫기 버튼으로 닫는다.
  - **지연 로드(Lazy Load)**: 모달이 닫혀 있을 때는 `/api/trash-audit/report`를 호출하지 않고, 모달을 열 때 캐시가 없거나 요약 키가 바뀐 경우에만 로드한다. 모달이 열려 있는 동안 일괄 삭제 등으로 리포트 요약 키가 바뀌면 자동 재조회한다.
  - **고정 헤더**: 리포트 제목 + 생성 시각, `2단계: '중복 확인됨' 일괄 영구 삭제`, `새로고침`, `닫기 (Esc)` 버튼.
  - **필터 탭**: `확인 필요 (Y)` · `유사본 없음 (Z)` · `중복 확인됨 (X)` · `전체 (N)` (초기 선택: 확인 필요 > 0이면 `확인 필요`, 아니면 `유사본 없음`, 둘 다 0이면 `중복 확인됨`; 필터 전환 시 모달 내부 스크롤 최상단 초기화).
  - **내부 스크롤 비교 목록**: 페이지당 30건 렌더링 + `더 보기` 버튼, `112×112px` 확대 썸네일(`<img loading="lazy" src="/api/immich/thumbnail/...">`), 각 항목 카드:
    - **좌측(휴지통)**: 썸네일 + 파일명 + 해상도·용량·촬영일 + Immich 링크
    - **중앙**: 판정 배지 + 유사도(`98.4%`, `dHash 2/64`, `색상차 0.01`, `국소차`, `비율차`) + 매칭 경로 + 사유
    - **우측(사진첩 보관본)**: 썸네일 + 파일명 + 해상도·용량·촬영일 + Immich 링크 (없으면 "유사한 보관본 없음 — 직접 삭제한 단독 사진일 수 있음" 표시)
    - **개별 액션**: 모든 분류(`safe_duplicate`, `needs_review`, `no_match`)에서 중복 존재 여부와 무관하게 **`[사진첩으로 복원]`** / **`[영구 삭제]`** 버튼 모두 자유롭게 동작 (처리 완료 시 `복원됨` / `영구 삭제됨` 배지로 전환, 모든 문자열 `escapeHtml` 적용)

---

## 5. 오류 처리 및 테스트 전략

### 5.1 오류 처리
- `POST /api/search/smart`가 400/404/422를 반환해도 스캔을 중단하지 않고 폴백 후보로 진행하며 `smart_search_fallback` 카운터에 반영한다.
- `visibility: Some("archive")` 쿼리가 HTTP 400/422를 반환해도(구버전/권한 미지원) 타임라인 결과만으로 안전하게 계속 진행한다.
- `state.is_stopping()` 체크를 스캔 청크 루프와 삭제 청크 루프 모두에 넣어 안전 일시정지를 지원한다.
- 2단계 영구 삭제 중 개별 `GET /api/assets/{matched_id}` 조회가 통신 오류로 실패하거나 `is_trashed == true`로 바뀌어 있으면 해당 항목은 삭제를 **보류(스킵)**한다.

### 5.2 테스트 계획
1. **단위 테스트 (`src/trash_audit.rs`)**:
   - 동일 컬러 이미지 재인코딩(PNG ↔ JPEG) → `SafeDuplicate` 판정.
   - 컬러 원본 vs 흑백 변환본 → `chroma_mae > 0.08`로 `NeedsReview` 강등.
   - 휴지통 고해상도(4032×3024) vs 보관본 저해상도(800×600) → `resolution_downgrade`로 `NeedsReview` 강등.
   - 휴지통 RAW(`.dng`) vs 보관본 `.jpg` → `raw_downgrade`로 `NeedsReview` 강등.
   - 크롭된 이미지(종횡비 > 5% 차이) → `NeedsReview` 강등.
   - 단색 이미지(표준편차 0) → `NaN` 없이 안전하게 `NeedsReview` 판정.
   - 서로 다른 패턴 이미지 → `NoMatch` 판정.
   - 썸네일 디코딩 실패(손상 바이트) → `NeedsReview` 판정.
2. **통합 테스트 (`wiremock`, `tests/pipeline_integration_test.rs` & `src/web.rs`)**:
   - 휴지통 이미지 3건(동일 복제본 / 크롭본 / 단독 사진) + 보관함(`archive`) 생존 짝 1건 + 동영상 1건 모킹 → Dry-Run 결과 및 리포트 JSON 영속화 검증.
   - 2단계 영구 삭제 실행 시: `safe_duplicate`의 짝 생존 재조회(`GET /api/assets/{matched_id}`) 후 `DELETE /api/assets` (`force: true`)에 안전 확인된 항목만 포함되는지 검증 (짝이 갑자기 휴지통으로 간 경우 삭제 보류 검증 포함).
   - `GET /api/immich/thumbnail/:id` 프록시 정상 응답 및 경로 탈출(`..`) 차단 검증.
   - `POST /api/trash-audit/action` 단건 복원(`restore`)·삭제(`delete`)·`Idle` 아닐 때 `409 Conflict` 차단 및 리포트 상태 갱신 검증.
