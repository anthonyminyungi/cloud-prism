# Cloud Prism (`mybox-immich-sync`)

TrueNAS SCALE 환경에 최적화된 **멀티 클라우드(네이버 MYBOX · Google Takeout 포토/드라이브) → NAS(Immich · Nextcloud) 자동 분류 이주, 검증 기반 사후 삭제(Deferred Delete), 마이그레이션 사후 보정 및 실행 이력 관리를 지원하는 단일 Rust(`axum`) 웹 앱 & CLI 컨테이너**입니다.

---

## 주요 기능

### 1. 내장형 3단계 안전 워크플로우 웹 대시보드 (`:3080`)

- 별도의 프론트엔드 컨테이너 없이 단일 Rust 바이너리에 반응형 한국어 대시보드(다크/라이트 테마)를 내장했습니다.
- 컨테이너 기동 시 **`Idle`(대기 상태)** 로 시작하며, **`[연동 설정]` → `[동기화]` → `[클라우드 정리]`** 순으로 필수 타겟(`Immich`)과 데이터 소스 연결이 확인된 경우에만 작업 탭이 활성화됩니다.
- **테스트 범위 제한**: 대량 이주 전 `1개`, `5개`, `20개`, `100개`, `전체` 단위로 샘플 스캔·동기화를 실행해 안전하게 동작을 검증할 수 있습니다.
- **공통 하단 3-탭 실행 콘솔 (`실시간 로그` · `작업 이력` · `실패 항목`)**:
  - **SSE(`GET /api/events`)** 로 진행률(%), 초당 처리 속도, 현재 파일명 및 실시간 로그를 스트리밍합니다(진행 이벤트 250ms 스로틀링, 민감한 URL 쿼리스트링 자동 마스킹).
  - 모든 이벤트 로그(최근 2,000건)와 작업 실행 이력(최근 200건, 트리거 `web`/`cli`/`scheduler`, 상태 `completed`/`stopped`/`failed`/`interrupted`)을 SQLite에 영구 저장하여 브라우저·컨테이너 재시작 후에도 조회할 수 있습니다. 비정상 종료 시 미완료 실행은 기동 시 자동으로 `interrupted`로 복구됩니다.
  - 로그 콘솔은 `전체` / `경고·오류` 레벨 필터를 지원합니다.

### 2. Zero-Env 배포 & `/data` 영구 저장

- 복잡한 환경변수 주입 없이 포트(`3080`)와 `/data` 볼륨만 마운트해 기동할 수 있습니다.
- **`[연동 설정]`** 탭에서 서비스별 개별 카드 단위로 저장 및 연결 확인을 수행할 수 있습니다.
  - **필수 타겟**: Immich (URL, API Key)
  - **선택 타겟**: Nextcloud WebDAV (사용 여부 토글, 자체 서명 HTTPS 및 HTTP→HTTPS 자동 폴백 지원, 상위 루트 폴더 설정)
  - **데이터 소스**: 네이버 MYBOX (PAT 토큰), Google 포토 · 드라이브 (Google Takeout ZIP)
  - **엔진 옵션**: 동시 워커 수(`concurrency`), API 요청 제한(`rate_limit_rps`), 자동 동기화 주기(`sync_interval_minutes`)
- 설정은 `/data/settings.json`에 저장(Unix `0600` 소유자 전용 권한 자동 적용)되며, 비밀번호·토큰 원문은 브라우저로 다시 노출되지 않습니다.
- **동적 자동 스케줄러**: 웹 UI에서 자동 동기화 주기를 변경하면 컨테이너 재시작 없이 즉시 백그라운드 타이머에 반영됩니다(원격 삭제 제외, 일회성 로컬 아카이브인 `takeout` 제외).

### 3. 확장자 · Magic Bytes 자동 라우팅 (`TargetRouter`) & 소스별 분리

- **사진·동영상 · RAW · 라이브포토 아카이브** (`.jpg`, `.heic`, `.png`, `.dng`, `.mp4`, `.mov`, `livephoto.zip`, `.(null)` 등): **Immich**로 이주합니다.
  - `bulk-upload-check` SHA-1 중복 사전 검사로 중복 업로드를 스킵하고, 촬영/생성 시각(`createdAt asc`) 오래된 순으로 처리합니다.
  - `.livephoto.zip` / `.(null)` 등 비정상 확장자 파일은 Magic Bytes 검사를 통해 원본 미디어 확장자 및 라이브포토(사진+영상)를 자동 복원합니다.
- **일반 문서·파일** (`.pdf`, `.docx`, `.xlsx`, `.hwp`, `.hwpx`, `.zip`, 드라이브 `.json` 등): Nextcloud 활성화 시 원본 폴더 트리와 수정 시각(`X-OC-MTime`)을 보존하여 소스별 전용 루트(`/MyBox/...`, `/GoogleDrive/...`)로 이주합니다. 동일 경로 내 파일명 충돌 시 자동으로 고유 이름을 부여합니다.

### 4. Google 포토 · 드라이브 통합 이주 (Google Takeout & 누락 점검/보충)

- **다양한 아카이브 입력**: 브라우저 다중 드래그앤드롭 업로드(`.part` 원자적 저장 + ZIP 무결성 검증), 다운로드 링크 직접 가져오기(`POST /api/takeout/fetch-url`), NAS 폴더(`/data/takeout`) 직접 마운트를 모두 지원합니다.
- **분할 ZIP 인식 및 무결성 경고**: 분할된 다중 `.zip` 아카이브의 Central Directory 인덱스를 메모리에 캐싱하고, 다른 분할 파일에 나뉘어 들어간 `.json` 메타데이터 사이드카까지 추적해 원본 촬영 시각·위치·설명·즐겨찾기를 복원합니다. 분할 번호 누락 시 UI에서 경고를 표시합니다.
- **안전한 로컬 ZIP 정리**: 로컬 ZIP 자동 삭제(`takeout_auto_delete_zips`)는 기본 비활성화되어 있으며, UI에서 개별 삭제 또는 전체 수동 정리를 지원합니다. 자동 삭제를 활성화한 경우에도 Nextcloud가 비활성화된 상태에서 문서가 포함되어 있으면 원본 ZIP 자동 삭제를 보류해 문서 유실을 방지합니다.
- **Takeout 누락 점검 및 안전 보충 (`Takeout Reconcile`)**:
  - 로컬 Takeout ZIP 전체를 스캔·해싱하여 Immich/Nextcloud 실존 여부를 전수 대조합니다(Google Photos 앨범 사본 자동 중복 제거, 휴지통/실패 동영상 폴더 제외, 중복 병합 승자 커버 인식).
  - 1단계 Dry-Run 리포트(`/data/takeout_reconcile_report.json`)의 ZIP 시그니처가 일치하면 2단계 안전 보충 시 재해싱 없이 누락 항목만 빠르게 업로드합니다.
  - Immich 휴지통에 들어가 있는 항목은 비교 리포트 모달에서 단건으로 즉시 복원할 수 있습니다.

### 5. 마이그레이션 사후 보정 도구 (Post-Migration Repair Suite)

`[동기화]` 탭 하단의 **사후 보정 및 핀포인트 이동** 패널(및 CLI `repair` 명령)에서 마이그레이션 후 품질·정합성을 정밀하게 정리할 수 있습니다.

1. **Nextcloud 내 `livephoto.zip` · `(null)` 자동 복구 (`anomalies`)**
   - Nextcloud로 잘못 분류되었던 라이브포토 압축 파일이나 `(null)` 확장자 파일을 Magic Bytes로 판별해 LIVE 배지 결합 및 확장자 복원 후 Immich로 이주합니다.
2. **Immich 특정 앨범 → Nextcloud 원래 폴더 핀포인트 이동 (`stage_gdrive_to_album` → `album_to_nextcloud`)**
   - 1단계로 Google Drive 폴더 출신 이미지를 Immich 지정 앨범(기본 `to-nextcloud`)에 자동 수집하고, 사용자가 Immich에서 남길 사진만 앨범에서 제외한 뒤 2단계로 나머지 항목을 Nextcloud 원래 폴더 경로로 이동합니다.
3. **Immich 중복 사진 스마트 병합 (`immich_duplicates`) + 비교 리포트 모달**
   - 포맷 등급(`RAW > HEIC > PNG > JPG`)과 해상도(5% 이내 동등) 기준으로 최적 원본(Winner)을 보호하고, 품질·EXIF가 동등하고 용량 차이가 5% 이내인 경우 아이폰 원본 파일명(`IMG_1234.*`)을 우선 유지합니다. 촬영일·앨범·GPS·태그·설명·라이브포토 메타데이터를 통합한 뒤 패자(Loser)를 휴지통으로 이동합니다.
   - **다중 시각·안전 가드**: 연사 메타데이터 가드(촬영시각·연번 파일명), 0-시프트 8×8 국소 패치(`128×128`), 상위 2% 미세 변화(`p98_luma_diff`), 2차 고해상도 프리뷰 정밀 비교, 동영상 재생시간/썸네일 Fail-Closed, 스택 보호 가드를 통과한 항목만 자동 병합합니다.
   - 보류된 그룹은 **비교 리포트 모달**(`/data/duplicate_merge_report.json`)에서 썸네일을 좌우 비교한 뒤 단건 수동 병합·스택 묶기하거나 Immich 중복 해제할 수 있습니다.
   - **연사(연속 촬영) 자동 판별 및 Immich 스택 묶기 (`immich_burst_stack`)**: 촬영시각·연번 연속성(15초 이내), 비동일성(미세 변화), 인접 프레임 시각 유사성을 모두 만족하는 연속 촬영 그룹은 `연사 후보`로 분류됩니다. 비교 모달에서 단건 **`[스택으로 묶기]`** 또는 **`[연사 일괄 스택]`** 실행 시 기존 Winner를 대표(커버)로 하고 시간순 정렬해 `POST /api/stacks`로 묶은 뒤 Immich 중복 목록에서 해제합니다.
   - **비공식 Opt-in 아이폰 파일명 DB 직접 흡수 (`enable_immich_db_rename`)**: Immich 공식 API가 `originalFileName` 수정을 지원하지 않으므로, `[연동 설정]`의 Immich 카드 하단 **비공식 · 실험적** 섹션에서 PostgreSQL 연결 URL을 등록하고 권한·Immich API `(id, checksum)` 일치 검증을 통과한 경우에만 검증 통과 패자의 `IMG_<4~5자리>` stem을 Winner 확장자 그대로 DB `originalFileName`에 흡수합니다.
     - DB가 미확인 또는 접근 불가 상태면 3단계 Dry-run/병합 실행 버튼이 사전 차단되며(DB를 쓰지 않는 단건 `Immich 중복 해제`는 항상 허용), 컨테이너 재시작 후에는 자동 검증 또는 `[저장 및 DB 수정 권한 확인]` 통과 시 재활성화됩니다.
     - TrueNAS SCALE Docker 내부망 연결 시 보통 `?sslmode=disable`이 필요하며, CLI(`mybox-sync repair --merge-duplicates`)는 `ENABLE_IMMICH_DB_RENAME=true` 및 `IMMICH_DB_URL` 환경변수로 제어합니다.
     - 디스크 원본(`originalPath`)과 Live Photo 동반 `.MOV`의 파일명은 직접 수정하지 않으며, 모든 변경 이력은 `/data/immich_filename_rollback.jsonl`에 기록됩니다. 디스크 물리 파일명까지 동기화하려면 병합 완료 후 Immich 관리자 메뉴(`Administration > Jobs > Storage Template Migration`)를 수동 실행하세요.
4. **Immich 로딩 오류 자산 진단·복구 (`immich_broken_assets`) & 휴지통 `.MOV` 선별 복원 (`restore_trashed_movs`)**
   - 썸네일 로딩에 실패한 자산 중 `.heic`/`.jpg`로 위장된 MYBOX 라이브포토 ZIP을 추출·재업로드(또는 기존 정상본에 라이브포토 영상 연결)합니다. 정상 중복본이 없는 단독 깨진 파일은 삭제하지 않고 `broken-assets` 앨범에 격리합니다.
   - Immich 휴지통에 들어간 라이브포토 동반 `.MOV` 영상만 선별적으로 복원할 수 있습니다.
5. **Immich 휴지통 중복 패자 역검증 및 안전 영구 삭제 (`audit_immich_trash`) + 비교 리포트 모달**
   - 휴지통 이미지(`IMAGE`)에 대해 활성 사진첩(타임라인+보관함)에 동등 이상 화질의 원본이 살아 있는지 엄격 시각 기준(dHash · RGB 상관 · 색상 MAE · 8×8 국소 패치 · p98 · 2차 고해상도 프리뷰 · 연사 가드)으로 역검증합니다.
   - 2단계 일괄 영구 삭제는 `중복 확인됨(safe_duplicate)` 이미지만 대상으로 하며 동영상(`VIDEO`)은 자동 삭제에서 제외됩니다.
   - **비교 리포트 모달**(`/data/trash_audit_report.json`)에서 `검토 필요`와 `유사본 없음(단독 삭제본)`을 포함한 모든 항목을 좌우 비교 후 단건 영구 삭제하거나 사진첩으로 복원할 수 있습니다.

### 6. 100% 타겟 재검증 후 원격 클라우드 정리 (`[클라우드 정리]` / `delete` 모드)

- 동기화(`sync`) 단계에서는 절대 원격 클라우드 원본을 삭제하지 않습니다.
- **`[클라우드 정리]`** 탭에서 1단계 Dry-run 시뮬레이션 후 2단계 실행 시, 삭제 직전 Immich 500건 단위 벌크 해시 검증(`check_bulk_hashes`) 및 Nextcloud 파일 크기(`HEAD Content-Length`)를 100% 재검증한 뒤 통과한 파일만 원격 클라우드 휴지통으로 이동합니다.
- **`타겟(Immich·Nextcloud)에서 이미 직접 삭제한 항목도 함께 정리`** (`--include-target-deleted`) 옵션을 통해, 백업 완료 후 NAS에서 사용자가 직접 지운 항목도 원격 클라우드에서 함께 정리할 수 있습니다.

### 7. TrueNAS SCALE & ZFS 프로덕션 하드닝

- **제로-버퍼링 스트리밍 업로드**: `tokio_util::io::ReaderStream` + `reqwest::Body::wrap_stream` 기반으로 대용량 4K 동영상도 전체 메모리에 적재하지 않고 저메모리로 스트리밍 업로드합니다.
- **하이브리드 임시 저장소 (`tmpfs` 2GB + 디스크 폴백)**: 256MB 미만 파일은 `/tmp/mybox_sync`(`tmpfs` RAM 디스크)에서 처리해 ZFS CoW 마모를 줄이고, 256MB 이상 대용량 파일이나 `tmpfs` 공간 부족 시 `/data/.tmp_sync`로 자동 우회합니다. `TempFileGuard`(RAII)가 작업 종료 시 즉시 임시 파일을 삭제하며, 기동 시 이전 비정상 종료 잔여 임시 파일을 자동 청소합니다.
- **소스 vs 내부 LAN 타겟 `RateLimiter` 분리**: 외부 클라우드 API는 설정된 `rate_limit_rps`를 엄격히 준수하고, 내부 LAN의 Immich/Nextcloud는 최소 50 RPS 이상의 별도 고속 리미터로 동작합니다.
- **네트워크 · 동시성 안전장치**: HTTP 연결(15초)·TCP Keepalive(30초)·다운로드 스트림 청크당 읽기 타임아웃(60초)을 적용하고, 배경 작업·단건 복원/삭제·Takeout ZIP 업로드 간 상호배제(`409 Conflict`) 가드를 통해 상태 충돌을 방지합니다.

---

## TrueNAS SCALE 실행 방법

```bash
docker compose up -d --build
```

컨테이너 기동 후 브라우저에서 `http://<TrueNAS-IP>:3080`으로 접속하여 **`[연동 설정]`** 탭에서 타겟(Immich / Nextcloud)과 소스(MYBOX / Google Takeout)의 **`[저장 및 연결 확인]`**을 완료하면 **`[동기화]`** 및 **`[클라우드 정리]`** 탭이 활성화됩니다.

### `/data` 볼륨 저장 파일

| 경로 | 용도 |
| --- | --- |
| `/data/sync_state.db` | SQLite WAL 체크포인트 DB (`folders`, `files`, `event_logs`, `job_runs`) |
| `/data/settings.json` | 웹 UI에서 저장한 연동 설정 및 엔진 옵션 (Unix `0600`) |
| `/data/takeout/` | Google Takeout `.zip` 아카이브 기본 보관 경로 |
| `/data/.tmp_sync/` | 256MB 이상 대용량 파일 또는 `tmpfs` 부족 시 디스크 임시 폴더 |
| `/data/duplicate_merge_report.json` | Immich 중복 병합 Dry-Run/실행 비교 리포트 |
| `/data/immich_filename_rollback.jsonl` | 비공식 Immich DB `originalFileName` 변경 롤백용 JSONL 로그 |
| `/data/trash_audit_report.json` | Immich 휴지통 역검증 비교 리포트 |
| `/data/takeout_reconcile_report.json` | Takeout 누락 점검·보충 리포트 |

### 선택 환경변수 (`.env.example` 참고)

웹 대시보드에서 모든 연동 정보를 입력할 수 있으며, 초기 기본값을 환경변수로 주입할 때만 사용합니다.

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `PORT` | `3080` | 웹 대시보드 및 REST/SSE 서버 포트 |
| `DB_PATH` | `/data/sync_state.db` | SQLite 체크포인트 및 로그 DB 경로 |
| `TMP_DIR` | `/tmp/mybox_sync` | RAM(`tmpfs`) 임시 처리 경로 |
| `TAKEOUT_DIR` | `/data/takeout` | Google Takeout `.zip` 디렉터리 |
| `CONCURRENCY` | `3` | 동시 파일 처리 워커 수 |
| `RATE_LIMIT_RPS` | `5.0` | 외부 클라우드 API 초당 요청 제한 |
| `MAX_RETRIES` | `3` | 실패 항목 최대 재시도 횟수 |
| `SYNC_INTERVAL_MINUTES` | `0` | 주기적 자동 증분 스캔·동기화 주기(분, `0`=수동 전용) |
| `ENABLE_IMMICH_DB_RENAME` | `false` | (비공식 Opt-in) 3단계 중복 병합 시 Immich DB `originalFileName` 직접 흡수 활성화 |
| `IMMICH_DB_URL` | `""` | (비공식 Opt-in) Immich PostgreSQL 연결 URL (예: `?sslmode=disable`) |

---

## CLI 서브커맨드

컨테이너 내부 또는 로컬 빌드 바이너리(`mybox-sync`)에서 CLI 배치 실행도 동일하게 지원합니다.

```bash
# 웹 대시보드 서버 기동 (기본값)
mybox-sync serve --port 3080

# 스캔 및 동기화 (--source: mybox | takeout | gdrive, --limit N 으로 샘플 테스트 가능)
mybox-sync auto --source mybox
mybox-sync scan --source mybox --limit 20
mybox-sync sync --source takeout

# 타겟 재검증 후 원격 클라우드 휴지통 이동
mybox-sync delete --source mybox --dry-run
mybox-sync delete --source mybox --include-target-deleted

# 체크포인트 통계 테이블 출력
mybox-sync status --source mybox

# 사후 보정 및 역검증 작업
mybox-sync repair --album to-nextcloud                      # Nextcloud 이상 파일 복구 + 앨범 핀포인트 이동
mybox-sync repair --merge-duplicates --dry-run              # Immich 중복 스마트 병합 미리보기
mybox-sync repair --stack-bursts --dry-run                  # Immich 연사 후보 분석 미리보기
mybox-sync repair --stack-bursts                            # Immich 연사 후보 일괄 스택 및 중복 해제
mybox-sync repair --audit-trash --dry-run                   # Immich 휴지통 중복 패자 역검증 스캔
mybox-sync repair --reconcile-takeout --dry-run             # Takeout ZIP 누락 점검 미리보기
```

---

## 주요 HTTP / SSE API

| 엔드포인트 | 설명 |
| --- | --- |
| `GET /` | 내장 한국어 웹 대시보드 HTML |
| `GET /api/status` | 현재 작업 상태, 소스별 통계, 연결 상태, Takeout/사후 보정 요약 조회 |
| `GET /api/events` | 실시간 로그 및 진행률 SSE 스트림 |
| `GET /api/logs`, `GET /api/job-runs` | 영구 저장된 이벤트 로그(레벨·run_id 필터) 및 작업 실행 이력 조회 |
| `POST /api/settings`, `POST /api/connections/test` | 설정 영구 저장 및 서비스 연결 테스트 |
| `POST /api/jobs/start`, `POST /api/jobs/stop`, `POST /api/jobs/retry-failed` | 스캔/동기화/삭제 작업 제어 및 실패 항목 재시도 |
| `POST /api/jobs/repair` | 사후 보정 작업 실행 (`anomalies`, `stage_gdrive_to_album`, `album_to_nextcloud`, `immich_duplicates`, `immich_burst_stack`, `immich_broken_assets`, `restore_trashed_movs`, `audit_immich_trash`, `takeout_reconcile`, `all`) |
| `GET /api/duplicate-merge/report`, `POST /api/duplicate-merge/action` | Immich 중복 병합 비교 리포트 조회 및 단건 병합/중복 해제 |
| `GET /api/trash-audit/report`, `POST /api/trash-audit/action` | Immich 휴지통 역검증 리포트 조회 및 단건 영구 삭제/복원 |
| `GET /api/immich/thumbnail/:asset_id` | 비교 모달용 Immich 썸네일 보안 프록시 |
| `POST /api/takeout/upload`, `POST /api/takeout/fetch-url`, `POST /api/takeout/path` | Takeout ZIP 업로드, URL 직접 다운로드, 경로 변경 |
| `DELETE /api/takeout/archives/:filename`, `POST /api/takeout/cleanup` | 로컬 Takeout ZIP 개별/일괄 수동 정리 |
| `GET /api/takeout/reconcile-report`, `POST /api/takeout/reconcile-restore` | Takeout 누락 점검 리포트 조회 및 휴지통 항목 단건 복원 |

---

## 프로젝트 구조

```text
src/
├── main.rs               # CLI(clap) 및 웹 서버 진입점
├── config.rs             # 환경변수 · /data/settings.json 설정 및 URL 정규화
├── state.rs              # 런타임 상태, SSE 브로드캐스트, JobRunGuard, 로그 영구화
├── db.rs                 # SQLite WAL (SeaORM/sqlx) 체크포인트 · 로그 · 실행 이력 DB
├── router.rs             # 확장자 · Magic Bytes 분류, 라이브포토/(null) 감지
├── limiter.rs            # 토큰 버킷 RateLimiter 및 지수 백오프 재시도
├── pipeline/             # 스캔/동기화/삭제 파이프라인, 사후 보정 및 중복·연사 스택 엔진
│   ├── mod.rs             # SyncPipeline (스캔/동기화/삭제/자동 스케줄러)
│   ├── duplicate_merge.rs # Immich 중복 스마트 병합 · 연사 일괄 스택 파이프라인
│   ├── repair_immich.rs   # Immich 깨진 자산 복구 · 휴지통 .MOV 복원
│   └── repair_nextcloud.rs # Nextcloud 이상 파일 복구 · 앨범 핀포인트 이동
├── duplicate_merge.rs    # Immich 중복 병합 리포트 및 단건 병합/스택/해제
├── visual.rs             # 공용 시각 시그니처, 8×8 패치 정밀 비교, 연사 시퀀스 판별
├── trash_audit.rs        # Immich 휴지통 시각 역검증 및 안전 영구 삭제/복원
├── takeout_reconcile.rs  # Google Takeout ZIP 전수 대조 및 누락 안전 보충
├── web.rs                # Axum REST/SSE 라우터 및 핸들러
├── ui/                   # 내장 웹 대시보드 UI 에셋 (컴파일 타임 include_str! 조립)
│   ├── index.html        # HTML 레이아웃 및 모달 마크업
│   ├── styles.css        # 다크/라이트 테마 스타일시트
│   ├── core.js           # 대시보드 상태, 설정, 동기화, 로그 콘솔 스크립트
│   ├── modals.js         # 중복/휴지통/Takeout 비교 모달 스크립트
│   └── boot.js           # 삭제 모달, SSE 연결 및 부트스트랩
├── sources/              # 입력 소스 (mybox.rs, takeout.rs, gdrive.rs, 공통 스트리밍/임시파일)
└── targets/              # 출력 타겟 (immich/{mod.rs,dto.rs,merge_rules.rs,tests.rs}, nextcloud.rs)
```

---

## 로컬 개발 및 테스트

```bash
# 전체 단위·통합 테스트 실행
cargo test

# 로컬 웹 서버 실행 (기본 포트 3080)
cargo run -- serve --port 3080
```
