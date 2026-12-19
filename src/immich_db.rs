use crate::state::redact_sensitive_urls;
use crate::targets::immich::{
    decode_immich_checksum_to_hex, extensions_equivalent, is_known_media_extension, ImmichTarget,
};
use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

const PG_POOL_MAX_CONNECTIONS: u32 = 2;
const PG_ACQUIRE_TIMEOUT_SECS: u64 = 5;
const PG_VERIFY_QUERY_TIMEOUT_SECS: u64 = 10;
const PG_RENAME_QUERY_TIMEOUT_SECS: u64 = 10;
const DB_MISMATCH_ERROR: &str =
    "연결된 PostgreSQL DB가 현재 Immich 서버의 DB와 일치하지 않습니다(다른 인스턴스 또는 복제 스냅샷 DB 의심).";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImmichAssetTableSchema {
    pub table_name: String,
    pub stores_extension: bool,
    pub can_update_updated_at: bool,
    pub checksum_is_bytea: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImmichDbRenameError {
    RowMismatch {
        asset_id: String,
        expected_db_value: String,
    },
    Infrastructure(String),
}

impl fmt::Display for ImmichDbRenameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RowMismatch {
                asset_id,
                expected_db_value,
            } => write!(
                f,
                "Immich DB 자산({})의 현재 originalFileName이 예상값('{}')과 일치하지 않아 변경을 보류했습니다.",
                asset_id, expected_db_value
            ),
            Self::Infrastructure(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for ImmichDbRenameError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImmichFilenameRollbackRecord {
    pub timestamp: String,
    pub duplicate_id: String,
    pub asset_id: String,
    pub table_name: String,
    pub stores_extension: bool,
    pub old_db_value: String,
    pub new_db_value: String,
    pub old_api_file_name: String,
    pub new_api_file_name: String,
}

#[async_trait]
pub trait ImmichFilenameUpdater: Send + Sync {
    async fn rename_asset_original_file_name(
        &self,
        duplicate_id: &str,
        asset_id: &str,
        expected_api_old_name: &str,
        new_api_name: &str,
    ) -> std::result::Result<(), ImmichDbRenameError>;

    fn schema(&self) -> &ImmichAssetTableSchema;
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedAssetColumns {
    table_name: &'static str,
    has_updated_at: bool,
    has_created_at: bool,
    has_checksum: bool,
    checksum_is_bytea: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApiCrossVerifyStatus {
    Matched,
    NoActiveApiAsset,
    Skipped,
}

fn whitelist_asset_table(name: &str) -> Result<&'static str> {
    match name {
        "asset" => Ok("asset"),
        "assets" => Ok("assets"),
        _ => bail!("허용되지 않은 Immich DB 테이블명입니다: {}", name),
    }
}

fn extract_basename(value: &str) -> &str {
    value.trim().rsplit(['/', '\\']).next().unwrap_or("").trim()
}

fn extract_alnum_extension(value: &str) -> Option<&str> {
    let base = extract_basename(value);
    let (stem, ext) = base.rsplit_once('.')?;
    if stem.is_empty()
        || ext.is_empty()
        || ext.eq_ignore_ascii_case("null")
        || !ext.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return None;
    }
    Some(ext)
}

/// Infers whether Immich PostgreSQL `"originalFileName"` stores extensions by comparing sample
/// filename suffixes against `"originalPath"` extensions.
pub fn detect_stores_extension_from_samples(samples: &[(String, String)]) -> Result<bool> {
    let mut with_ext = 0usize;
    let mut without_ext = 0usize;

    for (orig_name, orig_path) in samples {
        let Some(path_ext) = extract_alnum_extension(orig_path) else {
            continue;
        };
        let base_name = extract_basename(orig_name);
        if base_name.is_empty() {
            continue;
        }
        if let Some(name_ext) = extract_alnum_extension(base_name) {
            if extensions_equivalent(name_ext, path_ext) {
                with_ext += 1;
            }
        } else if !base_name.contains('.') {
            without_ext += 1;
        }
    }

    if with_ext + without_ext == 0 {
        bail!("Immich DB에 확장자 형식을 판별할 수 있는 자산 레코드가 없습니다.");
    }

    Ok(with_ext >= without_ext)
}

/// Formats an API `originalFileName` into the representation expected by Postgres (`with` or `without`
/// media extension depending on `stores_extension`).
pub fn format_db_filename_value(api_filename: &str, stores_extension: bool) -> Result<String> {
    let trimmed = api_filename.trim();
    if trimmed.is_empty() {
        bail!("파일명이 비어 있어 Immich DB 형식으로 변환할 수 없습니다.");
    }
    if stores_extension {
        return Ok(trimmed.to_string());
    }
    if let Some((stem, ext)) = trimmed.rsplit_once('.') {
        let stem_trimmed = stem.trim();
        let ext_trimmed = ext.trim();
        if !stem_trimmed.is_empty() && is_known_media_extension(ext_trimmed) {
            return Ok(stem_trimmed.to_string());
        }
    }
    Ok(trimmed.to_string())
}

/// Appends one rollback entry as a single JSONL line to `path`, creating parent directories if needed.
pub fn append_rollback_record(path: &Path, record: &ImmichFilenameRollbackRecord) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let mut line = serde_json::to_string(record)?;
    line.push('\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(line.as_bytes())?;
    file.flush()?;
    Ok(())
}

fn validate_pg_url(db_url: &str) -> Result<PgConnectOptions> {
    let trimmed = db_url.trim();
    if trimmed.is_empty() {
        bail!("Immich PostgreSQL URL이 설정되지 않았습니다.");
    }
    let has_pg_scheme = trimmed
        .get(..11)
        .is_some_and(|s| s.eq_ignore_ascii_case("postgres://"))
        || trimmed
            .get(..13)
            .is_some_and(|s| s.eq_ignore_ascii_case("postgresql://"));
    if !has_pg_scheme {
        bail!("Immich PostgreSQL URL은 postgres:// 또는 postgresql:// 스킴이어야 합니다.");
    }
    PgConnectOptions::from_str(trimmed).map_err(|_| {
        anyhow!(
            "Immich PostgreSQL URL 형식이 올바르지 않습니다 (예: postgres://user:pass@host:5432/immich?sslmode=disable)"
        )
    })
}

fn resolve_asset_table_from_columns(
    rows: &[(String, String, String)],
) -> Result<ResolvedAssetColumns> {
    for candidate in ["asset", "assets"] {
        let cols: Vec<(&str, &str)> = rows
            .iter()
            .filter(|(table, _, _)| table == candidate)
            .map(|(_, col, dt)| (col.as_str(), dt.as_str()))
            .collect();
        let has_id = cols.iter().any(|(col, _)| *col == "id");
        let has_original_file_name = cols.iter().any(|(col, _)| *col == "originalFileName");
        let has_original_path = cols.iter().any(|(col, _)| *col == "originalPath");

        if has_id && has_original_file_name && has_original_path {
            let has_updated_at = cols.iter().any(|(col, _)| *col == "updatedAt");
            let has_created_at = cols.iter().any(|(col, _)| *col == "createdAt");
            let checksum_row = cols.iter().find(|(col, _)| *col == "checksum");
            let has_checksum = checksum_row.is_some();
            let checksum_is_bytea =
                checksum_row.is_some_and(|(_, dt)| dt.trim().eq_ignore_ascii_case("bytea"));
            return Ok(ResolvedAssetColumns {
                table_name: whitelist_asset_table(candidate)?,
                has_updated_at,
                has_created_at,
                has_checksum,
                checksum_is_bytea,
            });
        }
    }

    bail!("Immich PostgreSQL public 스키마에서 필수 컬럼(id, originalFileName, originalPath)을 가진 asset/assets 테이블을 찾을 수 없습니다.")
}

fn verify_checksum_sample_match(
    pg_row: Option<Option<String>>,
    api_sha1_hex: Option<&str>,
) -> Result<()> {
    let Some(pg_checksum_raw_opt) = pg_row else {
        bail!("{}", DB_MISMATCH_ERROR);
    };
    let pg_sha1_hex = decode_immich_checksum_to_hex(pg_checksum_raw_opt.as_deref());
    if let (Some(api_hex), Some(pg_hex)) = (api_sha1_hex, pg_sha1_hex) {
        if !api_hex.eq_ignore_ascii_case(&pg_hex) {
            bail!("{}", DB_MISMATCH_ERROR);
        }
    }
    Ok(())
}

fn build_verification_summary(
    schema: &ImmichAssetTableSchema,
    api_status: ApiCrossVerifyStatus,
) -> String {
    let ext_label = if schema.stores_extension {
        "확장자 포함"
    } else {
        "확장자 미포함"
    };
    let api_label = match api_status {
        ApiCrossVerifyStatus::Matched => " · API 일치 확인",
        ApiCrossVerifyStatus::NoActiveApiAsset => " · API 활성 자산 없음",
        ApiCrossVerifyStatus::Skipped => "",
    };
    format!(
        "DB 수정 가능 (public.{} · {} · UPDATE 권한{})",
        schema.table_name, ext_label, api_label
    )
}

#[derive(Clone)]
pub struct ImmichDbClient {
    pool: PgPool,
    schema: ImmichAssetTableSchema,
    rollback_log_path: PathBuf,
}

impl fmt::Debug for ImmichDbClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ImmichDbClient")
            .field("schema", &self.schema)
            .field("rollback_log_path", &self.rollback_log_path)
            .finish()
    }
}

impl ImmichDbClient {
    pub async fn connect_and_verify(
        db_url: &str,
        immich_target: Option<&ImmichTarget>,
        rollback_log_path: PathBuf,
    ) -> Result<(Self, String)> {
        let opts = validate_pg_url(db_url)?;
        let pool = PgPoolOptions::new()
            .max_connections(PG_POOL_MAX_CONNECTIONS)
            .acquire_timeout(Duration::from_secs(PG_ACQUIRE_TIMEOUT_SECS))
            .connect_with(opts)
            .await
            .map_err(|e| {
                anyhow!(
                    "Immich PostgreSQL 연결 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?;

        match Self::verify_pool(&pool, immich_target).await {
            Ok((schema, summary)) => Ok((
                Self {
                    pool,
                    schema,
                    rollback_log_path,
                },
                summary,
            )),
            Err(err) => {
                pool.close().await;
                Err(err)
            }
        }
    }

    /// Deterministically closes the underlying PostgreSQL connection pool.
    pub async fn close(self) {
        self.pool.close().await;
    }

    async fn verify_pool(
        pool: &PgPool,
        immich_target: Option<&ImmichTarget>,
    ) -> Result<(ImmichAssetTableSchema, String)> {
        let (schema, has_checksum) = tokio::time::timeout(
            Duration::from_secs(PG_VERIFY_QUERY_TIMEOUT_SECS),
            Self::inspect_writable_schema(pool),
        )
        .await
        .map_err(|_| anyhow!("Immich PostgreSQL 스키마·권한 검증 시간이 초과되었습니다."))??;

        let api_status = match immich_target {
            Some(target) => {
                Self::verify_matches_immich_api(pool, &schema, has_checksum, target).await?
            }
            None => ApiCrossVerifyStatus::Skipped,
        };

        let summary = build_verification_summary(&schema, api_status);
        Ok((schema, summary))
    }

    async fn inspect_writable_schema(pool: &PgPool) -> Result<(ImmichAssetTableSchema, bool)> {
        let in_recovery: bool = sqlx::query_scalar("SELECT pg_is_in_recovery()")
            .fetch_one(pool)
            .await
            .map_err(|e| {
                anyhow!(
                    "PostgreSQL 복제 상태 확인 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?;
        if in_recovery {
            bail!("연결된 PostgreSQL 서버가 읽기 전용 복제본(Standby) 상태입니다.");
        }

        // Equivalent to SHOW transaction_read_only, safe under extended query protocol.
        let read_only: String =
            sqlx::query_scalar("SELECT current_setting('transaction_read_only')")
                .fetch_one(pool)
                .await
                .map_err(|e| {
                    anyhow!(
                        "PostgreSQL 읽기 전용 설정 확인 실패: {}",
                        redact_sensitive_urls(&e.to_string())
                    )
                })?;
        if !read_only.trim().eq_ignore_ascii_case("off") {
            bail!("PostgreSQL 세션이 읽기 전용(transaction_read_only) 상태입니다.");
        }

        let column_rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT table_name::text, column_name::text, data_type::text \
             FROM information_schema.columns \
             WHERE table_schema = 'public' \
               AND table_name IN ('asset', 'assets')",
        )
        .fetch_all(pool)
        .await
        .map_err(|e| {
            anyhow!(
                "Immich DB 스키마 조회 실패: {}",
                redact_sensitive_urls(&e.to_string())
            )
        })?;
        let resolved = resolve_asset_table_from_columns(&column_rows)?;

        let priv_row: Option<(bool, bool, bool)> = sqlx::query_as(
            "SELECT \
                 has_table_privilege(current_user, c.oid, 'SELECT'), \
                 has_column_privilege(current_user, c.oid, a_orig.attnum, 'UPDATE'), \
                 COALESCE(has_column_privilege(current_user, c.oid, a_upd.attnum, 'UPDATE'), false) \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_catalog.pg_attribute a_orig \
                 ON a_orig.attrelid = c.oid \
                AND a_orig.attname = 'originalFileName' \
                AND NOT a_orig.attisdropped \
                AND a_orig.attnum > 0 \
             LEFT JOIN pg_catalog.pg_attribute a_upd \
                 ON a_upd.attrelid = c.oid \
                AND a_upd.attname = 'updatedAt' \
                AND NOT a_upd.attisdropped \
                AND a_upd.attnum > 0 \
             WHERE n.nspname = 'public' \
               AND c.relname::text = $1 \
               AND c.relkind IN ('r', 'p')",
        )
        .bind(resolved.table_name)
        .fetch_optional(pool)
        .await
        .map_err(|e| {
            anyhow!(
                "Immich DB 권한 검증 조회 실패: {}",
                redact_sensitive_urls(&e.to_string())
            )
        })?;

        let Some((can_select, can_update_orig, can_update_updated_at)) = priv_row else {
            bail!(
                "Immich DB public.{} 테이블 메타데이터를 확인할 수 없습니다.",
                resolved.table_name
            );
        };
        if !can_select {
            bail!(
                "Immich DB 계정에 public.{} 테이블 조회(SELECT) 및 originalFileName 수정(UPDATE) 권한이 없습니다.",
                resolved.table_name
            );
        }
        if !can_update_orig {
            bail!("Immich DB 계정에 originalFileName 수정(UPDATE) 권한이 없습니다.");
        }

        let order_clause = if resolved.has_created_at {
            "ORDER BY \"createdAt\" DESC"
        } else {
            "ORDER BY id DESC"
        };
        let sample_sql = format!(
            "SELECT \"originalFileName\"::text, \"originalPath\"::text \
             FROM \"public\".\"{}\" \
             WHERE \"originalFileName\" IS NOT NULL \
               AND \"originalFileName\" <> '' \
               AND \"originalPath\" IS NOT NULL \
               AND \"originalPath\" <> '' \
             {} \
             LIMIT 20",
            resolved.table_name, order_clause
        );
        let samples: Vec<(String, String)> = sqlx::query_as(&sample_sql)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                anyhow!(
                    "Immich DB 파일명 형식 샘플 조회 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?;
        let stores_extension = detect_stores_extension_from_samples(&samples)?;

        Ok((
            ImmichAssetTableSchema {
                table_name: resolved.table_name.to_string(),
                stores_extension,
                can_update_updated_at: resolved.has_updated_at && can_update_updated_at,
                checksum_is_bytea: resolved.checksum_is_bytea,
            },
            resolved.has_checksum,
        ))
    }

    async fn verify_matches_immich_api(
        pool: &PgPool,
        schema: &ImmichAssetTableSchema,
        has_checksum: bool,
        target: &ImmichTarget,
    ) -> Result<ApiCrossVerifyStatus> {
        let Some((sample_id, sample_sha1_opt)) = target
            .fetch_single_active_asset_sample()
            .await
            .map_err(|e| {
                anyhow!(
                    "Immich API 교차 검증용 샘플 자산 조회 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?
        else {
            return Ok(ApiCrossVerifyStatus::NoActiveApiAsset);
        };

        let table_name = whitelist_asset_table(&schema.table_name)?;
        let trimmed_id = sample_id.trim();

        if has_checksum {
            let select_expr = if schema.checksum_is_bytea {
                "encode(checksum, 'hex')::text"
            } else {
                "checksum::text"
            };
            let sql = format!(
                "SELECT {} FROM \"public\".\"{}\" WHERE id = $1::uuid",
                select_expr, table_name
            );
            let pg_row: Option<Option<String>> = tokio::time::timeout(
                Duration::from_secs(PG_VERIFY_QUERY_TIMEOUT_SECS),
                sqlx::query_scalar(&sql)
                    .bind(trimmed_id)
                    .fetch_optional(pool),
            )
            .await
            .map_err(|_| anyhow!("Immich DB 교차 신원 검증 조회 시간이 초과되었습니다."))?
            .map_err(|e| {
                anyhow!(
                    "Immich DB 교차 신원 검증 조회 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?;
            verify_checksum_sample_match(pg_row, sample_sha1_opt.as_deref())?;
        } else {
            let sql = format!(
                "SELECT id::text FROM \"public\".\"{}\" WHERE id = $1::uuid",
                table_name
            );
            let pg_row: Option<String> = tokio::time::timeout(
                Duration::from_secs(PG_VERIFY_QUERY_TIMEOUT_SECS),
                sqlx::query_scalar(&sql)
                    .bind(trimmed_id)
                    .fetch_optional(pool),
            )
            .await
            .map_err(|_| anyhow!("Immich DB 교차 신원 검증 조회 시간이 초과되었습니다."))?
            .map_err(|e| {
                anyhow!(
                    "Immich DB 교차 신원 검증 조회 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                )
            })?;
            if pg_row.is_none() {
                bail!("{}", DB_MISMATCH_ERROR);
            }
        }

        Ok(ApiCrossVerifyStatus::Matched)
    }
}

async fn with_rename_timeout<T>(
    duration: Duration,
    fut: impl std::future::Future<Output = std::result::Result<T, ImmichDbRenameError>>,
) -> std::result::Result<T, ImmichDbRenameError> {
    tokio::time::timeout(duration, fut).await.map_err(|_| {
        ImmichDbRenameError::Infrastructure("Immich DB 파일명 업데이트 시간 초과".to_string())
    })?
}

#[async_trait]
impl ImmichFilenameUpdater for ImmichDbClient {
    async fn rename_asset_original_file_name(
        &self,
        duplicate_id: &str,
        asset_id: &str,
        expected_api_old_name: &str,
        new_api_name: &str,
    ) -> std::result::Result<(), ImmichDbRenameError> {
        let old_db_value =
            format_db_filename_value(expected_api_old_name, self.schema.stores_extension)
                .map_err(|e| ImmichDbRenameError::Infrastructure(e.to_string()))?;
        let new_db_value = format_db_filename_value(new_api_name, self.schema.stores_extension)
            .map_err(|e| ImmichDbRenameError::Infrastructure(e.to_string()))?;
        let table_name = whitelist_asset_table(&self.schema.table_name)
            .map_err(|e| ImmichDbRenameError::Infrastructure(e.to_string()))?;

        let update_sql = if self.schema.can_update_updated_at {
            format!(
                "UPDATE \"public\".\"{}\" \
                 SET \"originalFileName\" = $1, \"updatedAt\" = NOW() \
                 WHERE id = $2::uuid AND \"originalFileName\" = $3",
                table_name
            )
        } else {
            format!(
                "UPDATE \"public\".\"{}\" \
                 SET \"originalFileName\" = $1 \
                 WHERE id = $2::uuid AND \"originalFileName\" = $3",
                table_name
            )
        };

        with_rename_timeout(Duration::from_secs(PG_RENAME_QUERY_TIMEOUT_SECS), async {
            let mut tx = self.pool.begin().await.map_err(|e| {
                ImmichDbRenameError::Infrastructure(format!(
                    "Immich DB 트랜잭션 시작 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                ))
            })?;

            sqlx::query("SET LOCAL lock_timeout = '5s'")
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    ImmichDbRenameError::Infrastructure(format!(
                        "Immich DB lock_timeout 설정 실패: {}",
                        redact_sensitive_urls(&e.to_string())
                    ))
                })?;

            let result = sqlx::query(&update_sql)
                .bind(&new_db_value)
                .bind(asset_id.trim())
                .bind(&old_db_value)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    ImmichDbRenameError::Infrastructure(format!(
                        "Immich DB originalFileName 업데이트 실패: {}",
                        redact_sensitive_urls(&e.to_string())
                    ))
                })?;

            if result.rows_affected() != 1 {
                if let Err(rb_err) = tx.rollback().await {
                    eprintln!(
                        "[WARN] Immich DB 롤백 실패 (asset_id={}): {}",
                        asset_id,
                        redact_sensitive_urls(&rb_err.to_string())
                    );
                }
                return Err(ImmichDbRenameError::RowMismatch {
                    asset_id: asset_id.to_string(),
                    expected_db_value: old_db_value.clone(),
                });
            }

            tx.commit().await.map_err(|e| {
                ImmichDbRenameError::Infrastructure(format!(
                    "Immich DB 트랜잭션 커밋 실패: {}",
                    redact_sensitive_urls(&e.to_string())
                ))
            })?;

            Ok(())
        })
        .await?;

        let record = ImmichFilenameRollbackRecord {
            timestamp: Utc::now().to_rfc3339(),
            duplicate_id: duplicate_id.to_string(),
            asset_id: asset_id.to_string(),
            table_name: table_name.to_string(),
            stores_extension: self.schema.stores_extension,
            old_db_value,
            new_db_value,
            old_api_file_name: expected_api_old_name.to_string(),
            new_api_file_name: new_api_name.to_string(),
        };
        if let Err(err) = append_rollback_record(&self.rollback_log_path, &record) {
            eprintln!(
                "[WARN] Immich DB 파일명 변경은 커밋되었으나 롤백 로그 기록에 실패했습니다 ({}): {}",
                self.rollback_log_path.display(),
                err
            );
        }

        Ok(())
    }

    fn schema(&self) -> &ImmichAssetTableSchema {
        &self.schema
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use tempfile::TempDir;

    #[test]
    fn test_detect_stores_extension_from_samples() {
        let with_ext = vec![
            ("IMG_0001.JPG".to_string(), "/lib/u.jpeg".to_string()),
            ("photo.HEIC".to_string(), "/lib/p.heif".to_string()),
        ];
        assert!(detect_stores_extension_from_samples(&with_ext).unwrap());

        let without_ext = vec![
            ("IMG_0001".to_string(), "/lib/u.JPG".to_string()),
            ("P20240101_0001".to_string(), "/lib/a.png".to_string()),
        ];
        assert!(!detect_stores_extension_from_samples(&without_ext).unwrap());

        let majority_without_ext = vec![
            ("IMG_0001.JPG".to_string(), "/lib/u.jpg".to_string()),
            ("IMG_0002".to_string(), "/lib/u2.jpg".to_string()),
            ("IMG_0003".to_string(), "/lib/u3.jpg".to_string()),
        ];
        assert!(!detect_stores_extension_from_samples(&majority_without_ext).unwrap());

        assert!(detect_stores_extension_from_samples(&[]).is_err());

        let inconclusive = vec![
            ("IMG_0001.PNG".to_string(), "/lib/u.JPG".to_string()),
            ("IMG_0002.JPG".to_string(), "/lib/no_extension".to_string()),
            ("".to_string(), "/lib/u.JPG".to_string()),
        ];
        assert!(detect_stores_extension_from_samples(&inconclusive).is_err());
    }

    #[test]
    fn test_format_db_filename_value() {
        assert_eq!(
            format_db_filename_value("IMG_3434.JPG", true).unwrap(),
            "IMG_3434.JPG"
        );
        assert_eq!(
            format_db_filename_value("  IMG_3434.JPG  ", true).unwrap(),
            "IMG_3434.JPG"
        );
        assert_eq!(
            format_db_filename_value("IMG_3434.JPG", false).unwrap(),
            "IMG_3434"
        );
        assert_eq!(
            format_db_filename_value("IMG_3434", false).unwrap(),
            "IMG_3434"
        );
        assert_eq!(
            format_db_filename_value("P20190422_foo_v1.2", false).unwrap(),
            "P20190422_foo_v1.2"
        );
        assert!(format_db_filename_value("   ", true).is_err());
        assert!(format_db_filename_value("", false).is_err());
    }

    #[test]
    fn test_append_rollback_record_writes_and_reads_jsonl() {
        let dir = TempDir::new().unwrap();
        let log_path = dir
            .path()
            .join("nested")
            .join("immich_filename_rollback.jsonl");

        let rec1 = ImmichFilenameRollbackRecord {
            timestamp: "2026-11-29T00:00:00Z".to_string(),
            duplicate_id: "dup-1".to_string(),
            asset_id: "11111111-1111-1111-1111-111111111111".to_string(),
            table_name: "asset".to_string(),
            stores_extension: true,
            old_db_value: "P20251222_UUID.JPG".to_string(),
            new_db_value: "IMG_3434.JPG".to_string(),
            old_api_file_name: "P20251222_UUID.JPG".to_string(),
            new_api_file_name: "IMG_3434.JPG".to_string(),
        };
        let rec2 = ImmichFilenameRollbackRecord {
            timestamp: "2026-11-29T00:00:05Z".to_string(),
            duplicate_id: "dup-2".to_string(),
            asset_id: "22222222-2222-2222-2222-222222222222".to_string(),
            table_name: "assets".to_string(),
            stores_extension: false,
            old_db_value: "P20190422_UUID".to_string(),
            new_db_value: "IMG_0208".to_string(),
            old_api_file_name: "P20190422_UUID.PNG".to_string(),
            new_api_file_name: "IMG_0208.PNG".to_string(),
        };

        append_rollback_record(&log_path, &rec1).unwrap();
        append_rollback_record(&log_path, &rec2).unwrap();

        let contents = fs::read_to_string(&log_path).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2);

        let parsed1: ImmichFilenameRollbackRecord = serde_json::from_str(lines[0]).unwrap();
        let parsed2: ImmichFilenameRollbackRecord = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(parsed1, rec1);
        assert_eq!(parsed2, rec2);
    }

    #[tokio::test]
    async fn test_connect_and_verify_invalid_scheme_sanitizes_credentials() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("rollback.jsonl");

        let err1 = ImmichDbClient::connect_and_verify(
            "http://localhost:5432/immich",
            None,
            log_path.clone(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err1.contains("postgres://") || err1.contains("postgresql://"));
        assert!(!err1.contains("http://localhost:5432/immich"));

        let err2 = ImmichDbClient::connect_and_verify(
            "http://secretuser:p@ss,word!@localhost:5432/immich?sslmode=disable",
            None,
            log_path.clone(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(!err2.contains("secretuser"));
        assert!(!err2.contains("p@ss,word!"));

        let err3 = ImmichDbClient::connect_and_verify(
            "postgres://secretuser:p@ss,1)?x@bad host:5432/immich",
            None,
            log_path.clone(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(!err3.contains("secretuser"));
        assert!(!err3.contains("p@ss"));

        let err4 = ImmichDbClient::connect_and_verify("   ", None, log_path)
            .await
            .unwrap_err()
            .to_string();
        assert!(!err4.is_empty());
    }

    #[test]
    fn test_resolve_asset_table_from_columns_and_whitelist() {
        let both = vec![
            ("assets".to_string(), "id".to_string(), "uuid".to_string()),
            (
                "assets".to_string(),
                "originalFileName".to_string(),
                "character varying".to_string(),
            ),
            (
                "assets".to_string(),
                "originalPath".to_string(),
                "character varying".to_string(),
            ),
            ("asset".to_string(), "id".to_string(), "uuid".to_string()),
            (
                "asset".to_string(),
                "originalFileName".to_string(),
                "character varying".to_string(),
            ),
            (
                "asset".to_string(),
                "originalPath".to_string(),
                "character varying".to_string(),
            ),
            (
                "asset".to_string(),
                "updatedAt".to_string(),
                "timestamp with time zone".to_string(),
            ),
            (
                "asset".to_string(),
                "createdAt".to_string(),
                "timestamp with time zone".to_string(),
            ),
            (
                "asset".to_string(),
                "checksum".to_string(),
                "bytea".to_string(),
            ),
        ];
        let resolved = resolve_asset_table_from_columns(&both).unwrap();
        assert_eq!(resolved.table_name, "asset");
        assert!(resolved.has_updated_at);
        assert!(resolved.has_created_at);
        assert!(resolved.has_checksum);
        assert!(resolved.checksum_is_bytea);

        let legacy_only = vec![
            ("assets".to_string(), "id".to_string(), "uuid".to_string()),
            (
                "assets".to_string(),
                "originalFileName".to_string(),
                "text".to_string(),
            ),
            (
                "assets".to_string(),
                "originalPath".to_string(),
                "text".to_string(),
            ),
            (
                "assets".to_string(),
                "checksum".to_string(),
                "text".to_string(),
            ),
        ];
        let legacy = resolve_asset_table_from_columns(&legacy_only).unwrap();
        assert_eq!(legacy.table_name, "assets");
        assert!(!legacy.has_updated_at);
        assert!(!legacy.has_created_at);
        assert!(legacy.has_checksum);
        assert!(!legacy.checksum_is_bytea);

        let incomplete = vec![("asset".to_string(), "id".to_string(), "uuid".to_string())];
        assert!(resolve_asset_table_from_columns(&incomplete).is_err());

        assert_eq!(whitelist_asset_table("asset").unwrap(), "asset");
        assert_eq!(whitelist_asset_table("assets").unwrap(), "assets");
        assert!(whitelist_asset_table("asset; DROP TABLE users").is_err());
    }

    #[test]
    fn test_verify_checksum_sample_match_and_summary() {
        let sha1_bytes = [0xABu8; 20];
        let sha1_hex = hex::encode(sha1_bytes);
        let sha1_b64 = base64::engine::general_purpose::STANDARD.encode(sha1_bytes);
        let other_hex = hex::encode([0xCDu8; 20]);

        assert!(verify_checksum_sample_match(None, Some(&sha1_hex)).is_err());
        assert!(verify_checksum_sample_match(Some(Some(other_hex)), Some(&sha1_hex)).is_err());
        assert!(
            verify_checksum_sample_match(Some(Some(sha1_hex.clone())), Some(&sha1_hex)).is_ok()
        );
        assert!(verify_checksum_sample_match(Some(Some(sha1_b64)), Some(&sha1_hex)).is_ok());
        assert!(verify_checksum_sample_match(Some(None), Some(&sha1_hex)).is_ok());
        assert!(verify_checksum_sample_match(Some(Some(sha1_hex)), None).is_ok());

        let schema = ImmichAssetTableSchema {
            table_name: "asset".to_string(),
            stores_extension: true,
            can_update_updated_at: true,
            checksum_is_bytea: true,
        };
        assert_eq!(
            build_verification_summary(&schema, ApiCrossVerifyStatus::Matched),
            "DB 수정 가능 (public.asset · 확장자 포함 · UPDATE 권한 · API 일치 확인)"
        );
    }

    #[tokio::test]
    async fn test_with_rename_timeout_maps_elapsed_to_infrastructure_error() {
        let timed_out = with_rename_timeout(Duration::from_millis(15), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok::<(), ImmichDbRenameError>(())
        })
        .await;
        assert_eq!(
            timed_out,
            Err(ImmichDbRenameError::Infrastructure(
                "Immich DB 파일명 업데이트 시간 초과".to_string()
            ))
        );

        let mismatch = with_rename_timeout(Duration::from_secs(1), async {
            Err::<(), ImmichDbRenameError>(ImmichDbRenameError::RowMismatch {
                asset_id: "asset-1".to_string(),
                expected_db_value: "old.JPG".to_string(),
            })
        })
        .await;
        assert_eq!(
            mismatch,
            Err(ImmichDbRenameError::RowMismatch {
                asset_id: "asset-1".to_string(),
                expected_db_value: "old.JPG".to_string(),
            })
        );

        let ok = with_rename_timeout(Duration::from_secs(1), async {
            Ok::<(), ImmichDbRenameError>(())
        })
        .await;
        assert_eq!(ok, Ok(()));
    }
}
