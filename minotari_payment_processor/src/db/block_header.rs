use chrono::{DateTime, Utc};
use log::debug;
use sqlx::{FromRow, SqliteConnection};

/// Maximum number of block headers to store for reorg detection
const MAX_STORED_HEADERS: i64 = 2000;

#[derive(Debug, Clone, FromRow)]
pub struct BlockHeader {
    pub height: i64,
    pub header_hash: String,
    pub prev_hash: String,
    pub created_at: DateTime<Utc>,
}

fn normalize_non_empty_hash(raw: &str, field_name: &str) -> Result<String, sqlx::Error> {
    let normalized = raw.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return Err(sqlx::Error::Protocol(format!("{field_name} cannot be empty")));
    }
    Ok(normalized)
}

impl BlockHeader {
    /// Inserts a new block header into the database.
    pub async fn upsert(
        pool: &mut SqliteConnection,
        height: u64,
        header_hash: &str,
        prev_hash: &str,
    ) -> Result<(), sqlx::Error> {
        let height = i64::try_from(height)
            .map_err(|_| sqlx::Error::Protocol(format!("Block height {height} exceeds SQLite BIGINT maximum")))?;
        let header_hash = normalize_non_empty_hash(header_hash, "header_hash")?;
        let prev_hash = normalize_non_empty_hash(prev_hash, "prev_hash")?;

        sqlx::query(
            r#"
            INSERT INTO block_headers (height, header_hash, prev_hash)
            VALUES (?, ?, ?)
            ON CONFLICT(height) DO UPDATE SET
                header_hash = excluded.header_hash,
                prev_hash = excluded.prev_hash,
                created_at = CURRENT_TIMESTAMP
            "#,
        )
        .bind(height)
        .bind(header_hash)
        .bind(prev_hash)
        .execute(&mut *pool)
        .await?;
        Ok(())
    }

    /// Gets a block header by its height.
    pub async fn get_by_height(pool: &mut SqliteConnection, height: u64) -> Result<Option<Self>, sqlx::Error> {
        let Ok(height) = i64::try_from(height) else {
            return Ok(None);
        };
        sqlx::query_as::<_, BlockHeader>(
            r#"
            SELECT height, header_hash, prev_hash, created_at
            FROM block_headers WHERE height = ?
            "#,
        )
        .bind(height)
        .fetch_optional(pool)
        .await
    }

    /// Gets a block header by its hash.
    pub async fn get_by_hash(pool: &mut SqliteConnection, header_hash: &str) -> Result<Option<Self>, sqlx::Error> {
        let normalized = header_hash.trim().to_ascii_lowercase();
        if normalized.is_empty() {
            return Ok(None);
        }
        sqlx::query_as::<_, BlockHeader>(
            r#"
            SELECT height, header_hash, prev_hash, created_at
            FROM block_headers WHERE LOWER(header_hash) = ?
            ORDER BY height DESC
            LIMIT 1
            "#,
        )
        .bind(normalized)
        .fetch_optional(pool)
        .await
    }

    /// Gets the highest stored block header.
    pub async fn get_tip(pool: &mut SqliteConnection) -> Result<Option<Self>, sqlx::Error> {
        sqlx::query_as::<_, BlockHeader>(
            r#"
            SELECT height, header_hash, prev_hash, created_at
            FROM block_headers ORDER BY height DESC LIMIT 1
            "#,
        )
        .fetch_optional(pool)
        .await
    }

    /// Deletes all block headers at or above the given height.
    pub async fn delete_at_and_above_height(pool: &mut SqliteConnection, height: u64) -> Result<u64, sqlx::Error> {
        let Ok(height) = i64::try_from(height) else {
            return Ok(0);
        };
        let result = sqlx::query("DELETE FROM block_headers WHERE height >= ?")
            .bind(height)
            .execute(&mut *pool)
            .await?;
        Ok(result.rows_affected())
    }

    /// Prunes old block headers, keeping only the most recent MAX_STORED_HEADERS.
    pub async fn prune_old_headers(pool: &mut SqliteConnection) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            r#"
            DELETE FROM block_headers
            WHERE height <= (
                SELECT height FROM block_headers
                ORDER BY height DESC
                LIMIT 1 OFFSET ?
            )
            "#,
        )
        .bind(MAX_STORED_HEADERS)
        .execute(&mut *pool)
        .await?;
        if result.rows_affected() > 0 {
            debug!(pruned = result.rows_affected(); "Pruned old block headers");
        }
        Ok(result.rows_affected())
    }

    /// Gets the count of stored headers.
    pub async fn count(pool: &mut SqliteConnection) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM block_headers")
            .fetch_one(pool)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init_db;

    fn test_hash(seed: u64) -> String {
        format!("{:064x}", seed)
    }

    #[tokio::test]
    async fn overflow_heights_do_not_wrap_negative_or_wipe_stored_headers() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        for h in 0..=5u64 {
            BlockHeader::upsert(&mut conn, h, &test_hash(h + 1), &test_hash(h))
                .await
                .unwrap();
        }
        assert_eq!(BlockHeader::count(&mut conn).await.unwrap(), 6);

        // Upserting a height > i64::MAX must fail instead of inserting a negative height.
        let overflow_height = (i64::MAX as u64) + 1;
        assert!(
            BlockHeader::upsert(&mut conn, overflow_height, &test_hash(99), &test_hash(98))
                .await
                .is_err(),
            "upsert above i64::MAX must return an error rather than wrapping negative"
        );

        // Querying above i64::MAX must return Ok(None).
        assert!(BlockHeader::get_by_height(&mut conn, u64::MAX).await.unwrap().is_none());

        // Deleting at or above u64::MAX must delete 0 rows (not wrap to -1 and delete everything).
        let deleted = BlockHeader::delete_at_and_above_height(&mut conn, u64::MAX)
            .await
            .unwrap();
        assert_eq!(deleted, 0);
        assert_eq!(BlockHeader::count(&mut conn).await.unwrap(), 6);
    }

    #[tokio::test]
    async fn prune_old_headers_retains_exact_max_and_preserves_sparse_history_under_cap() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        // Sparse chain with only 2 stored headers (gap > MAX_STORED_HEADERS): must NOT prune while count <= 2000.
        BlockHeader::upsert(&mut conn, 100, &test_hash(100), &test_hash(99))
            .await
            .unwrap();
        BlockHeader::upsert(&mut conn, 2_600, &test_hash(2_600), &test_hash(2_599))
            .await
            .unwrap();
        let sparse_pruned = BlockHeader::prune_old_headers(&mut conn).await.unwrap();
        assert_eq!(
            sparse_pruned, 0,
            "must not prune when total stored headers <= MAX_STORED_HEADERS"
        );
        assert_eq!(BlockHeader::count(&mut conn).await.unwrap(), 2);

        BlockHeader::delete_at_and_above_height(&mut conn, 0).await.unwrap();

        // Contiguous 2005 headers (1..=2005): prune must keep exactly MAX_STORED_HEADERS (2000), heights 6..=2005.
        for h in 1..=2_005u64 {
            BlockHeader::upsert(&mut conn, h, &test_hash(h), &test_hash(h - 1))
                .await
                .unwrap();
        }
        let pruned = BlockHeader::prune_old_headers(&mut conn).await.unwrap();
        assert_eq!(pruned, 5);
        assert_eq!(BlockHeader::count(&mut conn).await.unwrap(), MAX_STORED_HEADERS);
        assert!(BlockHeader::get_by_height(&mut conn, 5).await.unwrap().is_none());
        assert!(BlockHeader::get_by_height(&mut conn, 6).await.unwrap().is_some());
        assert_eq!(BlockHeader::get_tip(&mut conn).await.unwrap().unwrap().height, 2_005);
    }

    #[tokio::test]
    async fn upsert_and_get_by_hash_normalize_hex_case_and_reject_empty_hashes() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        assert!(
            BlockHeader::upsert(&mut conn, 1, "   ", &test_hash(0)).await.is_err(),
            "empty header_hash must be rejected"
        );
        assert!(
            BlockHeader::upsert(&mut conn, 1, &test_hash(1), "").await.is_err(),
            "empty prev_hash must be rejected"
        );

        let upper_hash = "AB".repeat(32);
        let upper_prev = "CD".repeat(32);
        BlockHeader::upsert(&mut conn, 10, &upper_hash, &upper_prev)
            .await
            .unwrap();

        let lower_hash = upper_hash.to_ascii_lowercase();
        let stored = BlockHeader::get_by_hash(&mut conn, &lower_hash)
            .await
            .unwrap()
            .expect("lowercase lookup should match normalized header_hash");
        assert_eq!(stored.header_hash, lower_hash);
        assert_eq!(stored.prev_hash, upper_prev.to_ascii_lowercase());

        let via_upper = BlockHeader::get_by_hash(&mut conn, &upper_hash)
            .await
            .unwrap()
            .expect("uppercase lookup should also match");
        assert_eq!(via_upper.height, 10);
        assert!(BlockHeader::get_by_hash(&mut conn, "   ").await.unwrap().is_none());
    }
}
