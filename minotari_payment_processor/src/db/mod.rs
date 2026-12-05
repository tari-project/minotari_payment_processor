pub mod block_header;
pub mod event;
pub mod payment;
pub mod payment_batch;

use anyhow::Context;
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{path::Path, str::FromStr, time::Duration};

const DEFAULT_POOL_MAX_CONNECTIONS: u32 = 5;
const SQLITE_BUSY_TIMEOUT_SECS: u64 = 30;

fn is_in_memory_options(db_url: &str, options: &SqliteConnectOptions) -> bool {
    let filename = options.get_filename().to_string_lossy();
    if filename == ":memory:" || filename.starts_with("file:sqlx-in-memory-") {
        return true;
    }

    if let Some((_, query)) = db_url.split_once('?') {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key == "mode" && value == "memory" {
                return true;
            }
        }
    }

    false
}

fn has_readonly_mode(db_url: &str) -> bool {
    if let Some((_, query)) = db_url.split_once('?') {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if (key == "mode" && value == "ro") || (key == "immutable" && matches!(&*value, "true" | "1")) {
                return true;
            }
        }
    }
    false
}

pub async fn init_db(db_url: &str) -> Result<SqlitePool, anyhow::Error> {
    let trimmed_url = db_url.trim();
    anyhow::ensure!(!trimmed_url.is_empty(), "DATABASE_URL cannot be empty");

    let mut connect_options = SqliteConnectOptions::from_str(trimmed_url)
        .with_context(|| format!("Invalid SQLite DATABASE_URL: {trimmed_url}"))?
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(SQLITE_BUSY_TIMEOUT_SECS));

    let in_memory = is_in_memory_options(trimmed_url, &connect_options);
    let read_only = has_readonly_mode(trimmed_url);

    let pool = if in_memory {
        // Force shared_cache and keep at least one non-expiring connection alive in the pool so
        // every pooled connection sees the migrated schema/rows and idle eviction never closes the
        // last handle to the in-memory database.
        connect_options = connect_options.shared_cache(true);
        SqlitePoolOptions::new()
            .min_connections(1)
            .max_connections(DEFAULT_POOL_MAX_CONNECTIONS)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(connect_options)
            .await?
    } else {
        if !read_only {
            let db_path = connect_options.get_filename();
            if let Some(parent) = db_path.parent()
                && !parent.as_os_str().is_empty()
                && parent != Path::new(".")
            {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("Failed to create SQLite parent directory '{}'", parent.display()))?;
            }
            connect_options = connect_options
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal);
        }

        SqlitePoolOptions::new()
            .max_connections(DEFAULT_POOL_MAX_CONNECTIONS)
            .connect_with(connect_options)
            .await?
    };

    // Run migrations
    sqlx::migrate!("../migrations").run(&pool).await?;
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::payment::Payment;

    #[tokio::test]
    async fn init_db_creates_missing_file_and_parent_dirs_with_wal_and_foreign_keys() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let nested_db_path = temp_dir.path().join("nested").join("dir").join("payments.db");
        let db_url = format!("sqlite://{}", nested_db_path.display());

        let pool = init_db(&db_url)
            .await
            .expect("init_db should create missing parent directories and sqlite file");
        assert!(nested_db_path.exists(), "database file should exist on disk");

        let mut conn = pool.acquire().await.expect("connection should be acquired");
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode;")
            .fetch_one(&mut *conn)
            .await
            .expect("journal_mode query should succeed");
        assert_eq!(journal_mode.to_ascii_lowercase(), "wal");

        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys;")
            .fetch_one(&mut *conn)
            .await
            .expect("foreign_keys query should succeed");
        assert_eq!(foreign_keys, 1);

        // Foreign key constraint on payments.payment_batch_id must be enforced.
        let bad_fk = sqlx::query(
            "INSERT INTO payments (id, client_id, account_name, status, payment_batch_id, recipient_address, amount) VALUES ('fk-id', 'fk-client', 'default', 'BATCHED', 'nonexistent-batch-id', 'addr-1', 1000)",
        )
        .execute(&mut *conn)
        .await;
        assert!(bad_fk.is_err(), "foreign key violation must be rejected");

        drop(conn);
        pool.close().await;
    }

    #[tokio::test]
    async fn init_db_in_memory_retains_persistent_shared_schema_across_simultaneous_connections() {
        // Without shared_cache(true) and non-expiring anchor connections, `?cache=private` opens
        // separate unmigrated databases on the 2nd pooled connection (`no such table: payments`),
        // and default idle_timeout/max_lifetime with min_connections=0 drops the in-memory DB.
        let pool = init_db("sqlite::memory:?cache=private")
            .await
            .expect("in-memory init_db should succeed");

        assert_eq!(pool.options().get_min_connections(), 1);
        assert_eq!(pool.options().get_idle_timeout(), None);
        assert_eq!(pool.options().get_max_lifetime(), None);

        let mut conn1 = pool.acquire().await.expect("first connection should acquire");
        Payment::create(&mut conn1, "client-1", "default", "addr-1", 1_000, None, None)
            .await
            .expect("insert on first connection should succeed");

        // Acquire a second connection while `conn1` is still checked out (matching worker loops
        // that hold an outer connection while opening a transaction on the pool).
        let mut conn2 = pool.acquire().await.expect("second connection should acquire");
        let seen = Payment::get_by_client_id(&mut conn2, "client-1", "default")
            .await
            .expect("second connection should share migrated schema and see committed row");
        assert!(seen.is_some());

        drop(conn2);
        drop(conn1);
        pool.close().await;
    }
}
