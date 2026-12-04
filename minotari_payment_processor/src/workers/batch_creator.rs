use anyhow::Context;
use log::{error, info, warn};
use sqlx::{FromRow, SqlitePool};
use std::collections::HashMap;
use tokio::time::{self, Duration};
use uuid::Uuid;

use crate::db::{
    payment::{Payment, PaymentStatus},
    payment_batch::PaymentBatch,
};
use crate::utils::log::mask_string;
use crate::{MAX_BATCH_PAYMENT_AMOUNT, MAX_BATCH_SIZE};

const DEFAULT_SLEEP_SECS: u64 = 10 * 60; // 10 minutes

#[derive(FromRow)]
struct ReceivableRow {
    id: String,
    amount: i64,
}

pub async fn run(db_pool: SqlitePool, sleep_secs: Option<u64>) {
    let sleep_duration = Duration::from_secs(sleep_secs.unwrap_or(DEFAULT_SLEEP_SECS));

    info!(
        interval:? = sleep_duration;
        "Batch Creator worker started"
    );

    loop {
        match process_payment_cycle(&db_pool).await {
            Ok(more_batches_expected) => {
                if !more_batches_expected {
                    time::sleep(sleep_duration).await;
                } else {
                    info!("Max batch size reached. Continuing to next cycle immediately.");
                }
            },
            Err(e) => {
                error!(
                    error:% = e;
                    "Batch Creator worker critical error. Sleeping..."
                );
                time::sleep(sleep_duration).await;
            },
        }
    }
}

async fn process_payment_cycle(db_pool: &SqlitePool) -> Result<bool, anyhow::Error> {
    let mut conn = db_pool.acquire().await.context("Failed to acquire DB connection")?;

    let limit = MAX_BATCH_SIZE as i64;
    let payments = Payment::find_receivable_payments(&mut conn, limit)
        .await
        .context("Failed to find receivable payments")?;
    drop(conn);

    let payments_count = payments.len();

    if payments.is_empty() {
        return Ok(false);
    }

    info!(
        count = payments_count;
        "Found receivable payments to process"
    );

    let mut payments_by_account: HashMap<String, Vec<Payment>> = HashMap::new();
    for payment in payments {
        payments_by_account
            .entry(payment.account_name.clone())
            .or_default()
            .push(payment);
    }

    let mut any_progressed = false;
    let mut first_error: Option<anyhow::Error> = None;

    for (account_name, account_payments) in payments_by_account {
        info!(
            account = &*mask_string(&account_name),
            count = account_payments.len();
            "Processing group for account"
        );

        match process_account_batch(db_pool, &account_name, &account_payments).await {
            Ok(_) => {
                any_progressed = true;
            },
            Err(e) => {
                error!(
                    account = &*mask_string(&account_name),
                    error:? = e;
                    "Failed to create batch for account"
                );
                if first_error.is_none() {
                    first_error = Some(e);
                }
            },
        }
    }

    if !any_progressed && let Some(err) = first_error {
        return Err(err);
    }

    Ok(payments_count == MAX_BATCH_SIZE && any_progressed)
}

async fn process_account_batch(
    db_pool: &SqlitePool,
    account_name: &str,
    payments: &[Payment],
) -> Result<usize, anyhow::Error> {
    if payments.is_empty() {
        return Ok(0);
    }

    let candidate_ids: Vec<String> = payments.iter().map(|p| p.id.clone()).collect();
    let candidate_json = serde_json::to_string(&candidate_ids).context("Failed to serialize candidate payment IDs")?;
    let status_received = PaymentStatus::Received.to_string();

    let mut tx = db_pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("Failed to start immediate transaction")?;

    // Re-verify inside the write-locked transaction that each candidate is still RECEIVED and unbatched,
    // preventing concurrently cancelled payments from being resurrected back into BATCHED.
    let active_rows: Vec<ReceivableRow> = sqlx::query_as(
        r#"
        SELECT id, amount
        FROM payments
        WHERE id IN (SELECT value FROM json_each(?))
          AND status = ?
          AND payment_batch_id IS NULL
        ORDER BY rowid ASC
        "#,
    )
    .bind(&candidate_json)
    .bind(&status_received)
    .fetch_all(&mut *tx)
    .await
    .context("Failed to lock and verify receivable payments")?;

    if active_rows.is_empty() {
        tx.commit().await.context("Failed to commit empty batch check")?;
        return Ok(0);
    }

    let mut invalid_ids = Vec::new();
    let mut chunks: Vec<Vec<String>> = Vec::new();
    let mut current_chunk: Vec<String> = Vec::new();
    let mut current_sum: i64 = 0;

    for row in active_rows {
        if row.amount <= 0 || row.amount > MAX_BATCH_PAYMENT_AMOUNT {
            warn!(
                payment_id = &*row.id,
                amount = row.amount;
                "Marking receivable payment with out-of-bounds amount as FAILED"
            );
            invalid_ids.push(row.id);
            continue;
        }

        let next_sum = current_sum.checked_add(row.amount);
        if !current_chunk.is_empty()
            && (current_chunk.len() >= MAX_BATCH_SIZE || next_sum.is_none_or(|s| s > MAX_BATCH_PAYMENT_AMOUNT))
        {
            chunks.push(std::mem::take(&mut current_chunk));
            current_sum = 0;
        }

        current_sum += row.amount;
        current_chunk.push(row.id);
    }

    if !current_chunk.is_empty() {
        chunks.push(current_chunk);
    }

    if !invalid_ids.is_empty() {
        Payment::update_payments_to_failed(
            &mut tx,
            &invalid_ids,
            "Payment amount exceeds safe batch locking bounds",
        )
        .await
        .context("Failed to mark out-of-bounds payments as failed")?;
    }

    let mut created_batches = 0usize;
    for chunk_ids in chunks {
        let pr_idempotency_key = Uuid::new_v4().to_string();

        info!(
            account = &*mask_string(account_name),
            idempotency_key = &*pr_idempotency_key,
            payment_count = chunk_ids.len();
            "Creating batch for Account"
        );

        let batch = PaymentBatch::create_with_payments(&mut tx, account_name, &pr_idempotency_key, &chunk_ids)
            .await
            .with_context(|| format!("Failed to create batch entry for account {}", account_name))?;

        info!(
            target: "audit",
            batch_id = &*batch.id,
            account = &*mask_string(account_name),
            count = chunk_ids.len();
            "Batch Created Successfully"
        );
        created_batches += 1;
    }

    tx.commit().await.context("Failed to commit batch transaction")?;

    Ok(created_batches)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{init_db, payment::PaymentStatus, payment_batch::PaymentBatchStatus};

    #[tokio::test]
    async fn does_not_resurrect_cancelled_payments_and_skips_all_cancelled_groups() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        let p1 = Payment::create(&mut conn, "c1", "default", "addr1", 10_000, None, None)
            .await
            .unwrap();
        let p2 = Payment::create(&mut conn, "c2", "default", "addr2", 20_000, None, None)
            .await
            .unwrap();

        // Snapshot taken by batch_creator before p1 is cancelled via API
        let receivable_snapshot = Payment::find_receivable_payments(&mut conn, 100).await.unwrap();
        assert_eq!(receivable_snapshot.len(), 2);

        // Concurrent cancellation commits before process_account_batch runs
        Payment::update_to_cancelled(&mut conn, &p1.id).await.unwrap();

        process_account_batch(&pool, "default", &receivable_snapshot)
            .await
            .unwrap();

        // p1 MUST remain CANCELLED (never resurrected to BATCHED!), while p2 is BATCHED
        let p1_after = Payment::get_by_id(&mut conn, &p1.id).await.unwrap().unwrap();
        let p2_after = Payment::get_by_id(&mut conn, &p2.id).await.unwrap().unwrap();
        assert!(
            matches!(p1_after.status, PaymentStatus::Cancelled),
            "cancelled payment p1 was resurrected into {:?}",
            p1_after.status
        );
        assert!(p1_after.payment_batch_id.is_none());
        assert!(matches!(p2_after.status, PaymentStatus::Batched));
        assert!(p2_after.payment_batch_id.is_some());

        // If all payments in the snapshot were cancelled, zero empty batches should be created
        let p3 = Payment::create(&mut conn, "c3", "other", "addr3", 30_000, None, None)
            .await
            .unwrap();
        let snap2 = vec![p3.clone()];
        Payment::update_to_cancelled(&mut conn, &p3.id).await.unwrap();
        process_account_batch(&pool, "other", &snap2).await.unwrap();

        let batches = PaymentBatch::find_by_status(&mut conn, PaymentBatchStatus::PendingBatching)
            .await
            .unwrap();
        assert_eq!(
            batches.len(),
            1,
            "expected no batch to be created for all-cancelled group"
        );
    }

    #[tokio::test]
    async fn splits_account_payments_before_batch_amount_overflows_fee_buffer() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        let half_plus = (i64::MAX / 2) + 100_000;
        Payment::create(&mut conn, "big-1", "default", "addr1", half_plus, None, None)
            .await
            .unwrap();
        Payment::create(&mut conn, "big-2", "default", "addr2", half_plus, None, None)
            .await
            .unwrap();

        process_payment_cycle(&pool).await.unwrap();

        let batches = PaymentBatch::find_by_status(&mut conn, PaymentBatchStatus::PendingBatching)
            .await
            .unwrap();
        assert_eq!(
            batches.len(),
            2,
            "two large payments whose sum overflows i64::MAX - FEE_BUFFER_AMOUNT must be split into 2 batches"
        );
        for batch in &batches {
            let items = Payment::find_by_batch_id(&mut conn, &batch.id).await.unwrap();
            let sum = items.iter().try_fold(0i64, |acc, p| acc.checked_add(p.amount));
            assert!(
                sum.and_then(|s| s.checked_add(200_000)).is_some(),
                "batch payment sum + fee buffer overflowed i64"
            );
        }
    }

    #[tokio::test]
    async fn quarantines_corrupt_out_of_bounds_receivable_rows_without_poisoning_valid_payments() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        let bad = Payment::create(&mut conn, "corrupt-max", "default", "addr1", i64::MAX, None, None)
            .await
            .unwrap();
        let good = Payment::create(&mut conn, "valid-ok", "default", "addr2", 50_000, None, None)
            .await
            .unwrap();

        let more = process_payment_cycle(&pool).await.unwrap();
        assert!(!more);

        let bad_after = Payment::get_by_id(&mut conn, &bad.id).await.unwrap().unwrap();
        let good_after = Payment::get_by_id(&mut conn, &good.id).await.unwrap().unwrap();
        assert!(matches!(bad_after.status, PaymentStatus::Failed));
        assert!(matches!(good_after.status, PaymentStatus::Batched));
    }
}
