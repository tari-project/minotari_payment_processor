use anyhow::{Context, anyhow};
use log::{debug, error, info, warn};
use minotari_node_wallet_client::{BaseNodeWalletClient, http::Client};
use sqlx::SqlitePool;
use tari_common_types::payment_reference::generate_payment_reference;
use tari_common_types::types::FixedHash;
use tari_transaction_components::offline_signing::models::{SignedOneSidedTransactionResult, TransactionResult};
use tari_transaction_components::rpc::models::TxLocation;
use tari_utilities::byte_array::ByteArray;
use tokio::time::{self, Duration};

use crate::db::block_header::BlockHeader;
use crate::db::event::{Event, EventType};
use crate::db::payment::Payment;
use crate::db::payment_batch::BatchPayload;
use crate::db::payment_batch::StepPayload;
use crate::db::payment_batch::{PaymentBatch, PaymentBatchStatus};

const DEFAULT_SLEEP_SECS: u64 = 60;
const MAX_STORED_HEADERS_BACKFILL: u64 = 2000;

struct ChainTip {
    height: u64,
    hash: String,
    prev_hash: String,
}

fn calculate_confirmations(tip_height: u64, mined_height: u64) -> u64 {
    tip_height
        .checked_sub(mined_height)
        .map_or(0, |depth| depth.saturating_add(1))
}

pub async fn run(db_pool: SqlitePool, base_node_client: Client, sleep_secs: Option<u64>, required_confirmations: u64) {
    let sleep_secs = sleep_secs.unwrap_or(DEFAULT_SLEEP_SECS);
    info!(
        interval = sleep_secs,
        required_confirmations = required_confirmations;
        "Confirmation Checker worker started"
    );

    let mut interval = time::interval(Duration::from_secs(sleep_secs));

    loop {
        interval.tick().await;
        if let Err(e) = check_transaction_confirmations(&db_pool, &base_node_client, required_confirmations).await {
            error!(
                error:? = e;
                "Confirmation Checker worker error"
            );
        }
    }
}

async fn check_transaction_confirmations(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    required_confirmations: u64,
) -> Result<(), anyhow::Error> {
    // First, detect whether the chain tip advanced or reorged without overwriting stored headers yet.
    if let Some((new_tip, reorg_height)) = detect_chain_tip_and_reorg(db_pool, base_node_client).await? {
        // Reconcile all affected confirmed batches BEFORE committing the new chain headers.
        // If reconciling any batch fails (e.g. transient Base Node RPC failure during a reorg),
        // propagating the error preserves the pre-reorg stored headers so the next cycle retries.
        if let Some(reorg_height) = reorg_height {
            handle_reorg_at_height(
                db_pool,
                base_node_client,
                reorg_height,
                new_tip.height,
                required_confirmations,
            )
            .await?;
        }

        update_stored_headers(
            db_pool,
            base_node_client,
            new_tip.height,
            &new_tip.hash,
            &new_tip.prev_hash,
            reorg_height,
        )
        .await?;
    }

    // Then process batches awaiting confirmation
    let mut conn = db_pool.acquire().await?;
    let batches = PaymentBatch::find_by_status(&mut conn, PaymentBatchStatus::AwaitingConfirmation).await?;

    if !batches.is_empty() {
        info!(
            count = batches.len();
            "Found batches awaiting confirmation"
        );
    }

    for batch in batches {
        if let Err(e) = process_single_batch(db_pool, base_node_client, &batch, required_confirmations).await {
            let error_message = e.to_string();
            error!(
                batch_id = &*batch.id,
                error = &*error_message;
                "Error checking confirmation for batch. Incrementing retry count."
            );

            if let Err(db_err) = PaymentBatch::increment_retry_count(&mut conn, &batch.id, &error_message).await {
                error!(
                    batch_id = &*batch.id,
                    error:? = db_err;
                    "Failed to update retry count for batch"
                );
            }
        }
    }

    Ok(())
}

/// Compares the Base Node's current chain tip against stored headers without mutating the database.
/// Returns `Ok(None)` when the chain tip is unchanged, or `Ok(Some((new_tip, reorg_height)))` when
/// stored headers need to be updated (with `reorg_height = Some(h)` if stored blocks at `>= h` were invalidated).
async fn detect_chain_tip_and_reorg(
    db_pool: &SqlitePool,
    base_node_client: &Client,
) -> Result<Option<(ChainTip, Option<u64>)>, anyhow::Error> {
    let tip_info = base_node_client
        .get_tip_info()
        .await
        .context("Failed to get tip info from Base Node")?;

    let metadata = tip_info.metadata.ok_or_else(|| anyhow!("Tip info missing metadata"))?;

    let new_tip_height = metadata.best_block_height();
    let new_tip_hash = hex::encode(metadata.best_block_hash());

    let tip_header = base_node_client
        .get_header_by_height(new_tip_height)
        .await
        .context("Failed to get tip header from Base Node")?
        .into_iter()
        .find(|h| hex::encode(h.hash) == new_tip_hash)
        .ok_or_else(|| anyhow!("Tip header not found at reported height"))?;

    let new_tip_prev_hash = hex::encode(tip_header.prev_hash);

    let mut conn = db_pool.acquire().await?;

    // Get our stored tip
    let stored_tip = BlockHeader::get_tip(&mut conn).await?;

    let reorg_height = match stored_tip {
        None => {
            // First time running - no stored headers yet
            info!(
                tip_height = new_tip_height,
                tip_hash = new_tip_hash.as_str();
                "No stored headers - initializing header tracking"
            );
            None
        },
        Some(stored) => {
            if stored.header_hash == new_tip_hash {
                // Same tip - no change
                debug!(tip_height = new_tip_height; "Chain tip unchanged");
                return Ok(None);
            }

            let stored_height = u64::try_from(stored.height).unwrap_or(0);
            if stored_height.checked_add(1) == Some(new_tip_height) && stored.header_hash == new_tip_prev_hash {
                // Normal case: new block extends our known chain by 1 block
                debug!(
                    old_height = stored.height,
                    new_height = new_tip_height;
                    "Chain extended by 1 block"
                );
                None
            } else {
                // Chain advanced by multiple blocks or reorganized - walk back to check ancestry
                info!(
                    stored_height = stored.height,
                    stored_hash = stored.header_hash.as_str(),
                    new_tip_height = new_tip_height,
                    new_tip_hash = new_tip_hash.as_str();
                    "Checking chain ancestry against stored headers"
                );

                find_reorg_height(db_pool, base_node_client, &stored, new_tip_height).await?
            }
        },
    };

    Ok(Some((
        ChainTip {
            height: new_tip_height,
            hash: new_tip_hash,
            prev_hash: new_tip_prev_hash,
        },
        reorg_height,
    )))
}

/// Finds the height at which a reorg occurred by walking back from the new tip
/// until we find a block hash that matches our stored chain.
async fn find_reorg_height(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    stored_tip: &BlockHeader,
    new_tip_height: u64,
) -> Result<Option<u64>, anyhow::Error> {
    let mut conn = db_pool.acquire().await?;
    let stored_height = u64::try_from(stored_tip.height).unwrap_or(0);

    // Start from the minimum of stored tip height and new tip height
    let mut check_height = std::cmp::min(stored_height, new_tip_height);

    // Walk back through the chain to find where they diverge
    loop {
        // Get the header at this height from the base node
        let header = base_node_client
            .get_header_by_height(check_height)
            .await
            .context("Failed to get header from base node")?;

        let node_header = header.ok_or_else(|| anyhow!("No header returned for height {}", check_height))?;

        let node_hash = hex::encode(node_header.hash);

        // Check if we have this header stored
        if let Some(stored_header) = BlockHeader::get_by_height(&mut conn, check_height).await? {
            if stored_header.header_hash == node_hash {
                if check_height == stored_height {
                    // Our stored tip is an ancestor of the new tip; zero stored headers were orphaned.
                    debug!(
                        stored_height = stored_height,
                        new_tip_height = new_tip_height;
                        "Stored tip matches canonical chain - chain extended by multiple blocks"
                    );
                    return Ok(None);
                }
                // Found the common ancestor strictly below stored_height - reorg happened at the next block
                let reorg_at = check_height + 1;
                info!(
                    common_ancestor_height = check_height,
                    reorg_height = reorg_at;
                    "Found common ancestor - reorg detected"
                );
                return Ok(Some(reorg_at));
            }
        } else {
            // We don't have this height stored - we've gone back further than our history
            // This shouldn't normally happen if we store 2000 blocks
            warn!(
                height = check_height;
                "No stored header at height - cannot determine exact reorg point"
            );
            // Consider all our stored history as potentially reorged
            let oldest_stored = sqlx::query_scalar!(r#"SELECT MIN(height) as "height: i64" FROM block_headers"#)
                .fetch_one(&mut *conn)
                .await?;

            if let Some(oldest) = oldest_stored {
                return Ok(Some(oldest as u64));
            }
            return Ok(None);
        }

        if check_height == 0 {
            // Reached genesis - this shouldn't happen in practice
            return Err(anyhow!(
                "Reorg detection reached genesis without finding common ancestor"
            ));
        }

        check_height -= 1;
    }
}

/// Updates the stored block headers with the current chain state.
/// If a reorg_height is provided, deletes all headers at and above that height first.
async fn update_stored_headers(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    tip_height: u64,
    tip_hash: &str,
    tip_prev_hash: &str,
    reorg_height: Option<u64>,
) -> Result<(), anyhow::Error> {
    let mut conn = db_pool.acquire().await?;

    // If a reorg was detected, delete invalidated headers first
    if let Some(reorg_at) = reorg_height {
        let deleted = BlockHeader::delete_at_and_above_height(&mut conn, reorg_at).await?;
        info!(
            deleted_headers = deleted,
            from_height = reorg_at;
            "Deleted invalidated block headers due to reorg"
        );
    }

    // Get our current stored tip (after potential deletion)
    let stored_tip = BlockHeader::get_tip(&mut conn).await?;
    let raw_start_height = match stored_tip {
        Some(tip) => {
            let stored_height = u64::try_from(tip.height).unwrap_or(0);
            if stored_height < tip_height {
                Some(stored_height + 1)
            } else {
                None
            }
        },
        // Either first initialization (store tip_height, including height 0) or all stored headers
        // were wiped by a reorg at/below our oldest stored block (backfill from reorg_height).
        None => Some(reorg_height.unwrap_or(tip_height).min(tip_height)),
    };

    // If we have headers to store, backfill up to tip_height (bounded to MAX_STORED_HEADERS_BACKFILL)
    if let Some(raw_start) = raw_start_height {
        let start_height = raw_start.max(tip_height.saturating_sub(MAX_STORED_HEADERS_BACKFILL));

        // Fetch and store missing headers
        for height in start_height..=tip_height {
            let (hash, prev_hash) = if height == tip_height {
                // Use the tip info we already have
                (tip_hash.to_string(), tip_prev_hash.to_string())
            } else {
                // Fetch from base node
                let header = base_node_client
                    .get_header_by_height(height)
                    .await
                    .context("Failed to get header from base node")?;

                let header = header.ok_or_else(|| anyhow!("No header returned for height {}", height))?;

                (hex::encode(header.hash), hex::encode(header.prev_hash))
            };

            BlockHeader::upsert(&mut conn, height, &hash, &prev_hash).await?;
        }

        debug!(
            from_height = start_height,
            to_height = tip_height;
            "Updated stored headers"
        );
    }

    // Prune old headers to keep only the last 2000
    BlockHeader::prune_old_headers(&mut conn).await?;

    Ok(())
}

/// Handles a reorg at the specified height by checking all transactions that may have been affected.
async fn handle_reorg_at_height(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    reorg_height: u64,
    tip_height: u64,
    required_confirmations: u64,
) -> Result<(), anyhow::Error> {
    info!(
        target: "audit",
        reorg_height = reorg_height,
        tip_height = tip_height;
        "Handling reorg at height - checking all affected transactions"
    );

    let mut conn = db_pool.acquire().await?;

    // Include both blocks at/after reorg_height and, if the reorg switched to a shorter chain,
    // any previously confirmed batches whose confirmation depth dropped below required_confirmations.
    let min_affected_height = if required_confirmations > 0 {
        std::cmp::min(
            reorg_height,
            tip_height.saturating_add(2).saturating_sub(required_confirmations),
        )
    } else {
        reorg_height
    };

    let affected_batches = PaymentBatch::find_confirmed_at_or_after_height(&mut conn, min_affected_height).await?;

    if affected_batches.is_empty() {
        info!(reorg_height = reorg_height; "No confirmed batches affected by reorg");
        return Ok(());
    }

    warn!(
        count = affected_batches.len(),
        reorg_height = reorg_height,
        min_affected_height = min_affected_height;
        "Found confirmed batches potentially affected by reorg"
    );

    // Reconcile every affected batch; propagate the first error if any batch could not be verified
    // so stored block headers are not advanced past an unreconciled reorg.
    let mut first_error: Option<anyhow::Error> = None;
    for batch in affected_batches {
        if let Err(e) =
            check_and_handle_batch_reorg(db_pool, base_node_client, &batch, tip_height, required_confirmations).await
        {
            error!(
                batch_id = &*batch.id,
                error:? = e;
                "Error handling reorg for batch"
            );
            if first_error.is_none() {
                first_error = Some(e);
            }
        }
    }

    if let Some(err) = first_error {
        return Err(err);
    }

    Ok(())
}

/// Checks a single batch to see if it was affected by a reorg and handles it accordingly.
async fn check_and_handle_batch_reorg(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    batch: &PaymentBatch,
    tip_height: u64,
    required_confirmations: u64,
) -> Result<(), anyhow::Error> {
    let batch_id = &batch.id;

    let payload = match &batch.signed_tx_json {
        Some(payload) => BatchPayload::from_json(payload)?,
        None => return Err(anyhow!("Confirmed batch {} has no signed_tx_json", batch_id)),
    };

    let signed_tx_json = match &payload.steps[..] {
        [step] => match &step.payload {
            StepPayload::Signed(s) => s,
            StepPayload::Unsigned(_) => return Err(anyhow!("Payload is not signed!")),
        },
        _ => return Err(anyhow!("Batch {} does not have exactly one step", batch_id)),
    };

    let signed_tx = SignedOneSidedTransactionResult::from_json(signed_tx_json)?;

    let kernel = signed_tx
        .signed_transaction
        .transaction
        .body
        .kernels()
        .first()
        .ok_or_else(|| anyhow!("Transaction has no kernels"))?;

    let excess_sig_nonce = kernel.excess_sig.get_compressed_public_nonce().to_vec();
    let excess_sig_sig = kernel.excess_sig.get_signature().to_vec();

    let tx_query_response = base_node_client
        .transaction_query(excess_sig_nonce, excess_sig_sig)
        .await
        .context("Failed to query transaction from Base Node for reorg check")?;

    match tx_query_response.location {
        TxLocation::Mined => {
            let new_height = tx_query_response
                .mined_height
                .ok_or_else(|| anyhow!("Mined transaction missing mined_height"))?;
            let current_header_bytes = tx_query_response
                .mined_header_hash
                .as_ref()
                .ok_or_else(|| anyhow!("Mined transaction missing mined_header_hash"))?;
            let current_hash = hex::encode(current_header_bytes);
            let confirmations = calculate_confirmations(tip_height, new_height);

            if new_height > tip_height || confirmations < required_confirmations {
                warn!(
                    batch_id = batch_id.as_str(),
                    new_height = new_height,
                    tip_height = tip_height,
                    confirmations = confirmations,
                    required = required_confirmations;
                    "Confirmed transaction has insufficient confirmations after reorg - reverting"
                );
                handle_reorg(db_pool, batch).await?;
            } else if batch.mined_header_hash.as_deref() != Some(current_hash.as_str())
                || batch.mined_height != Some(new_height as i64)
            {
                warn!(
                    batch_id = batch_id.as_str(),
                    stored_hash:? = batch.mined_header_hash,
                    current_hash = current_hash.as_str();
                    "Transaction re-mined in different block after reorg"
                );
                handle_reorg_and_remine(db_pool, batch, &signed_tx, &tx_query_response).await?;
            } else {
                debug!(batch_id = batch_id.as_str(); "Transaction still in same block after reorg check");
            }
        },
        TxLocation::InMempool => {
            warn!(
                batch_id = batch_id.as_str(),
                original_height:? = batch.mined_height;
                "Confirmed transaction found in mempool - REORG DETECTED"
            );
            handle_reorg(db_pool, batch).await?;
        },
        TxLocation::None | TxLocation::NotStored => {
            warn!(
                batch_id = batch_id.as_str(),
                original_height:? = batch.mined_height,
                location:? = tx_query_response.location;
                "Confirmed transaction not found on chain - REORG DETECTED"
            );
            handle_reorg(db_pool, batch).await?;
        },
    }

    Ok(())
}

async fn process_single_batch(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    batch: &PaymentBatch,
    required_confirmations: u64,
) -> Result<(), anyhow::Error> {
    let batch_id = &batch.id;

    info!(batch_id = batch_id.as_str(); "Checking status for Batch");

    let payload = match &batch.signed_tx_json {
        Some(payload) => BatchPayload::from_json(payload)?,
        None => return Err(anyhow!("Batch {} has no signed_tx_json", batch_id)),
    };
    let signed_tx_json = match &payload.steps[..] {
        [step] => match &step.payload {
            StepPayload::Signed(s) => s,
            StepPayload::Unsigned(_) => return Err(anyhow!("Payload is not signed!")),
        },
        _ => return Err(anyhow!("Batch {} does not have exactly one step", batch_id)),
    };

    let signed_tx = SignedOneSidedTransactionResult::from_json(signed_tx_json)?;

    let kernel = signed_tx
        .signed_transaction
        .transaction
        .body
        .kernels()
        .first()
        .ok_or_else(|| anyhow!("Transaction has no kernels"))?;

    let excess_sig_nonce = kernel.excess_sig.get_compressed_public_nonce().to_vec();
    let excess_sig_sig = kernel.excess_sig.get_signature().to_vec();

    debug!(
        batch_id = batch_id.as_str(),
        nonce_preview:? = &excess_sig_nonce[0..4];
        "Querying Base Node for Kernel Signature"
    );

    let tx_query_response = base_node_client
        .transaction_query(excess_sig_nonce, excess_sig_sig)
        .await
        .context("Failed to query transaction from Base Node")?;

    match tx_query_response.location {
        TxLocation::Mined => {
            info!(batch_id = batch_id.as_str(); "Location 'Mined'. Processing confirmations...");
            handle_mined_transaction(
                db_pool,
                base_node_client,
                batch_id,
                &tx_query_response,
                &signed_tx,
                required_confirmations,
            )
            .await?
        },
        TxLocation::InMempool => {
            info!(batch_id = batch_id.as_str(); "Batch is currently in the mempool, awaiting mining.");
        },
        TxLocation::None | TxLocation::NotStored => {
            warn!(
                batch_id = batch_id.as_str(),
                location:? = tx_query_response.location;
                "Batch location returned as Not Found/None"
            );
            return Err(anyhow!(
                "Transaction not found on Base Node (Location: {:?}). It may have been dropped or reorged.",
                tx_query_response.location
            ));
        },
    }

    Ok(())
}

async fn handle_mined_transaction(
    db_pool: &SqlitePool,
    base_node_client: &Client,
    batch_id: &str,
    tx_query_response: &tari_transaction_components::rpc::models::TxQueryResponse,
    signed_tx: &SignedOneSidedTransactionResult,
    required_confirmations: u64,
) -> Result<(), anyhow::Error> {
    let mined_height = tx_query_response
        .mined_height
        .ok_or_else(|| anyhow!("Mined transaction missing mined_height"))?;

    let tip_info = base_node_client
        .get_tip_info()
        .await
        .context("Failed to get tip info from Base Node")?;

    let best_block_height = tip_info
        .metadata
        .ok_or_else(|| anyhow!("Tip info missing metadata"))?
        .best_block_height();

    let confirmations = calculate_confirmations(best_block_height, mined_height);

    info!(
        batch_id = batch_id,
        mined_height = mined_height,
        tip_height = best_block_height,
        confirmations = confirmations,
        required = required_confirmations;
        "Batch Confirmation Status"
    );

    if best_block_height >= mined_height && confirmations >= required_confirmations {
        info!(batch_id = batch_id; "Confirmation threshold reached. Finalizing...");

        let mined_header_hash = tx_query_response
            .mined_header_hash
            .clone()
            .ok_or_else(|| anyhow!("Mined transaction missing mined_header_hash"))?;
        let mined_timestamp = tx_query_response
            .mined_timestamp
            .ok_or_else(|| anyhow!("Mined transaction missing mined_timestamp"))?;

        let mut tx = db_pool.begin().await.context("Failed to begin DB transaction")?;

        PaymentBatch::update_to_confirmed(
            &mut tx,
            batch_id,
            mined_height,
            mined_header_hash.clone(),
            mined_timestamp,
        )
        .await
        .context("Failed to update batch to Confirmed")?;

        let associated_payments = Payment::find_by_batch_id(&mut tx, batch_id)
            .await
            .context("Failed to fetch associated payments")?;

        info!(
            batch_id = batch_id,
            count = associated_payments.len();
            "Marking associated payments as confirmed"
        );

        let sent_hashes = &signed_tx.signed_transaction.sent_hashes;
        anyhow::ensure!(
            associated_payments.len() == sent_hashes.len(),
            "Mismatch between associated payments count ({}) and sent hashes count ({})",
            associated_payments.len(),
            sent_hashes.len()
        );

        let mined_header_hash = FixedHash::try_from(mined_header_hash)?;
        for (payment, sent_hash) in associated_payments.iter().zip(sent_hashes) {
            let payref = hex::encode(generate_payment_reference(&mined_header_hash, sent_hash));
            Payment::update_payment_to_confirmed(&mut tx, &payment.id, &payref).await?;
        }
        tx.commit().await.context("Failed to commit DB transaction")?;

        info!(
            target: "audit",
            batch_id = batch_id,
            height = mined_height,
            timestamp = mined_timestamp;
            "Batch successfully CONFIRMED"
        );
    } else {
        info!(
            batch_id = batch_id,
            current = confirmations,
            required = required_confirmations;
            "Batch awaiting more confirmations"
        );
    }

    Ok(())
}

/// Handles a reorg by reverting the batch and its payments back to their pre-confirmation state.
async fn handle_reorg(db_pool: &SqlitePool, batch: &PaymentBatch) -> Result<(), anyhow::Error> {
    let batch_id = &batch.id;
    let original_height = batch.mined_height;

    info!(
        target: "audit",
        batch_id = batch_id.as_str(),
        original_height:? = original_height;
        "Handling reorg - reverting batch and payments"
    );

    let mut tx = db_pool
        .begin()
        .await
        .context("Failed to begin DB transaction for reorg handling")?;

    // Revert payments in this batch back to BATCHED status
    Payment::revert_payments_to_batched_due_to_reorg(&mut tx, batch_id)
        .await
        .context("Failed to revert payments due to reorg")?;

    // Revert the batch back to AWAITING_CONFIRMATION status
    PaymentBatch::revert_to_awaiting_confirmation_due_to_reorg(&mut tx, batch_id, original_height)
        .await
        .context("Failed to revert batch due to reorg")?;

    tx.commit()
        .await
        .context("Failed to commit reorg handling transaction")?;

    warn!(
        target: "audit",
        batch_id = batch_id.as_str(),
        original_height:? = original_height;
        "REORG HANDLED - batch reverted to AWAITING_CONFIRMATION, payments reverted to BATCHED"
    );

    Ok(())
}

/// Handles the case where a transaction was reorged and re-mined in a different block that already satisfies
/// `required_confirmations`.
async fn handle_reorg_and_remine(
    db_pool: &SqlitePool,
    batch: &PaymentBatch,
    signed_tx: &SignedOneSidedTransactionResult,
    tx_query_response: &tari_transaction_components::rpc::models::TxQueryResponse,
) -> Result<(), anyhow::Error> {
    let batch_id = batch.id.as_str();
    let original_height = batch.mined_height;
    let new_height = tx_query_response
        .mined_height
        .ok_or_else(|| anyhow!("Missing mined_height in response"))?;
    let new_header_hash = tx_query_response
        .mined_header_hash
        .clone()
        .ok_or_else(|| anyhow!("Missing mined_header_hash in response"))?;
    let new_timestamp = tx_query_response
        .mined_timestamp
        .ok_or_else(|| anyhow!("Missing mined_timestamp in response"))?;
    let new_header_hash_fixed = FixedHash::try_from(new_header_hash)?;
    let header_hash_hex = hex::encode(new_header_hash_fixed);

    info!(
        target: "audit",
        batch_id = batch_id,
        new_height = new_height,
        new_header_hash = header_hash_hex.as_str();
        "Transaction re-mined after reorg - updating mined info"
    );

    let mut tx = db_pool
        .begin()
        .await
        .context("Failed to begin DB transaction for reorg re-mine")?;

    let associated_payments = Payment::find_by_batch_id(&mut tx, batch_id)
        .await
        .context("Failed to fetch associated payments for reorg re-mine")?;
    let sent_hashes = &signed_tx.signed_transaction.sent_hashes;
    anyhow::ensure!(
        associated_payments.len() == sent_hashes.len(),
        "Mismatch between associated payments count ({}) and sent hashes count ({})",
        associated_payments.len(),
        sent_hashes.len()
    );

    // Update the batch with new mined info (keeping CONFIRMED status)
    let new_height_i64 = new_height as i64;
    let new_timestamp_i64 = new_timestamp as i64;
    sqlx::query!(
        r#"
        UPDATE payment_batches
        SET mined_height = ?, mined_header_hash = ?, mined_timestamp = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        "#,
        new_height_i64,
        header_hash_hex,
        new_timestamp_i64,
        batch_id
    )
    .execute(&mut *tx)
    .await
    .context("Failed to update batch with new mined info after reorg")?;

    for (payment, sent_hash) in associated_payments.iter().zip(sent_hashes) {
        let new_payref = hex::encode(generate_payment_reference(&new_header_hash_fixed, sent_hash));
        sqlx::query!(
            r#"
                UPDATE payments
                SET payref = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
                "#,
            new_payref,
            payment.id
        )
        .execute(&mut *tx)
        .await
        .context("Failed to update payment payref after reorg re-mine")?;
    }

    Event::insert(
        &mut tx,
        EventType::TransactionReorged,
        format!(
            "Batch re-mined in different block after chain reorg (original height: {:?}, new height: {})",
            original_height, new_height
        ),
        Some(serde_json::json!({
            "original_height": original_height,
            "new_height": new_height,
            "new_header_hash": header_hash_hex,
            "new_status": "CONFIRMED"
        })),
        batch.account_name.clone(),
        None,
        Some(batch.id.clone()),
    )
    .await
    .context("Failed to insert reorg re-mine audit event")?;

    tx.commit()
        .await
        .context("Failed to commit reorg re-mine transaction")?;

    info!(
        target: "audit",
        batch_id = batch_id,
        new_height = new_height;
        "Batch mined info updated after reorg re-mine"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{
        Json, Router,
        extract::{Query, State},
        http::StatusCode,
        response::IntoResponse,
        routing::get,
    };
    use serde::Deserialize;
    use tari_common_types::{
        chain_metadata::ChainMetadata,
        tari_address::TariAddress,
        transaction::TxId,
        types::{CompressedCommitment, CompressedSignature, PrivateKey},
    };
    use tari_transaction_components::{
        MicroMinotari,
        offline_signing::models::{
            OneSidedTransactionInfo, PrepareOneSidedTransactionForSigningResult, SignedTransaction, get_latest_version,
        },
        rpc::models::{BlockHeader as RpcBlockHeader, TipInfoResponse, TxQueryResponse},
        tari_proof_of_work::ProofOfWork,
        transaction_components::{KernelFeatures, MemoField, Transaction, TransactionKernel},
    };
    use tari_utilities::epoch_time::EpochTime;
    use tokio::net::TcpListener;
    use url::Url;

    use super::*;
    use crate::db::{event::EventFilter, init_db, payment::PaymentStatus, payment_batch::TransactionStep};

    #[derive(Clone, Default)]
    struct MockNodeState {
        tip_height: u64,
        tip_hash: FixedHash,
        headers: HashMap<u64, (FixedHash, FixedHash)>,
        tx_location: TxLocationSnapshot,
        fail_tx_query: bool,
        tx_query_calls: Arc<AtomicUsize>,
    }

    #[derive(Clone)]
    struct TxLocationSnapshot {
        location: TxLocation,
        mined_height: Option<u64>,
        mined_header_hash: Option<Vec<u8>>,
        mined_timestamp: Option<u64>,
    }

    impl Default for TxLocationSnapshot {
        fn default() -> Self {
            Self {
                location: TxLocation::NotStored,
                mined_height: None,
                mined_header_hash: None,
                mined_timestamp: None,
            }
        }
    }

    #[derive(Deserialize)]
    struct HeightQuery {
        height: u64,
    }

    fn fixed_hash_byte(tag: u8, height: u64) -> FixedHash {
        let mut bytes = [0u8; 32];
        bytes[0] = tag;
        bytes[1..9].copy_from_slice(&height.to_be_bytes());
        FixedHash::from(bytes)
    }

    fn set_chain(state: &mut MockNodeState, branch_tag: u8, max_height: u64) {
        state.headers.clear();
        let genesis_hash = fixed_hash_byte(0, 0);
        state.headers.insert(0, (genesis_hash, FixedHash::zero()));
        let mut prev = genesis_hash;
        for h in 1..=max_height {
            let hash = fixed_hash_byte(branch_tag, h);
            state.headers.insert(h, (hash, prev));
            prev = hash;
        }
        state.tip_height = max_height;
        state.tip_hash = prev;
    }

    async fn spawn_mock_base_node() -> (Client, Arc<Mutex<MockNodeState>>) {
        let shared = Arc::new(Mutex::new(MockNodeState::default()));
        let app_state = shared.clone();

        let app = Router::new()
            .route(
                "/get_tip_info",
                get(|State(st): State<Arc<Mutex<MockNodeState>>>| async move {
                    let s = st.lock().unwrap().clone();
                    let metadata = ChainMetadata::new(s.tip_height, s.tip_hash, 0, 0, 1.into(), 1_700_000_000).unwrap();
                    Json(TipInfoResponse {
                        metadata: Some(metadata),
                        is_synced: true,
                    })
                }),
            )
            .route(
                "/get_header_by_height",
                get(
                    |State(st): State<Arc<Mutex<MockNodeState>>>, Query(q): Query<HeightQuery>| async move {
                        let entry = st.lock().unwrap().headers.get(&q.height).copied();
                        match entry {
                            Some((hash, prev_hash)) => (
                                StatusCode::OK,
                                Json(RpcBlockHeader {
                                    hash,
                                    version: 1,
                                    height: q.height,
                                    prev_hash,
                                    timestamp: EpochTime::from(1_700_000_000 + q.height),
                                    input_mr: FixedHash::zero(),
                                    output_mr: FixedHash::zero(),
                                    block_output_mr: FixedHash::zero(),
                                    output_smt_size: 0,
                                    kernel_mr: FixedHash::zero(),
                                    kernel_mmr_size: 0,
                                    total_kernel_offset: PrivateKey::default(),
                                    total_script_offset: PrivateKey::default(),
                                    validator_node_mr: FixedHash::zero(),
                                    validator_node_size: 0,
                                    pow: ProofOfWork::default(),
                                    nonce: 0,
                                }),
                            )
                                .into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                ),
            )
            .route(
                "/transactions",
                get(|State(st): State<Arc<Mutex<MockNodeState>>>| async move {
                    let s = st.lock().unwrap().clone();
                    s.tx_query_calls.fetch_add(1, Ordering::SeqCst);
                    if s.fail_tx_query {
                        return (StatusCode::SERVICE_UNAVAILABLE, "transient node error").into_response();
                    }
                    (
                        StatusCode::OK,
                        Json(TxQueryResponse {
                            location: s.tx_location.location,
                            mined_height: s.tx_location.mined_height,
                            mined_header_hash: s.tx_location.mined_header_hash,
                            mined_timestamp: s.tx_location.mined_timestamp,
                        }),
                    )
                        .into_response()
                }),
            )
            .with_state(app_state);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let url = Url::parse(&format!("http://{}", addr)).unwrap();
        (Client::new(url.clone(), url), shared)
    }

    fn build_signed_batch_payload_json(sent_hashes: Vec<FixedHash>) -> String {
        let tx_id = TxId::from(42u64);
        let kernel = TransactionKernel::new_current_version(
            KernelFeatures::empty(),
            MicroMinotari(0),
            0,
            CompressedCommitment::default(),
            CompressedSignature::default(),
            None,
        );
        let transaction = Transaction::new(
            vec![],
            vec![],
            vec![kernel],
            PrivateKey::default(),
            PrivateKey::default(),
        );
        let signed = SignedOneSidedTransactionResult {
            version: get_latest_version(),
            request: PrepareOneSidedTransactionForSigningResult {
                version: get_latest_version(),
                tx_id,
                info: OneSidedTransactionInfo {
                    payment_id: MemoField::new_empty(),
                    recipients: vec![],
                    inputs: vec![],
                    outputs: vec![],
                    fee: MicroMinotari(0),
                    fee_per_gram: MicroMinotari(5),
                    sender_address: TariAddress::default(),
                },
            },
            signed_transaction: SignedTransaction {
                transaction,
                sent_hashes,
                outputs: vec![],
                change_hashes: vec![],
                change_output: None,
                tx_id,
            },
        };
        let step_json = signed.to_json().unwrap();
        BatchPayload {
            steps: vec![TransactionStep {
                step_index: 0,
                is_consolidation: false,
                payload: StepPayload::Signed(step_json),
                tx_id,
            }],
        }
        .to_json()
        .unwrap()
    }

    async fn create_awaiting_confirmation_batch(
        pool: &SqlitePool,
        payment_count: usize,
        sent_hashes: Vec<FixedHash>,
    ) -> (PaymentBatch, Vec<Payment>) {
        let mut conn = pool.acquire().await.unwrap();
        let mut payments = Vec::new();
        for idx in 0..payment_count {
            let p = Payment::create(
                &mut conn,
                &format!("client-{}", idx),
                "default",
                "addr",
                10_000,
                None,
                None,
            )
            .await
            .unwrap();
            payments.push(p);
        }
        let ids: Vec<String> = payments.iter().map(|p| p.id.clone()).collect();
        let batch = PaymentBatch::create_with_payments(&mut conn, "default", "idem-key", &ids)
            .await
            .unwrap();
        let payload_json = build_signed_batch_payload_json(sent_hashes);
        PaymentBatch::update_to_awaiting_broadcast(&mut conn, &batch.id, &payload_json, None)
            .await
            .unwrap();
        PaymentBatch::update_to_awaiting_confirmation(&mut conn, &batch.id)
            .await
            .unwrap();
        let updated = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        (updated, payments)
    }

    #[tokio::test]
    async fn reorg_remine_below_required_confirmations_reverts_until_threshold_met() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 1);
        let (batch, payments) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Chain A at height 109; tx mined at height 100 (10 confirmations >= 10 required).
        let old_block_100 = fixed_hash_byte(1, 100);
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 109);
            // Store headers 99..=109 by seeding from 99 first.
            set_chain(&mut st, 1, 99);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 109);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(old_block_100.to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let confirmed_batch = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(matches!(confirmed_batch.status, PaymentBatchStatus::Confirmed));

        // Now Chain B reorganizes from height 100, with new tip at 101, and re-mines the tx at height 101
        // (only 1 confirmation < 10 required!).
        let new_block_101 = fixed_hash_byte(2, 101);
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 2, 101);
            // Common ancestor at 99 matches Chain A's height 99.
            let ancestor_99 = fixed_hash_byte(1, 99);
            st.headers.insert(99, (ancestor_99, fixed_hash_byte(1, 98)));
            st.headers.insert(100, (fixed_hash_byte(2, 100), ancestor_99));
            st.headers.insert(101, (new_block_101, fixed_hash_byte(2, 100)));
            st.tip_height = 101;
            st.tip_hash = new_block_101;
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(101),
                mined_header_hash: Some(new_block_101.to_vec()),
                mined_timestamp: Some(1_700_000_201),
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        // Must revert to AwaitingConfirmation / Batched because 1 confirmation < 10 required!
        let after_reorg = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(
            matches!(after_reorg.status, PaymentBatchStatus::AwaitingConfirmation),
            "expected AwaitingConfirmation with 1/10 confirmations, got {:?}",
            after_reorg.status
        );
        let p_after_reorg = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert!(matches!(p_after_reorg.status, PaymentStatus::Batched));
        assert!(p_after_reorg.payref.is_none());

        // Once Chain B advances to 110 (10 confirmations at height 101), it re-confirms cleanly.
        {
            let mut st = node.lock().unwrap();
            let mut prev = new_block_101;
            for h in 102..=110 {
                let hash = fixed_hash_byte(2, h);
                st.headers.insert(h, (hash, prev));
                prev = hash;
            }
            st.tip_height = 110;
            st.tip_hash = prev;
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        let reconfirmed = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(matches!(reconfirmed.status, PaymentBatchStatus::Confirmed));
        assert_eq!(reconfirmed.mined_height, Some(101));
        assert_eq!(reconfirmed.mined_header_hash, Some(hex::encode(new_block_101)));
        let p_reconfirmed = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert!(matches!(p_reconfirmed.status, PaymentStatus::Confirmed));
        assert_eq!(
            p_reconfirmed.payref,
            Some(hex::encode(generate_payment_reference(&new_block_101, &sent_hash)))
        );
    }

    #[tokio::test]
    async fn reorg_batch_query_failure_preserves_headers_for_retry_on_next_cycle() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 2);
        let (batch, payments) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Seed Chain A at 99, then confirm batch at height 100 when tip is 102 (required_confirmations = 3).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 99);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 102);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(fixed_hash_byte(1, 100).to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        // Chain B reorgs from height 100 (tip = 103), orphaning the tx (NotStored),
        // AND the base node transiently fails /transactions on the first poll.
        {
            let mut st = node.lock().unwrap();
            let ancestor_99 = fixed_hash_byte(1, 99);
            let mut prev = ancestor_99;
            for h in 100..=103 {
                let hash = fixed_hash_byte(2, h);
                st.headers.insert(h, (hash, prev));
                prev = hash;
            }
            st.tip_height = 103;
            st.tip_hash = prev;
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::NotStored,
                ..Default::default()
            };
            st.fail_tx_query = true;
        }

        // First cycle must return Err and MUST NOT advance stored block_headers past Chain A.
        let first_attempt = check_transaction_confirmations(&pool, &client, 3).await;
        assert!(
            first_attempt.is_err(),
            "expected transient reorg query failure to propagate"
        );

        // Node recovers without any new block being mined (tip remains 103).
        node.lock().unwrap().fail_tx_query = false;
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let reverted_batch = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(
            matches!(reverted_batch.status, PaymentBatchStatus::AwaitingConfirmation),
            "orphaned batch remained {:?} after transient RPC failure",
            reverted_batch.status
        );
        let reverted_payment = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert!(matches!(reverted_payment.status, PaymentStatus::Batched));
        assert!(reverted_payment.payref.is_none());
    }

    #[tokio::test]
    async fn multi_block_advance_and_genesis_rollback_do_not_false_reorg_or_underflow() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 3);
        let (batch, _) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Initialize at genesis height 0, then advance to height 1, then roll back to height 0 (must not panic!).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 0);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 2).await.unwrap();

        // Advance from genesis 0 -> 3 (multi-block advance from stored genesis height 0 must backfill 1, 2, 3).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 3);
        }
        check_transaction_confirmations(&pool, &client, 2).await.unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            assert_eq!(
                BlockHeader::count(&mut conn).await.unwrap(),
                4,
                "expected genesis + blocks 1..=3 to be stored"
            );
        }

        // Roll back to genesis height 0 (previously panicked on `new_tip_height - 1` underflow!).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 0);
        }
        check_transaction_confirmations(&pool, &client, 2).await.unwrap();

        // Confirm batch at height 2 when tip is 3.
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 3);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(2),
                mined_header_hash: Some(fixed_hash_byte(1, 2).to_vec()),
                mined_timestamp: Some(1_700_000_002),
            };
        }
        check_transaction_confirmations(&pool, &client, 2).await.unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            let confirmed = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
            assert!(matches!(confirmed.status, PaymentBatchStatus::Confirmed));
        }

        // Normal multi-block advance from height 3 -> 6 on the SAME chain must NOT trigger a false reorg
        // or query transactions for already-confirmed batches!
        let calls_before = node.lock().unwrap().tx_query_calls.load(Ordering::SeqCst);
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 6);
        }
        check_transaction_confirmations(&pool, &client, 2).await.unwrap();
        let calls_after = node.lock().unwrap().tx_query_calls.load(Ordering::SeqCst);
        assert_eq!(
            calls_after, calls_before,
            "normal multi-block chain extension must not trigger reorg transaction queries"
        );
    }

    #[tokio::test]
    async fn reorg_remine_meeting_threshold_updates_atomically_and_emits_event() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 4);
        let (batch, payments) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Seed Chain A at 99, confirm batch at height 100 with tip 102 (required_confirmations = 3).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 99);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 102);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(fixed_hash_byte(1, 100).to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        // Chain B reorgs from 100 to tip 105, re-mining the tx at 101 (5 confirmations >= 3 required).
        let new_block_101 = fixed_hash_byte(2, 101);
        {
            let mut st = node.lock().unwrap();
            let ancestor_99 = fixed_hash_byte(1, 99);
            let mut prev = ancestor_99;
            for h in 100..=105 {
                let hash = fixed_hash_byte(2, h);
                st.headers.insert(h, (hash, prev));
                prev = hash;
            }
            st.tip_height = 105;
            st.tip_hash = prev;
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(101),
                mined_header_hash: Some(new_block_101.to_vec()),
                mined_timestamp: Some(1_700_000_201),
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let updated_batch = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(matches!(updated_batch.status, PaymentBatchStatus::Confirmed));
        assert_eq!(updated_batch.mined_height, Some(101));
        assert_eq!(updated_batch.mined_header_hash, Some(hex::encode(new_block_101)));

        let updated_payment = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert_eq!(
            updated_payment.payref,
            Some(hex::encode(generate_payment_reference(&new_block_101, &sent_hash)))
        );

        let (events, count) = Event::query(
            &pool,
            EventFilter {
                account_name: None,
                payment_id: None,
                batch_id: Some(batch.id.clone()),
                event_type: Some(EventType::TransactionReorged.to_string()),
                from_date: None,
                to_date: None,
                limit: None,
                offset: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(count, 1, "expected TransactionReorged audit event on reorg re-mine");
        assert_eq!(events.len(), 1);
    }

    #[tokio::test]
    async fn lagging_tip_below_mined_height_does_not_confirm_batch() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 5);
        let (batch, _) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Suppose transaction_query reports mined_height = 105, while get_tip_info lags at height 104.
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 104);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(105),
                mined_header_hash: Some(fixed_hash_byte(1, 105).to_vec()),
                mined_timestamp: Some(1_700_000_105),
            };
        }

        check_transaction_confirmations(&pool, &client, 1).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let pending = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(
            matches!(pending.status, PaymentBatchStatus::AwaitingConfirmation),
            "batch with mined_height > tip_height must have 0 confirmations, got {:?}",
            pending.status
        );
    }

    #[tokio::test]
    async fn reorg_to_shorter_chain_reverts_confirmed_batch_whose_depth_dropped_below_threshold() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash = fixed_hash_byte(9, 6);
        let (batch, payments) = create_awaiting_confirmation_batch(&pool, 1, vec![sent_hash]).await;

        // Seed Chain A at 99, then confirm batch mined at height 100 when tip reaches 109 (10/10 confirmations).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 99);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        let block_100 = fixed_hash_byte(1, 100);
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 109);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(block_100.to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        // Chain B reorganizes at height 105 to a shorter heavier tip 106: block 100 is still canonical,
        // so mined_height (100) < reorg_height (105), yet confirmations dropped to 7 (< 10 required).
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 104);
            let ancestor_104 = fixed_hash_byte(1, 104);
            let h105 = fixed_hash_byte(2, 105);
            let h106 = fixed_hash_byte(2, 106);
            st.headers.insert(105, (h105, ancestor_104));
            st.headers.insert(106, (h106, h105));
            st.tip_height = 106;
            st.tip_hash = h106;
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(block_100.to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 10).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let reverted = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert!(
            matches!(reverted.status, PaymentBatchStatus::AwaitingConfirmation),
            "expected batch with 7/10 confirmations on shorter fork to revert, got {:?}",
            reverted.status
        );
        let p = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert!(matches!(p.status, PaymentStatus::Batched));
        assert!(p.payref.is_none());
    }

    #[tokio::test]
    async fn reorg_remine_sent_hashes_mismatch_rolls_back_batch_update_atomically() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let (client, node) = spawn_mock_base_node().await;
        let sent_hash_1 = fixed_hash_byte(9, 7);
        let sent_hash_2 = fixed_hash_byte(9, 8);
        let (batch, payments) = create_awaiting_confirmation_batch(&pool, 2, vec![sent_hash_1, sent_hash_2]).await;

        // Seed Chain A at 99 and confirm the 2-payment batch at height 100 when tip is 102 (3 confirmations).
        let old_block_100 = fixed_hash_byte(1, 100);
        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 99);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::InMempool,
                ..Default::default()
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        {
            let mut st = node.lock().unwrap();
            set_chain(&mut st, 1, 102);
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(100),
                mined_header_hash: Some(old_block_100.to_vec()),
                mined_timestamp: Some(1_700_000_100),
            };
        }
        check_transaction_confirmations(&pool, &client, 3).await.unwrap();

        // Corrupt state: one payment is marked CANCELLED out-of-band so associated_payments.len() (1) != sent_hashes.len() (2).
        {
            let mut conn = pool.acquire().await.unwrap();
            Payment::update_to_cancelled(&mut conn, &payments[1].id).await.unwrap();
        }
        let original_payref = hex::encode(generate_payment_reference(&old_block_100, &sent_hash_1));

        // Chain B reorgs at height 100 to tip 105 and re-mines tx at 101.
        let new_block_101 = fixed_hash_byte(2, 101);
        {
            let mut st = node.lock().unwrap();
            let ancestor_99 = fixed_hash_byte(1, 99);
            let mut prev = ancestor_99;
            for h in 100..=105 {
                let hash = fixed_hash_byte(2, h);
                st.headers.insert(h, (hash, prev));
                prev = hash;
            }
            st.tip_height = 105;
            st.tip_hash = prev;
            st.tx_location = TxLocationSnapshot {
                location: TxLocation::Mined,
                mined_height: Some(101),
                mined_header_hash: Some(new_block_101.to_vec()),
                mined_timestamp: Some(1_700_000_201),
            };
        }

        let err = check_transaction_confirmations(&pool, &client, 3)
            .await
            .expect_err("mismatch between associated payments and sent hashes must fail");
        assert!(format!("{:#}", err).contains("Mismatch between associated payments count"));

        // Batch mined_header_hash and payment payref must remain consistent (rolled back, not half-updated).
        let mut conn = pool.acquire().await.unwrap();
        let batch_after = PaymentBatch::find_by_id(&mut conn, &batch.id).await.unwrap().unwrap();
        assert_eq!(batch_after.mined_height, Some(100));
        assert_eq!(batch_after.mined_header_hash, Some(hex::encode(old_block_100)));
        let p0_after = Payment::get_by_id(&mut conn, &payments[0].id).await.unwrap().unwrap();
        assert_eq!(p0_after.payref, Some(original_payref));
    }
}
