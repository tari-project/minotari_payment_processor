use std::collections::{HashMap, HashSet};

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use chrono::{DateTime, Utc};
use log::{debug, info, warn};
use serde::{Deserialize, Serialize};
use sqlx::{SqliteConnection, SqlitePool};
use tari_common::configuration::Network;
use tari_common_types::{
    tari_address::{TariAddress, TariAddressFeatures},
    types::FixedHash,
};
use tari_crypto::ristretto::RistrettoPublicKey;
use tari_transaction_components::{
    tari_amount::MicroMinotari,
    transaction_components::{MemoField, memo_field::TxType},
};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    MAX_BATCH_PAYMENT_AMOUNT, MAX_BATCH_SIZE,
    api::{AppState, error::ApiError},
    db::{
        event::{Event, EventType},
        payment::{Payment, PaymentStatus},
        payment_batch::PaymentBatch,
    },
    utils::log::{mask_amount, mask_string},
};

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PaymentRequest {
    pub client_id: String, // Idempotency key
    pub account_name: String,
    pub recipient_address: String,
    pub amount: i64,
    pub payment_id: Option<String>, // Payment Memo
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct BulkPaymentItem {
    pub client_id: String, // Idempotency key
    pub recipient_address: String,
    pub amount: i64,
    pub payment_id: Option<String>, // Payment Memo
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct BulkPaymentRequest {
    pub account_name: String,
    pub items: Vec<BulkPaymentItem>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct BulkPaymentResponse {
    pub batch_id: String,
    pub account_name: String,
    pub status: String,
    pub payments: Vec<PaymentResponse>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PaymentResponse {
    pub payment_id: String,
    pub status: PaymentStatus,
    pub client_id: String,
    pub account_name: String,
    pub recipient_address: String,
    pub amount: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mined_height: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mined_header_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mined_timestamp: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl PaymentResponse {
    pub fn from_payment_and_batch(payment: Payment, payment_batch: Option<PaymentBatch>) -> Self {
        let (mined_height, mined_header_hash, mined_timestamp) = if let Some(batch) = payment_batch {
            (batch.mined_height, batch.mined_header_hash, batch.mined_timestamp)
        } else {
            (None, None, None)
        };

        PaymentResponse {
            payment_id: payment.id,
            status: payment.status,
            client_id: payment.client_id,
            account_name: payment.account_name,
            recipient_address: payment.recipient_address,
            amount: payment.amount,
            payref: payment.payref,
            failure_reason: payment.failure_reason,
            mined_height,
            mined_header_hash,
            mined_timestamp,
            created_at: payment.created_at,
            updated_at: payment.updated_at,
        }
    }
}

impl From<Payment> for PaymentResponse {
    fn from(payment: Payment) -> Self {
        PaymentResponse::from_payment_and_batch(payment, None)
    }
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PaymentCancelResponse {
    pub payment_id: String,
    pub status: PaymentStatus,
}

fn validate_payment_fields(
    expected_network: Network,
    client_id: &str,
    recipient_address: &str,
    amount: i64,
    payment_id: Option<&str>,
    item_index: Option<usize>,
) -> Result<(), ApiError> {
    let prefix = match item_index {
        Some(idx) => format!("Item at index {}: ", idx),
        None => String::new(),
    };

    if client_id.trim().is_empty() {
        return Err(ApiError::BadRequest(format!("{}client_id cannot be empty", prefix)));
    }

    if amount <= 0 {
        return Err(ApiError::BadRequest(format!("{}Amount must be positive", prefix)));
    }

    if amount > MAX_BATCH_PAYMENT_AMOUNT {
        return Err(ApiError::BadRequest(format!(
            "{}Amount exceeds maximum batch limit of {}",
            prefix, MAX_BATCH_PAYMENT_AMOUNT
        )));
    }

    let addr = TariAddress::from_base58(recipient_address)
        .map_err(|e| ApiError::BadRequest(format!("{}Invalid recipient_address: {}", prefix, e)))?;

    if addr.network() != expected_network {
        return Err(ApiError::BadRequest(format!(
            "{}Recipient address network ({}) does not match configured network ({})",
            prefix,
            addr.network(),
            expected_network
        )));
    }

    let Some(view_key) = addr.public_view_key() else {
        return Err(ApiError::BadRequest(format!(
            "{}Recipient address must be a dual address with a public view key",
            prefix
        )));
    };

    if !addr.features().contains(TariAddressFeatures::ONE_SIDED) {
        return Err(ApiError::BadRequest(format!(
            "{}Recipient address does not support one-sided payments",
            prefix
        )));
    }

    let view_pk = view_key
        .to_public_key()
        .map_err(|e| ApiError::BadRequest(format!("{}Invalid recipient public view key: {}", prefix, e)))?;
    let spend_pk = addr
        .public_spend_key()
        .to_public_key()
        .map_err(|e| ApiError::BadRequest(format!("{}Invalid recipient public spend key: {}", prefix, e)))?;
    if view_pk == RistrettoPublicKey::default() || spend_pk == RistrettoPublicKey::default() {
        return Err(ApiError::BadRequest(format!(
            "{}Recipient address keys cannot be the identity point",
            prefix
        )));
    }

    // Ensure any embedded address payment_id fits inside TransactionBuilder's 2-output change TransactionInfo memo.
    let mut change_memo = MemoField::new_transaction_info(
        TariAddress::default(),
        MicroMinotari::default(),
        MicroMinotari::default(),
        true,
        TxType::PaymentToOther,
        Vec::new(),
        Vec::new(),
    )
    .map_err(|e| ApiError::BadRequest(format!("{}{}", prefix, e)))?;
    change_memo.transaction_info_set_address(addr).map_err(|e| {
        ApiError::BadRequest(format!(
            "{}Recipient address embedded payment_id too large: {}",
            prefix, e
        ))
    })?;
    change_memo
        .transaction_info_set_sent_output_hashes(vec![FixedHash::zero(); 2])
        .map_err(|e| {
            ApiError::BadRequest(format!(
                "{}Recipient address embedded payment_id too large: {}",
                prefix, e
            ))
        })?;

    if let Some(memo) = payment_id {
        MemoField::new_open_from_string(memo, TxType::PaymentToOther)
            .map_err(|e| ApiError::BadRequest(format!("{}Invalid payment_id memo: {}", prefix, e)))?;
    }

    Ok(())
}

fn payment_matches_request(existing: &Payment, recipient_address: &str, amount: i64, payment_id: Option<&str>) -> bool {
    existing.recipient_address == recipient_address
        && existing.amount == amount
        && existing.payment_id.as_deref() == payment_id
}

async fn load_payment_and_batch(
    conn: &mut SqliteConnection,
    payment_id: &str,
) -> Result<Option<(Payment, Option<PaymentBatch>)>, sqlx::Error> {
    let Some(payment) = Payment::get_by_id(conn, payment_id).await? else {
        return Ok(None);
    };
    let batch = match &payment.payment_batch_id {
        Some(batch_id) => PaymentBatch::find_by_id(conn, batch_id).await?,
        None => None,
    };
    Ok(Some((payment, batch)))
}

#[utoipa::path(
    post,
    path = "/v1/payments",
    request_body = PaymentRequest,
    responses(
        (status = 202, description = "Payment request accepted for processing", body = PaymentResponse),
        (status = 200, description = "Payment request already exists (idempotent)", body = PaymentResponse),
        (status = 400, description = "Bad request (Invalid amount or Account not found)", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_create_payment(
    State(state): State<AppState>,
    Json(request): Json<PaymentRequest>,
) -> Result<impl IntoResponse, ApiError> {
    debug!(
        client_id = &*request.client_id,
        account = &*mask_string(&request.account_name),
        recipient = &*mask_string(&request.recipient_address),
        amount = &*mask_amount(request.amount);
        "API: Create Payment Request"
    );

    let Some(account) = state.accounts.get(&request.account_name.to_lowercase()) else {
        warn!(
            account = &*mask_string(&request.account_name);
            "API: Account not found in configuration"
        );
        return Err(ApiError::BadRequest(format!(
            "Account '{}' not found in configuration",
            request.account_name
        )));
    };
    let canonical_account_name = &account.name;

    validate_payment_fields(
        account.address.network(),
        &request.client_id,
        &request.recipient_address,
        request.amount,
        request.payment_id.as_deref(),
        None,
    )?;

    let mut transaction = state.db_pool.begin_with("BEGIN IMMEDIATE").await?;

    if let Some(existing_payment) =
        Payment::get_by_client_id(&mut transaction, &request.client_id, canonical_account_name).await?
    {
        if !payment_matches_request(
            &existing_payment,
            &request.recipient_address,
            request.amount,
            request.payment_id.as_deref(),
        ) {
            warn!(
                client_id = &*request.client_id,
                payment_id = &*existing_payment.id;
                "API: Conflicting payment parameters for existing client_id"
            );
            return Err(ApiError::BadRequest(
                "Idempotency conflict: client_id already exists with different payment parameters".to_string(),
            ));
        }

        let existing_batch = match &existing_payment.payment_batch_id {
            Some(batch_id) => PaymentBatch::find_by_id(&mut transaction, batch_id).await?,
            None => None,
        };

        info!(
            target: "audit",
            client_id = &*existing_payment.client_id,
            payment_id = &*existing_payment.id,
            status = &*existing_payment.status.to_string();
            "Idempotent payment request matched"
        );
        transaction.commit().await?;
        return Ok((
            StatusCode::OK,
            Json(PaymentResponse::from_payment_and_batch(
                existing_payment,
                existing_batch,
            )),
        ));
    }

    let new_payment = Payment::create(
        &mut transaction,
        &request.client_id,
        canonical_account_name,
        &request.recipient_address,
        request.amount,
        request.payment_id,
        None,
    )
    .await?;

    transaction.commit().await?;

    info!(
        target: "audit",
        payment_id = &*new_payment.id,
        client_id = &*new_payment.client_id,
        account = &*mask_string(&new_payment.account_name),
        recipient = &*mask_string(&new_payment.recipient_address);
        "Payment Created"
    );

    Ok((StatusCode::ACCEPTED, Json(PaymentResponse::from(new_payment))))
}

#[utoipa::path(
    post,
    path = "/v1/payment-batches",
    request_body = BulkPaymentRequest,
    responses(
        (status = 202, description = "Bulk payment batch created successfully", body = BulkPaymentResponse),
        (status = 200, description = "Bulk payment batch already exists (idempotent)", body = BulkPaymentResponse),
        (status = 400, description = "Bad request (Account not found, limits exceeded, or duplicate payments)", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_create_payment_batch(
    State(state): State<AppState>,
    Json(request): Json<BulkPaymentRequest>,
) -> Result<impl IntoResponse, ApiError> {
    debug!(
        account = &*mask_string(&request.account_name),
        item_count = request.items.len();
        "API: Create Bulk Payment Batch"
    );

    let Some(account) = state.accounts.get(&request.account_name.to_lowercase()) else {
        warn!(
            account = &*mask_string(&request.account_name);
            "API: Account not found in configuration"
        );
        return Err(ApiError::BadRequest(format!(
            "Account '{}' not found in configuration",
            request.account_name
        )));
    };
    let canonical_account_name = &account.name;

    if request.items.is_empty() {
        warn!(
            account = &*mask_string(&request.account_name);
            "API: Empty batch request"
        );
        return Err(ApiError::BadRequest("Batch cannot be empty".to_string()));
    }

    if request.items.len() > MAX_BATCH_SIZE {
        warn!(
            count = request.items.len(),
            limit = MAX_BATCH_SIZE,
            account = &*mask_string(&request.account_name);
            "API: Batch size exceeds limit"
        );
        return Err(ApiError::BadRequest(format!(
            "Batch size exceeds limit of {}",
            MAX_BATCH_SIZE
        )));
    }

    let expected_network = account.address.network();
    let mut seen_client_ids = HashSet::with_capacity(request.items.len());
    let mut batch_total_amount: i64 = 0;

    for (idx, item) in request.items.iter().enumerate() {
        validate_payment_fields(
            expected_network,
            &item.client_id,
            &item.recipient_address,
            item.amount,
            item.payment_id.as_deref(),
            Some(idx),
        )?;

        if !seen_client_ids.insert(item.client_id.as_str()) {
            warn!(
                index = idx,
                client_id = &*item.client_id;
                "API: Duplicate client_id within bulk payment request"
            );
            return Err(ApiError::BadRequest(format!(
                "Duplicate client_id '{}' at index {} within the same batch request",
                item.client_id, idx
            )));
        }

        batch_total_amount = batch_total_amount
            .checked_add(item.amount)
            .filter(|&sum| sum <= MAX_BATCH_PAYMENT_AMOUNT)
            .ok_or_else(|| {
                warn!(
                    index = idx,
                    account = &*mask_string(canonical_account_name);
                    "API: Bulk batch total amount exceeds safe locking limit"
                );
                ApiError::BadRequest(format!(
                    "Total batch amount exceeds maximum limit of {}",
                    MAX_BATCH_PAYMENT_AMOUNT
                ))
            })?;
    }

    let mut tx = state.db_pool.begin_with("BEGIN IMMEDIATE").await?;

    let item_client_ids: Vec<String> = request.items.iter().map(|i| i.client_id.clone()).collect();
    let existing_payments = Payment::find_by_client_ids(&mut tx, &item_client_ids, canonical_account_name).await?;

    if existing_payments.len() == request.items.len() {
        let first_batch_id = existing_payments[0].payment_batch_id.clone();
        let all_same_batch = existing_payments.iter().all(|p| p.payment_batch_id == first_batch_id);

        if let (true, Some(batch_id)) = (all_same_batch, first_batch_id) {
            let total_in_batch: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM payments WHERE payment_batch_id = ?")
                .bind(&batch_id)
                .fetch_one(&mut *tx)
                .await?;

            if total_in_batch != request.items.len() as i64 {
                warn!(
                    batch_id = &*batch_id,
                    request_count = request.items.len(),
                    batch_count = total_in_batch;
                    "API: Bulk request matches only a subset of an existing batch"
                );
                return Err(ApiError::BadRequest(
                    "Duplicate payments match only a subset of an existing batch.".to_string(),
                ));
            }

            let batch = PaymentBatch::find_by_id(&mut tx, &batch_id)
                .await?
                .ok_or_else(|| ApiError::InternalServerError("Referenced batch not found".to_string()))?;

            let existing_by_client_id: HashMap<&str, &Payment> =
                existing_payments.iter().map(|p| (p.client_id.as_str(), p)).collect();

            let mut response_payments = Vec::with_capacity(request.items.len());
            for (idx, item) in request.items.iter().enumerate() {
                let existing = existing_by_client_id
                    .get(item.client_id.as_str())
                    .ok_or_else(|| ApiError::InternalServerError("Matched payment missing from lookup".to_string()))?;
                if !payment_matches_request(
                    existing,
                    &item.recipient_address,
                    item.amount,
                    item.payment_id.as_deref(),
                ) {
                    return Err(ApiError::BadRequest(format!(
                        "Idempotency conflict at index {}: client_id '{}' already exists with different parameters",
                        idx, item.client_id
                    )));
                }
                response_payments.push(PaymentResponse::from_payment_and_batch(
                    (*existing).clone(),
                    Some(batch.clone()),
                ));
            }

            let response = BulkPaymentResponse {
                batch_id: batch.id,
                account_name: batch.account_name,
                status: batch.status.to_string(),
                payments: response_payments,
            };

            info!(
                target: "audit",
                batch_id = &*response.batch_id,
                item_count = request.items.len();
                "Idempotent batch request matched"
            );
            tx.commit().await?;
            return Ok((StatusCode::OK, Json(response)));
        } else {
            warn!(
                account = &*mask_string(canonical_account_name);
                "API: Duplicate payments found for account, but inconsistent batch state."
            );
            return Err(ApiError::BadRequest(
                "Duplicate payments found, but they do not form a single consistent batch.".to_string(),
            ));
        }
    }

    if !existing_payments.is_empty() {
        warn!(
            account = &*mask_string(canonical_account_name),
            existing_count = existing_payments.len(),
            request_count = request.items.len();
            "API: Partial duplicate batch request"
        );
        return Err(ApiError::BadRequest(format!(
            "Request contains {} duplicate client_ids (out of {}). Partial batches are not allowed.",
            existing_payments.len(),
            request.items.len()
        )));
    }

    let mut created_payments = Vec::with_capacity(request.items.len());
    let mut payment_ids_for_batch = Vec::with_capacity(request.items.len());

    for item in request.items {
        let new_payment = Payment::create(
            &mut tx,
            &item.client_id,
            canonical_account_name,
            &item.recipient_address,
            item.amount,
            item.payment_id,
            None,
        )
        .await?;

        payment_ids_for_batch.push(new_payment.id.clone());
        created_payments.push(new_payment);
    }

    let pr_idempotency_key = Uuid::new_v4().to_string();

    let batch = PaymentBatch::create_with_payments(
        &mut tx,
        canonical_account_name,
        &pr_idempotency_key,
        &payment_ids_for_batch,
    )
    .await?;

    tx.commit().await?;

    for p in &mut created_payments {
        p.status = PaymentStatus::Batched;
        p.payment_batch_id = Some(batch.id.clone());
    }
    let response_payments: Vec<PaymentResponse> = created_payments.into_iter().map(PaymentResponse::from).collect();

    info!(
        target: "audit",
        batch_id = &*batch.id,
        account = &*mask_string(&batch.account_name),
        item_count = response_payments.len();
        "Batch Created"
    );

    let response = BulkPaymentResponse {
        batch_id: batch.id,
        account_name: batch.account_name,
        status: batch.status.to_string(),
        payments: response_payments,
    };

    Ok((StatusCode::ACCEPTED, Json(response)))
}

#[utoipa::path(
    get,
    path = "/v1/payments/{payment_id}",
    params(
        ("payment_id" = String, Path, description = "Unique identifier of the payment")
    ),
    responses(
        (status = 200, description = "Payment status retrieved successfully", body = PaymentResponse),
        (status = 404, description = "Payment not found", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_get_payment(
    State(db_pool): State<SqlitePool>,
    Path(payment_id): Path<String>,
) -> Result<Json<PaymentResponse>, ApiError> {
    debug!(
        payment_id = &*payment_id;
        "API: Get Payment Status"
    );
    let mut conn = db_pool.acquire().await?;

    let (payment, payment_batch) = load_payment_and_batch(&mut conn, &payment_id).await?.ok_or_else(|| {
        debug!(
            payment_id = &*payment_id;
            "API: Payment not found"
        );
        ApiError::NotFound("Payment not found".to_string())
    })?;

    Ok(Json(PaymentResponse::from_payment_and_batch(payment, payment_batch)))
}

#[utoipa::path(
    post,
    path = "/v1/payments/{payment_id}/cancel",
    params(
        ("payment_id" = String, Path, description = "Unique identifier of the payment")
    ),
    responses(
        (status = 200, description = "Payment cancelled successfully", body = PaymentCancelResponse),
        (status = 400, description = "Bad request (Payment cannot be cancelled in current state)", body = ApiError),
        (status = 404, description = "Payment not found", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_cancel_payment(
    State(db_pool): State<SqlitePool>,
    Path(payment_id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    debug!(
        payment_id = &*payment_id;
        "API: Cancel Payment Request"
    );
    let mut tx = db_pool.begin_with("BEGIN IMMEDIATE").await?;

    let payment = Payment::get_by_id(&mut tx, &payment_id).await?.ok_or_else(|| {
        warn!(payment_id = &*payment_id; "API: Payment not found for cancellation");
        ApiError::NotFound("Payment not found".to_string())
    })?;

    if let Some(batch_id) = payment.payment_batch_id.clone() {
        match Payment::cancel_single_payment(&mut tx, &payment_id).await {
            Ok(status) => {
                Event::insert(
                    &mut tx,
                    EventType::PaymentCancelled,
                    "Payment cancelled via API".to_string(),
                    None,
                    payment.account_name,
                    Some(payment_id.clone()),
                    Some(batch_id),
                )
                .await?;
                tx.commit().await?;
                info!(
                    target: "audit",
                    payment_id = &*payment_id,
                    new_status = &*status.to_string();
                    "Payment Cancelled"
                );
                Ok((StatusCode::OK, Json(PaymentCancelResponse { payment_id, status })))
            },
            Err(e) => {
                let err_msg = e.to_string();
                warn!(
                    payment_id = &*payment_id,
                    reason = &*err_msg;
                    "API: Failed to cancel payment"
                );
                if err_msg.contains("Payment not found") {
                    Err(ApiError::NotFound(err_msg))
                } else {
                    Err(ApiError::BadRequest(err_msg))
                }
            },
        }
    } else {
        if matches!(
            payment.status,
            PaymentStatus::Confirmed | PaymentStatus::Failed | PaymentStatus::Cancelled
        ) {
            warn!(
                payment_id = &*payment_id,
                status:? = payment.status;
                "API: Attempted to cancel payment which is already in final state"
            );
            return Err(ApiError::BadRequest("Payment is already in final state".to_string()));
        }

        Payment::update_to_cancelled(&mut tx, &payment_id).await?;
        Event::insert(
            &mut tx,
            EventType::PaymentCancelled,
            "Payment cancelled via API".to_string(),
            None,
            payment.account_name,
            Some(payment_id.clone()),
            None,
        )
        .await?;
        tx.commit().await?;

        info!(
            target: "audit",
            payment_id = &*payment_id,
            new_status = "CANCELLED";
            "Payment Cancelled"
        );
        Ok((
            StatusCode::OK,
            Json(PaymentCancelResponse {
                payment_id,
                status: PaymentStatus::Cancelled,
            }),
        ))
    }
}

#[utoipa::path(
    get,
    path = "/v1/payments/ref/{payref}",
    params(
        ("payref" = String, Path, description = "The payment reference (e.g. on-chain identifier)")
    ),
    responses(
        (status = 200, description = "Payment retrieved successfully", body = PaymentResponse),
        (status = 404, description = "Payment not found", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_get_payment_by_payref(
    State(db_pool): State<SqlitePool>,
    Path(payref): Path<String>,
) -> Result<Json<PaymentResponse>, ApiError> {
    let mut conn = db_pool.acquire().await?;

    let payment_id: Option<String> = sqlx::query_scalar("SELECT id FROM payments WHERE payref = ?")
        .bind(&payref)
        .fetch_optional(&mut *conn)
        .await?;

    let Some(payment_id) = payment_id else {
        return Err(ApiError::NotFound("Payment not found".to_string()));
    };

    let (payment, payment_batch) = load_payment_and_batch(&mut conn, &payment_id)
        .await?
        .ok_or_else(|| ApiError::NotFound("Payment not found".to_string()))?;

    Ok(Json(PaymentResponse::from_payment_and_batch(payment, payment_batch)))
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use axum::{body::to_bytes, http::StatusCode, response::IntoResponse};
    use tari_common::configuration::Network;
    use tari_common_types::{
        tari_address::{TariAddress, TariAddressFeatures},
        types::CompressedPublicKey,
    };
    use tari_crypto::{
        compressed_key::CompressedKey,
        keys::PublicKey,
        ristretto::{RistrettoPublicKey, RistrettoSecretKey},
    };
    use tari_utilities::ByteArray;

    use super::*;
    use crate::{config::PaymentReceiverAccount, db::init_db};

    fn make_dual_address(
        seed_v: u64,
        seed_s: u64,
        network: Network,
        features: TariAddressFeatures,
        embedded_payment_id: Option<Vec<u8>>,
    ) -> TariAddress {
        let vk =
            CompressedPublicKey::new_from_pk(RistrettoPublicKey::from_secret_key(&RistrettoSecretKey::from(seed_v)));
        let sk =
            CompressedPublicKey::new_from_pk(RistrettoPublicKey::from_secret_key(&RistrettoSecretKey::from(seed_s)));
        TariAddress::new_dual_address(vk, sk, network, features, embedded_payment_id).unwrap()
    }

    fn make_single_address(seed_s: u64, network: Network) -> TariAddress {
        let sk =
            CompressedPublicKey::new_from_pk(RistrettoPublicKey::from_secret_key(&RistrettoSecretKey::from(seed_s)));
        TariAddress::new_single_address(sk, network, TariAddressFeatures::create_one_sided_only()).unwrap()
    }

    fn make_raw_dual_base58(
        network: Network,
        features: TariAddressFeatures,
        vk_bytes: [u8; 32],
        sk_bytes: [u8; 32],
    ) -> String {
        let vk = CompressedPublicKey::from_canonical_bytes(&vk_bytes).unwrap();
        let sk = CompressedPublicKey::from_canonical_bytes(&sk_bytes).unwrap();
        TariAddress::new_dual_address(vk, sk, network, features, None)
            .unwrap()
            .to_base58()
    }

    async fn setup_app_state(account_name: &str, network: Network) -> AppState {
        let db_pool = init_db("sqlite::memory:").await.unwrap();
        let view_key = RistrettoSecretKey::from(7u64);
        let public_spend_key =
            CompressedKey::new_from_pk(RistrettoPublicKey::from_secret_key(&RistrettoSecretKey::from(8u64)));
        let address = TariAddress::new_dual_address(
            CompressedPublicKey::new_from_pk(RistrettoPublicKey::from_secret_key(&view_key)),
            public_spend_key.clone(),
            network,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .unwrap();
        let mut accounts = HashMap::new();
        accounts.insert(
            account_name.to_lowercase(),
            PaymentReceiverAccount {
                name: account_name.to_string(),
                view_key,
                public_spend_key,
                address,
            },
        );
        AppState {
            db_pool,
            accounts: Arc::new(accounts),
        }
    }

    #[tokio::test]
    async fn case_variant_account_names_are_canonicalized_and_prevent_double_payout() {
        let state = setup_app_state("Treasury", Network::MainNet).await;
        let recipient = make_dual_address(
            101,
            102,
            Network::MainNet,
            TariAddressFeatures::create_interactive_and_one_sided(),
            None,
        )
        .to_base58();

        let r1 = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "order-1".to_string(),
                account_name: "treasury".to_string(),
                recipient_address: recipient.clone(),
                amount: 50_000,
                payment_id: Some("invoice-1".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(r1.status(), StatusCode::ACCEPTED);
        let b1: serde_json::Value =
            serde_json::from_slice(&to_bytes(r1.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(b1["account_name"], "Treasury");

        // Replaying with different casing ("TREASURY") must match idempotently (200 OK, NOT a second 202 payout!)
        let r2 = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "order-1".to_string(),
                account_name: "TREASURY".to_string(),
                recipient_address: recipient,
                amount: 50_000,
                payment_id: Some("invoice-1".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(r2.status(), StatusCode::OK);
        let b2: serde_json::Value =
            serde_json::from_slice(&to_bytes(r2.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(b2["payment_id"], b1["payment_id"]);

        let mut conn = state.db_pool.acquire().await.unwrap();
        let receivable = Payment::find_receivable_payments(&mut conn, 100).await.unwrap();
        assert_eq!(receivable.len(), 1, "case-variant retry created a duplicate payment!");
    }

    #[tokio::test]
    async fn rejects_wrong_network_single_interactive_only_identity_key_and_oversized_memo_recipients() {
        let state = setup_app_state("default", Network::MainNet).await;
        let valid_recipient = make_dual_address(
            201,
            202,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();

        let wrong_net = make_dual_address(
            201,
            202,
            Network::Esmeralda,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();
        let single_addr = make_single_address(202, Network::MainNet).to_base58();
        let interactive_only = make_dual_address(
            201,
            202,
            Network::MainNet,
            TariAddressFeatures::create_interactive_only(),
            None,
        )
        .to_base58();
        let valid_pk =
            CompressedPublicKey::new_from_pk(RistrettoPublicKey::from_secret_key(&RistrettoSecretKey::from(201u64)));
        let mut valid_arr = [0u8; 32];
        valid_arr.copy_from_slice(valid_pk.as_bytes());
        let identity_vk_addr = make_raw_dual_base58(
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            [0u8; 32],
            valid_arr,
        );
        let non_curve_sk_addr = make_raw_dual_base58(
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            valid_arr,
            [0xffu8; 32],
        );
        let oversized_embedded_id = make_dual_address(
            201,
            202,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            Some(vec![b'x'; 150]),
        )
        .to_base58();

        for (label, bad_addr) in [
            ("garbage", "not-a-tari-address".to_string()),
            ("wrong_network", wrong_net),
            ("single_no_view_key", single_addr),
            ("interactive_only", interactive_only),
            ("identity_view_key", identity_vk_addr),
            ("non_curve_spend_key", non_curve_sk_addr),
            ("oversized_embedded_payment_id", oversized_embedded_id),
        ] {
            let resp = api_create_payment(
                State(state.clone()),
                Json(PaymentRequest {
                    client_id: format!("cid-{}", label),
                    account_name: "default".to_string(),
                    recipient_address: bad_addr,
                    amount: 10_000,
                    payment_id: None,
                }),
            )
            .await
            .into_response();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 BAD_REQUEST for invalid recipient case '{}', got {}",
                label,
                resp.status()
            );
        }

        // Oversized open memo (> 254 UTF-8 bytes) and whitespace client_id must also return 400
        let oversized_memo_resp = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "cid-memo".to_string(),
                account_name: "default".to_string(),
                recipient_address: valid_recipient.clone(),
                amount: 10_000,
                payment_id: Some("m".repeat(255)),
            }),
        )
        .await
        .into_response();
        assert_eq!(oversized_memo_resp.status(), StatusCode::BAD_REQUEST);

        let empty_cid_resp = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "   ".to_string(),
                account_name: "default".to_string(),
                recipient_address: valid_recipient,
                amount: 10_000,
                payment_id: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(empty_cid_resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn rejects_amount_overflow_above_fee_buffer_in_single_and_bulk_requests() {
        let state = setup_app_state("default", Network::MainNet).await;
        let recipient = make_dual_address(
            301,
            302,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();

        let single_overflow = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "overflow-single".to_string(),
                account_name: "default".to_string(),
                recipient_address: recipient.clone(),
                amount: i64::MAX,
                payment_id: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(single_overflow.status(), StatusCode::BAD_REQUEST);

        let bulk_overflow = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "default".to_string(),
                items: vec![
                    BulkPaymentItem {
                        client_id: "b-ov-1".to_string(),
                        recipient_address: recipient.clone(),
                        amount: (i64::MAX / 2) + 1,
                        payment_id: None,
                    },
                    BulkPaymentItem {
                        client_id: "b-ov-2".to_string(),
                        recipient_address: recipient,
                        amount: (i64::MAX / 2) + 1,
                        payment_id: None,
                    },
                ],
            }),
        )
        .await
        .into_response();
        assert_eq!(bulk_overflow.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn enforces_strict_idempotency_payload_match_duplicate_items_subset_batches_and_mining_metadata() {
        let state = setup_app_state("default", Network::MainNet).await;
        let recipient_a = make_dual_address(
            401,
            402,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();
        let recipient_b = make_dual_address(
            403,
            404,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();

        // Duplicate client_id inside one bulk request must return 400 (not 500 UNIQUE constraint crash)
        let dup_in_req = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "default".to_string(),
                items: vec![
                    BulkPaymentItem {
                        client_id: "dup-1".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 1_000,
                        payment_id: None,
                    },
                    BulkPaymentItem {
                        client_id: "dup-1".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 1_000,
                        payment_id: None,
                    },
                ],
            }),
        )
        .await
        .into_response();
        assert_eq!(dup_in_req.status(), StatusCode::BAD_REQUEST);

        // Create a 3-item batch, then verify subset replay [i1, i2] is rejected (400) and conflicting replay is rejected (400)
        let created_resp = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "default".to_string(),
                items: vec![
                    BulkPaymentItem {
                        client_id: "z-item".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 10_000,
                        payment_id: Some("m1".to_string()),
                    },
                    BulkPaymentItem {
                        client_id: "a-item".to_string(),
                        recipient_address: recipient_b.clone(),
                        amount: 20_000,
                        payment_id: None,
                    },
                    BulkPaymentItem {
                        client_id: "m-item".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 30_000,
                        payment_id: None,
                    },
                ],
            }),
        )
        .await
        .into_response();
        assert_eq!(created_resp.status(), StatusCode::ACCEPTED);
        let created_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(created_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        let batch_id = created_json["batch_id"].as_str().unwrap().to_string();

        // Subset replay [z-item, a-item] must return 400 Bad Request, NOT 200 OK
        let subset_resp = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "default".to_string(),
                items: vec![
                    BulkPaymentItem {
                        client_id: "z-item".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 10_000,
                        payment_id: Some("m1".to_string()),
                    },
                    BulkPaymentItem {
                        client_id: "a-item".to_string(),
                        recipient_address: recipient_b.clone(),
                        amount: 20_000,
                        payment_id: None,
                    },
                ],
            }),
        )
        .await
        .into_response();
        assert_eq!(subset_resp.status(), StatusCode::BAD_REQUEST);

        // Conflicting amount on single-payment idempotent key must return 400 Bad Request
        let conflict_single = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "z-item".to_string(),
                account_name: "default".to_string(),
                recipient_address: recipient_a.clone(),
                amount: 999_999,
                payment_id: Some("m1".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(conflict_single.status(), StatusCode::BAD_REQUEST);

        // Confirm the batch on-chain, then verify exact batch & single-payment idempotent replays include mining metadata and preserve request item order
        {
            let mut conn = state.db_pool.acquire().await.unwrap();
            PaymentBatch::update_to_confirmed(&mut conn, &batch_id, 500, vec![0xabu8; 32], 1_700_000_500)
                .await
                .unwrap();
        }

        let replay_batch = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "DEFAULT".to_string(),
                items: vec![
                    BulkPaymentItem {
                        client_id: "z-item".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 10_000,
                        payment_id: Some("m1".to_string()),
                    },
                    BulkPaymentItem {
                        client_id: "a-item".to_string(),
                        recipient_address: recipient_b,
                        amount: 20_000,
                        payment_id: None,
                    },
                    BulkPaymentItem {
                        client_id: "m-item".to_string(),
                        recipient_address: recipient_a.clone(),
                        amount: 30_000,
                        payment_id: None,
                    },
                ],
            }),
        )
        .await
        .into_response();
        assert_eq!(replay_batch.status(), StatusCode::OK);
        let replay_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(replay_batch.into_body(), usize::MAX).await.unwrap()).unwrap();
        let cids: Vec<&str> = replay_json["payments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["client_id"].as_str().unwrap())
            .collect();
        assert_eq!(cids, vec!["z-item", "a-item", "m-item"]);
        assert_eq!(replay_json["payments"][0]["mined_height"], 500);

        let replay_single = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "z-item".to_string(),
                account_name: "default".to_string(),
                recipient_address: recipient_a,
                amount: 10_000,
                payment_id: Some("m1".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(replay_single.status(), StatusCode::OK);
        let single_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(replay_single.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(single_json["mined_height"], 500);
    }

    #[tokio::test]
    async fn unbatched_payment_can_be_fetched_and_cancelled_without_datetime_decode_error() {
        let state = setup_app_state("default", Network::MainNet).await;
        let recipient = make_dual_address(
            501,
            502,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            None,
        )
        .to_base58();

        let created = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "unbatched-1".to_string(),
                account_name: "default".to_string(),
                recipient_address: recipient,
                amount: 25_000,
                payment_id: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(created.status(), StatusCode::ACCEPTED);
        let created_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(created.into_body(), usize::MAX).await.unwrap()).unwrap();
        let payment_id = created_json["payment_id"].as_str().unwrap().to_string();

        // Immediately querying GET /v1/payments/{id} before batching must return 200 OK (not 500 invalid datetime)
        let fetched = api_get_payment(State(state.db_pool.clone()), Path(payment_id.clone()))
            .await
            .into_response();
        assert_eq!(fetched.status(), StatusCode::OK);

        // Immediately cancelling POST /v1/payments/{id}/cancel before batching must return 200 OK CANCELLED
        let cancelled = api_cancel_payment(State(state.db_pool.clone()), Path(payment_id.clone()))
            .await
            .into_response();
        assert_eq!(cancelled.status(), StatusCode::OK);
        let cancel_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(cancelled.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(cancel_json["status"], "CANCELLED");

        // Cancelling a second time must return 400 Bad Request (already in final state)
        let second_cancel = api_cancel_payment(State(state.db_pool.clone()), Path(payment_id))
            .await
            .into_response();
        assert_eq!(second_cancel.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn embedded_payment_id_boundary_batched_cancel_and_payref_lookup_work_cleanly() {
        let state = setup_app_state("Treasury", Network::MainNet).await;

        // 108-byte embedded payment_id fits exactly within the 256-byte 2-output TransactionInfo change memo (17 + 67 + 108 + 64 = 256)
        let max_valid_integrated = make_dual_address(
            601,
            602,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            Some(vec![b'a'; 108]),
        )
        .to_base58();

        // 109-byte embedded payment_id reaches 257 bytes in a 2-output change memo and must be rejected with 400
        let over_limit_integrated = make_dual_address(
            601,
            602,
            Network::MainNet,
            TariAddressFeatures::create_one_sided_only(),
            Some(vec![b'a'; 109]),
        )
        .to_base58();

        let rejected = api_create_payment(
            State(state.clone()),
            Json(PaymentRequest {
                client_id: "int-109".to_string(),
                account_name: "Treasury".to_string(),
                recipient_address: over_limit_integrated,
                amount: 15_000,
                payment_id: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);

        // Create a 1-item batch with the valid 108-byte integrated address, then cancel it via api_cancel_payment
        let batch_resp = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "treasury".to_string(),
                items: vec![BulkPaymentItem {
                    client_id: "int-108".to_string(),
                    recipient_address: max_valid_integrated.clone(),
                    amount: 15_000,
                    payment_id: None,
                }],
            }),
        )
        .await
        .into_response();
        assert_eq!(batch_resp.status(), StatusCode::ACCEPTED);
        let batch_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(batch_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        let pid = batch_json["payments"][0]["payment_id"].as_str().unwrap().to_string();

        let cancel_batched = api_cancel_payment(State(state.db_pool.clone()), Path(pid.clone()))
            .await
            .into_response();
        assert_eq!(cancel_batched.status(), StatusCode::OK);

        // Confirm another batch and verify api_get_payment_by_payref returns batch mining metadata
        let batch2_resp = api_create_payment_batch(
            State(state.clone()),
            Json(BulkPaymentRequest {
                account_name: "Treasury".to_string(),
                items: vec![BulkPaymentItem {
                    client_id: "payref-item".to_string(),
                    recipient_address: max_valid_integrated,
                    amount: 40_000,
                    payment_id: None,
                }],
            }),
        )
        .await
        .into_response();
        let batch2_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(batch2_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        let batch2_id = batch2_json["batch_id"].as_str().unwrap().to_string();
        let pid2 = batch2_json["payments"][0]["payment_id"].as_str().unwrap().to_string();

        {
            let mut conn = state.db_pool.acquire().await.unwrap();
            PaymentBatch::update_to_confirmed(&mut conn, &batch2_id, 777, vec![0xcd; 32], 1_700_000_777)
                .await
                .unwrap();
            Payment::update_payment_to_confirmed(&mut conn, &pid2, "payref-xyz-123")
                .await
                .unwrap();
        }

        let by_ref = api_get_payment_by_payref(State(state.db_pool.clone()), Path("payref-xyz-123".to_string()))
            .await
            .into_response();
        assert_eq!(by_ref.status(), StatusCode::OK);
        let by_ref_json: serde_json::Value =
            serde_json::from_slice(&to_bytes(by_ref.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(by_ref_json["payment_id"], pid2);
        assert_eq!(by_ref_json["mined_height"], 777);
    }
}
