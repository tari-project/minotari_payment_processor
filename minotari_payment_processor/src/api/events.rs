use axum::{
    Json,
    extract::{Query, State},
    response::IntoResponse,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::SqlitePool;
use utoipa::{IntoParams, ToSchema};

use crate::api::error::ApiError;
use crate::db::event::{Event, EventFilter, MAX_PAGE_SIZE};

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct GetEventsQuery {
    #[param(required = false)]
    pub account_name: Option<String>,
    #[param(required = false)]
    pub payment_id: Option<String>,
    #[param(required = false)]
    pub batch_id: Option<String>,
    #[param(required = false)]
    pub event_type: Option<String>,
    #[param(required = false)]
    pub from: Option<DateTime<Utc>>,
    #[param(required = false)]
    pub to: Option<DateTime<Utc>>,
    #[param(required = false)]
    pub limit: Option<i64>,
    #[param(required = false)]
    pub offset: Option<i64>,
}

#[derive(Debug, serde::Serialize, ToSchema)]
pub struct EventListResponse {
    pub events: Vec<Event>,
    pub total_count: i64,
}

#[utoipa::path(
    get,
    path = "/v1/events",
    params(GetEventsQuery),
    responses(
        (status = 200, description = "List of events", body = EventListResponse),
        (status = 400, description = "Bad request (Invalid pagination or date range)", body = ApiError),
        (status = 500, description = "Internal server error", body = ApiError)
    )
)]
pub async fn api_get_events(
    State(db_pool): State<SqlitePool>,
    Query(params): Query<GetEventsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    if let Some(limit) = params.limit
        && !(1..=MAX_PAGE_SIZE).contains(&limit)
    {
        return Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {}",
            MAX_PAGE_SIZE
        )));
    }
    if let Some(offset) = params.offset
        && offset < 0
    {
        return Err(ApiError::BadRequest("offset must be non-negative".to_string()));
    }
    if let (Some(from), Some(to)) = (params.from, params.to)
        && from > to
    {
        return Err(ApiError::BadRequest(
            "from timestamp must not be after to timestamp".to_string(),
        ));
    }

    let filter = EventFilter {
        account_name: params.account_name,
        payment_id: params.payment_id,
        batch_id: params.batch_id,
        event_type: params.event_type,
        from_date: params.from,
        to_date: params.to,
        limit: params.limit,
        offset: params.offset,
    };

    let (events, total_count) = Event::query(&db_pool, filter).await?;

    Ok(Json(EventListResponse { events, total_count }))
}

#[cfg(test)]
mod tests {
    use axum::{body::to_bytes, http::StatusCode, response::IntoResponse};
    use chrono::TimeZone;

    use super::*;
    use crate::db::{event::EventType, init_db};

    #[tokio::test]
    async fn rejects_invalid_pagination_and_orders_same_timestamp_events_deterministically() {
        let pool = init_db("sqlite::memory:").await.unwrap();
        let mut conn = pool.acquire().await.unwrap();

        let id1 = Event::insert(
            &mut conn,
            EventType::PaymentReceived,
            "first".to_string(),
            None,
            "Treasury".to_string(),
            Some("p1".to_string()),
            None,
        )
        .await
        .unwrap();
        let id2 = Event::insert(
            &mut conn,
            EventType::BatchCreated,
            "second".to_string(),
            None,
            "Treasury".to_string(),
            None,
            Some("b1".to_string()),
        )
        .await
        .unwrap();
        assert!(id2 > id1);

        // Negative limit (-1 in SQLite means UNBOUNDED) must be rejected with 400 Bad Request
        let neg_limit_resp = api_get_events(
            State(pool.clone()),
            Query(GetEventsQuery {
                account_name: None,
                payment_id: None,
                batch_id: None,
                event_type: None,
                from: None,
                to: None,
                limit: Some(-1),
                offset: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(neg_limit_resp.status(), StatusCode::BAD_REQUEST);

        // Negative offset must be rejected with 400 Bad Request
        let neg_offset_resp = api_get_events(
            State(pool.clone()),
            Query(GetEventsQuery {
                account_name: None,
                payment_id: None,
                batch_id: None,
                event_type: None,
                from: None,
                to: None,
                limit: Some(10),
                offset: Some(-5),
            }),
        )
        .await
        .into_response();
        assert_eq!(neg_offset_resp.status(), StatusCode::BAD_REQUEST);

        // Inverted date range (from > to) must be rejected with 400 Bad Request
        let inverted_dates_resp = api_get_events(
            State(pool.clone()),
            Query(GetEventsQuery {
                account_name: None,
                payment_id: None,
                batch_id: None,
                event_type: None,
                from: Some(Utc.with_ymd_and_hms(2026, 6, 2, 0, 0, 0).unwrap()),
                to: Some(Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap()),
                limit: Some(10),
                offset: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(inverted_dates_resp.status(), StatusCode::BAD_REQUEST);

        // Events inserted within the same 1-second SQLite CURRENT_TIMESTAMP must return newest id first
        let ok_resp = api_get_events(
            State(pool.clone()),
            Query(GetEventsQuery {
                account_name: None,
                payment_id: None,
                batch_id: None,
                event_type: None,
                from: None,
                to: None,
                limit: Some(10),
                offset: None,
            }),
        )
        .await
        .into_response();
        assert_eq!(ok_resp.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(ok_resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        let ids: Vec<i64> = body["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![id2, id1]);
    }
}
