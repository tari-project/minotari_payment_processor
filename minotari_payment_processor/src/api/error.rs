use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use log::error;
use serde_json::json;
use thiserror::Error;
use utoipa::{
    PartialSchema, ToSchema,
    openapi::{
        ObjectBuilder, RefOr,
        schema::{Schema, Type},
    },
};

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("Internal server error: {0}")]
    #[allow(dead_code)]
    InternalServerError(String),
    #[error("Database error: {0}")]
    DbError(String),
    #[error("Not found: {0}")]
    NotFound(String),
    #[error("Bad request: {0}")]
    BadRequest(String),
}

impl PartialSchema for ApiError {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .property("error", ObjectBuilder::new().schema_type(Type::String))
            .required("error")
            .into()
    }
}

impl ToSchema for ApiError {}

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        ApiError::DbError(err.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, error_message) = match self {
            ApiError::InternalServerError(msg) => {
                error!(error = &*msg; "API internal server error");
                (StatusCode::INTERNAL_SERVER_ERROR, msg)
            },
            ApiError::DbError(e) => {
                error!(error = &*e; "API database error");
                (StatusCode::INTERNAL_SERVER_ERROR, "Internal database error".to_string())
            },
            ApiError::NotFound(msg) => (StatusCode::NOT_FOUND, msg),
            ApiError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
        };

        let body = Json(json!({
            "error": error_message,
        }));

        (status, body).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use utoipa::OpenApi;

    #[tokio::test]
    async fn db_error_response_redacts_internal_sqlite_details() {
        let sensitive = "error returned from database: (code: 2067) UNIQUE constraint failed: payments.client_id (/var/lib/payments.db)";
        let response = ApiError::DbError(sensitive.to_string()).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let err_str = payload["error"].as_str().unwrap();

        assert_eq!(err_str, "Internal database error");
        assert!(!err_str.contains("UNIQUE constraint"));
        assert!(!err_str.contains("/var/lib/payments.db"));
    }

    #[test]
    fn openapi_schema_for_api_error_matches_json_error_envelope() {
        let doc = serde_json::to_value(crate::api::ApiDoc::openapi()).unwrap();
        let schema = &doc["components"]["schemas"]["ApiError"];
        assert_eq!(
            schema["type"], "object",
            "ApiError schema must be an object, got: {schema}"
        );
        assert_eq!(schema["properties"]["error"]["type"], "string");
        let required = schema["required"]
            .as_array()
            .expect("ApiError must mark error as required");
        assert!(required.iter().any(|v| v.as_str() == Some("error")));
    }
}
