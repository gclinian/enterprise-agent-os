//! `AppError`: the single error type HTTP handlers return. It renders as a JSON body
//! `{"error": {"code", "message"}}` and never leaks internal details to the client.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use thiserror::Error;

use crate::core::audit::AuditError;
use crate::core::db::DbError;
use crate::core::messaging::ChannelError;
use crate::core::org::OrgError;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Unauthorized(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    ServiceUnavailable(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl AppError {
    fn status_and_code(&self) -> (StatusCode, &'static str) {
        match self {
            AppError::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad_request"),
            AppError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, "unauthorized"),
            AppError::Forbidden(_) => (StatusCode::FORBIDDEN, "forbidden"),
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            AppError::ServiceUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "service_unavailable")
            }
            AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code) = self.status_and_code();
        let message = match &self {
            AppError::Internal(error) => {
                // Full detail goes to the log; the client gets a generic message.
                tracing::error!(error = ?error, "request failed");
                "internal server error".to_string()
            }
            other => other.to_string(),
        };
        (
            status,
            Json(json!({ "error": { "code": code, "message": message } })),
        )
            .into_response()
    }
}

impl From<DbError> for AppError {
    fn from(error: DbError) -> Self {
        AppError::Internal(error.into())
    }
}

impl From<OrgError> for AppError {
    fn from(error: OrgError) -> Self {
        AppError::Internal(error.into())
    }
}

impl From<AuditError> for AppError {
    fn from(error: AuditError) -> Self {
        AppError::Internal(error.into())
    }
}

impl From<ChannelError> for AppError {
    fn from(error: ChannelError) -> Self {
        match error {
            ChannelError::InvalidPayload(reason) => AppError::BadRequest(reason),
            ChannelError::Unauthorized(reason) => AppError::Unauthorized(reason),
            ChannelError::UnknownChannel(channel) => {
                AppError::NotFound(format!("no channel named `{channel}` is connected"))
            }
            ChannelError::Unsupported(reason) => AppError::NotFound(reason),
            other => AppError::Internal(other.into()),
        }
    }
}
