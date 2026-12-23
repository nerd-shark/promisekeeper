//! Typed errors all the way to the response.
//!
//! `PromiseError` (Part 4, extended in Part 9) already says what went wrong.
//! This file only decides which HTTP status each variant becomes. The match is
//! exhaustive on purpose: adding a variant to `PromiseError` stops this crate
//! from compiling until someone picks a status for it.

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use promisekeeper::PromiseError;
use serde::Serialize;

/// Everything a handler can fail with.
#[derive(Debug)]
pub enum ApiError {
    /// The engine or the lifecycle refused the request.
    Promise(PromiseError),
    /// The request was well-formed JSON but broke a rule this API adds.
    BadRequest(&'static str),
    /// The body was not JSON this endpoint accepts. Carries axum's status
    /// (400, 415, 422 or 413). The parser's message is dropped because it can
    /// quote the input.
    Malformed(StatusCode),
    /// No promise has this id. The id is unparseable or unknown; either way it
    /// is not echoed.
    UnknownId,
    /// Missing or wrong bearer token.
    Unauthorized,
}

impl From<PromiseError> for ApiError {
    fn from(err: PromiseError) -> Self {
        ApiError::Promise(err)
    }
}

/// The status and the stable machine-readable code for each `PromiseError`.
pub fn classify(err: &PromiseError) -> (StatusCode, &'static str) {
    match err {
        PromiseError::InvalidTask(_) => (StatusCode::UNPROCESSABLE_ENTITY, "invalid_task"),
        PromiseError::NotFound { .. } => (StatusCode::NOT_FOUND, "not_found"),
        PromiseError::QueueFull { .. } => (StatusCode::SERVICE_UNAVAILABLE, "queue_full"),
        PromiseError::RateLimited { .. } => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
        PromiseError::AgentTimeout { .. } => (StatusCode::GATEWAY_TIMEOUT, "agent_timeout"),
        PromiseError::ToolFailed { .. } => (StatusCode::BAD_GATEWAY, "tool_failed"),
        PromiseError::IllegalTransition { .. } => (StatusCode::CONFLICT, "illegal_transition"),
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Serialize)]
struct ErrorDetail {
    code: &'static str,
    message: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message, retry_after) = match &self {
            ApiError::Promise(err) => {
                let (status, code) = classify(err);
                let retry = err.server_retry_after().map(|d| d.as_secs());
                // `PromiseError`'s Display never includes the task text, so
                // the message is safe to send back.
                (status, code, err.to_string(), retry)
            }
            ApiError::BadRequest(message) => (
                StatusCode::BAD_REQUEST,
                "bad_request",
                (*message).to_string(),
                None,
            ),
            ApiError::Malformed(status) => (
                *status,
                "malformed_body",
                "the request body is not a valid promise request".to_string(),
                None,
            ),
            ApiError::UnknownId => (
                StatusCode::NOT_FOUND,
                "not_found",
                "no promise with that id".to_string(),
                None,
            ),
            ApiError::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "a valid bearer token is required".to_string(),
                None,
            ),
        };
        let body = Json(ErrorBody {
            error: ErrorDetail { code, message },
        });
        let mut response = (status, body).into_response();
        if let Some(secs) = retry_after {
            if let Ok(value) = secs.to_string().parse() {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
        }
        if status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, "Bearer".parse().expect("static"));
        }
        response
    }
}
