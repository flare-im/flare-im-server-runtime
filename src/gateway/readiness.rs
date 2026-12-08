//! The fixed readiness endpoint. Hosts supply the readiness check for their materials.

use std::future::Future;

use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};

pub fn readyz_router<F, Fut>(check: F) -> Router
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    Router::new().route(
        crate::gateway::routes::READINESS,
        get(move || async move {
            match check().await {
                Ok(()) => (StatusCode::OK, "ready").into_response(),
                Err(reason) => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("not ready: {reason}"),
                )
                    .into_response(),
            }
        }),
    )
}
