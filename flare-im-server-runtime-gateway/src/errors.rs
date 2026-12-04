use axum::{
    Json,
    response::{IntoResponse, Response},
};
use flare_grpc_proto::google::rpc::{ErrorInfo, Status as RpcStatus};
use flare_im_server_runtime_transport::http::response::ApiResponse;
use http::StatusCode;
use prost::Message;
use tonic::{Code, Status};

const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";

#[derive(Debug)]
pub struct GatewayError {
    pub status: StatusCode,
    pub reason: String,
    pub message: String,
    pub(crate) retryable: Option<bool>,
}

impl GatewayError {
    pub fn new(status: StatusCode, reason: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            reason: reason.into(),
            message: message.into(),
            retryable: None,
        }
    }

    pub fn invalid(reason: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, reason, "invalid request")
    }

    /// Construct the rich status emitted by services on the gateway boundary.
    pub fn rpc_status(code: Code, reason: impl Into<String>, public_message: &str) -> Status {
        Self::rpc_status_with_metadata(code, reason.into(), public_message, Default::default())
    }

    /// The deployment must change before the service can handle a request.
    pub fn rpc_configuration_unavailable(
        reason: impl Into<String>,
        public_message: &str,
    ) -> Status {
        Self::rpc_status_with_metadata(
            Code::Unavailable,
            reason.into(),
            public_message,
            [("retryable".into(), "false".into())].into_iter().collect(),
        )
    }

    pub fn rpc_http_status(http: StatusCode, reason: impl Into<String>, public_message: &str) -> Status {
        let code = match http {
            StatusCode::UNPROCESSABLE_ENTITY => Code::FailedPrecondition,
            StatusCode::BAD_GATEWAY => Code::Unavailable,
            StatusCode::NOT_FOUND => Code::NotFound,
            StatusCode::CONFLICT => Code::Aborted,
            StatusCode::TOO_MANY_REQUESTS => Code::ResourceExhausted,
            StatusCode::SERVICE_UNAVAILABLE => Code::Unavailable,
            _ => Code::PermissionDenied,
        };
        Self::rpc_status_with_metadata(code, reason.into(), public_message, [
            ("http_status".into(), http.as_u16().to_string()),
        ].into_iter().collect())
    }

    fn rpc_status_with_metadata(
        code: Code,
        reason: String,
        public_message: &str,
        metadata: std::collections::HashMap<String, String>,
    ) -> Status {
        let info = ErrorInfo {
            reason,
            metadata,
            ..Default::default()
        };
        let detail = prost_types::Any {
            type_url: ERROR_INFO.into(),
            value: info.encode_to_vec(),
        };
        let details = RpcStatus {
            code: code as i32,
            message: public_message.into(),
            details: vec![detail],
        };
        Status::with_details(code, public_message, details.encode_to_vec().into())
    }

    pub fn from_rpc(status: Status) -> Self {
        let (http, default_reason) = match status.code() {
            Code::Cancelled => (StatusCode::REQUEST_TIMEOUT, "REQUEST_CANCELLED"),
            Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange => {
                (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT")
            }
            Code::DeadlineExceeded => (StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED"),
            Code::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND"),
            Code::AlreadyExists | Code::Aborted => (StatusCode::CONFLICT, "CONFLICT"),
            Code::PermissionDenied => (StatusCode::FORBIDDEN, "PERMISSION_DENIED"),
            Code::ResourceExhausted => (StatusCode::TOO_MANY_REQUESTS, "RESOURCE_EXHAUSTED"),
            Code::Unimplemented => (StatusCode::NOT_IMPLEMENTED, "UNIMPLEMENTED"),
            Code::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE"),
            Code::Unauthenticated => (StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL"),
        };
        let info = RpcStatus::decode(status.details())
            .ok()
            .filter(|details| details.code == status.code() as i32)
            .and_then(|details| {
                details
                    .details
                    .into_iter()
                    .find(|detail| detail.type_url == ERROR_INFO)
            })
            .and_then(|detail| ErrorInfo::decode(detail.value.as_slice()).ok());
        let retryable = info
            .as_ref()
            .and_then(|info| info.metadata.get("retryable"))
            .and_then(|value| value.parse::<bool>().ok());
        let http = match (
            status.code(),
            info.as_ref().and_then(|info| info.metadata.get("http_status")).map(String::as_str),
        ) {
            (Code::FailedPrecondition, Some("422")) => StatusCode::UNPROCESSABLE_ENTITY,
            (Code::Unavailable, Some("502")) => StatusCode::BAD_GATEWAY,
            _ => http,
        };
        let reason = info.map(|info| info.reason).filter(|reason| {
            !reason.is_empty()
                && reason.len() <= 63
                && reason
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        });
        let message = if reason.is_none() || http.is_server_error() || status.message().is_empty() {
            http.canonical_reason().unwrap_or(default_reason)
        } else {
            status.message()
        };
        let mut error = Self::new(http, reason.as_deref().unwrap_or(default_reason), message);
        error.retryable = retryable;
        error
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let retry = matches!(
            self.reason.as_str(),
            "AUTH_MATERIAL_NOT_READY" | "AUTH_MATERIAL_STALE"
        );
        let envelope =
            ApiResponse::<()>::error(i32::from(self.status.as_u16()), self.reason, self.message);
        let mut response = (self.status, Json(envelope)).into_response();
        if retry {
            response.headers_mut().insert(
                http::header::RETRY_AFTER,
                http::HeaderValue::from_static("1"),
            );
        }
        response
    }
}
