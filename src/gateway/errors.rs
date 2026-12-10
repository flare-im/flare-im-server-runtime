use crate::transport::http::response::ApiResponse;
use axum::{
    Json,
    response::{IntoResponse, Response},
};
use flare_im_core_protocol_grpc::google::rpc::{ErrorInfo, Status as RpcStatus};
use http::StatusCode;
use prost::Message;
use serde::Serialize;
use std::collections::BTreeMap;
use tonic::{Code, Status};

const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";
const MAX_PARAMS_BYTES: usize = 4096;

#[derive(Debug, Serialize)]
struct LocalizedFault {
    message_key: String,
    params: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct GatewayError {
    pub status: StatusCode,
    pub reason: String,
    pub message: String,
    pub(crate) retryable: Option<bool>,
    localized: Option<Box<LocalizedFault>>,
    client_data: Option<serde_json::Value>,
    pub(crate) retry_after_secs: Option<u64>,
}

impl GatewayError {
    pub fn new(status: StatusCode, reason: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            reason: reason.into(),
            message: message.into(),
            retryable: None,
            localized: None,
            client_data: None,
            retry_after_secs: None,
        }
    }

    pub fn invalid(reason: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, reason, "invalid request")
    }

    pub fn with_client_data(mut self, data: serde_json::Value) -> Self {
        self.client_data = Some(data);
        self
    }

    pub fn retry_after(mut self, seconds: u64) -> Self {
        self.retry_after_secs = Some(seconds);
        self
    }

    /// Construct the rich status emitted by services on the gateway boundary.
    pub fn rpc_status(code: Code, reason: impl Into<String>, public_message: &str) -> Status {
        Self::rpc_status_with_metadata(code, reason.into(), public_message, Default::default())
    }

    /// Forward a bounded, client-facing business error without changing the HTTP machine reason.
    pub fn rpc_fault_status(
        code: Code,
        message_key: &str,
        params: BTreeMap<String, String>,
    ) -> Status {
        let mut metadata = std::collections::HashMap::new();
        if valid_message_key(message_key) {
            metadata.insert("message_key".to_owned(), message_key.to_owned());
            if let Ok(encoded) = serde_json::to_string(&params)
                && encoded.len() <= MAX_PARAMS_BYTES
            {
                metadata.insert("params".to_owned(), encoded);
            }
        }
        Self::rpc_status_with_metadata(code, String::new(), "", metadata)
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

    pub fn rpc_http_status(
        http: StatusCode,
        reason: impl Into<String>,
        public_message: &str,
    ) -> Status {
        Self::rpc_http_status_with_retry(http, reason, public_message, None)
    }

    /// Construct an HTTP failure with an explicit retry policy at the service boundary.
    pub fn rpc_http_status_with_retry(
        http: StatusCode,
        reason: impl Into<String>,
        public_message: &str,
        retryable: Option<bool>,
    ) -> Status {
        let code = match http {
            StatusCode::BAD_REQUEST => Code::InvalidArgument,
            StatusCode::UNAUTHORIZED => Code::Unauthenticated,
            StatusCode::PAYLOAD_TOO_LARGE => Code::ResourceExhausted,
            StatusCode::UNPROCESSABLE_ENTITY => Code::FailedPrecondition,
            StatusCode::BAD_GATEWAY => Code::Unavailable,
            StatusCode::NOT_FOUND => Code::NotFound,
            StatusCode::CONFLICT => Code::Aborted,
            StatusCode::TOO_MANY_REQUESTS => Code::ResourceExhausted,
            StatusCode::SERVICE_UNAVAILABLE => Code::Unavailable,
            _ if http.is_server_error() => Code::Internal,
            _ => Code::PermissionDenied,
        };
        let mut metadata = [("http_status".into(), http.as_u16().to_string())]
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>();
        if let Some(retryable) = retryable {
            metadata.insert("retryable".into(), retryable.to_string());
        }
        Self::rpc_status_with_metadata(code, reason.into(), public_message, metadata)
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
        let gateway_info = RpcStatus::decode(status.details())
            .ok()
            .filter(|details| details.code == status.code() as i32)
            .and_then(|details| {
                details
                    .details
                    .into_iter()
                    .find(|detail| detail.type_url == ERROR_INFO)
            })
            .and_then(|detail| ErrorInfo::decode(detail.value.as_slice()).ok());
        let http_override = gateway_info
            .as_ref()
            .and_then(|info| info.metadata.get("http_status"))
            .and_then(|code| code.parse::<StatusCode>().ok())
            .filter(|code| code.is_client_error() || code.is_server_error());
        let (info, http) = if let Some(info) = gateway_info {
            (Some(info), http_override.unwrap_or(http))
        } else if let Some(detail) = crate::base::error::grpc::decode_error_detail(&status) {
            let http = match (status.code(), detail.code) {
                (Code::FailedPrecondition, 422) => StatusCode::UNPROCESSABLE_ENTITY,
                (Code::Unavailable, 502) => StatusCode::BAD_GATEWAY,
                _ => http,
            };
            let info = ErrorInfo {
                reason: detail.reason,
                ..Default::default()
            };
            (Some(info), http)
        } else {
            (None, http)
        };
        let retryable = info
            .as_ref()
            .and_then(|info| info.metadata.get("retryable"))
            .and_then(|value| value.parse::<bool>().ok());
        let localized = if http.is_client_error() {
            info.as_ref().and_then(localized_fault)
        } else {
            None
        };
        let reason = info.map(|info| info.reason).filter(|reason| {
            (!reason.is_empty()
                && reason.len() <= 63
                && reason
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
                || (http_override.is_some() && valid_namespaced_reason(reason))
        });
        let message = if let Some(fault) = &localized {
            fault.message_key.as_str()
        } else if reason.is_none() || http.is_server_error() || status.message().is_empty() {
            http.canonical_reason().unwrap_or(default_reason)
        } else {
            status.message()
        };
        let mut error = Self::new(http, reason.as_deref().unwrap_or(default_reason), message);
        error.retryable = retryable;
        error.localized = localized.map(Box::new);
        error
    }
}

fn valid_namespaced_reason(reason: &str) -> bool {
    reason.len() <= 192
        && reason.contains('.')
        && reason.split('.').all(|segment| {
            !segment.is_empty()
                && segment.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
        })
}

fn valid_message_key(value: &str) -> bool {
    value.starts_with("error.")
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn localized_fault(info: &ErrorInfo) -> Option<LocalizedFault> {
    let message_key = info
        .metadata
        .get("message_key")
        .filter(|key| valid_message_key(key))?;
    let params = info
        .metadata
        .get("params")
        .filter(|encoded| encoded.len() <= MAX_PARAMS_BYTES)
        .and_then(|encoded| serde_json::from_str::<BTreeMap<String, String>>(encoded).ok())
        .unwrap_or_default();
    Some(LocalizedFault {
        message_key: message_key.clone(),
        params,
    })
}

#[derive(Serialize)]
struct GatewayErrorEnvelope {
    #[serde(flatten)]
    response: ApiResponse<()>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<LocalizedFault>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        if let Some(data) = self.client_data {
            return (
                self.status,
                Json(serde_json::json!({"code": self.reason, "data": data})),
            )
                .into_response();
        }
        let retry_after = self.retry_after_secs.or_else(|| {
            matches!(
                self.reason.as_str(),
                "AUTH_MATERIAL_NOT_READY" | "AUTH_MATERIAL_STALE"
            )
            .then_some(1)
        });
        let envelope = GatewayErrorEnvelope {
            response: ApiResponse::<()>::error(
                i32::from(self.status.as_u16()),
                self.reason,
                self.message,
            ),
            error: self.localized.map(|fault| *fault),
            retryable: self.retryable,
        };
        let mut response = (self.status, Json(envelope)).into_response();
        if let Some(seconds) = retry_after {
            response
                .headers_mut()
                .insert(http::header::RETRY_AFTER, http::HeaderValue::from(seconds));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use serde_json::{Value, json};

    #[test]
    fn gateway_error_stays_below_clippy_large_result_threshold() {
        let size = std::mem::size_of::<GatewayError>();
        println!("GatewayError: {size} bytes");
        assert!(size < 128, "GatewayError is {size} bytes");
    }

    #[tokio::test]
    async fn the_http_error_preserves_public_fault_parameters_and_machine_reason() {
        let status = GatewayError::rpc_fault_status(
            Code::Aborted,
            "error.resource.conflict",
            BTreeMap::from([("revision".to_owned(), "9007199254740993".to_owned())]),
        );
        let response = GatewayError::from_rpc(status).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(body["reason"], "CONFLICT");
        assert_eq!(
            body["error"],
            json!({
                "message_key": "error.resource.conflict",
                "params": { "revision": "9007199254740993" },
            })
        );
    }

    #[test]
    fn service_failures_do_not_forward_business_metadata() {
        let status = GatewayError::rpc_fault_status(
            Code::Unavailable,
            "error.resource.unavailable",
            BTreeMap::from([("detail".to_owned(), "unavailable".to_owned())]),
        );
        let error = GatewayError::from_rpc(status);
        assert!(error.localized.is_none());
        assert_eq!(error.reason, "UNAVAILABLE");
    }
}
