//! gRPC metadata 上下文编解码与请求上下文提取
//!
//! 不依赖其他 gRPC 模块

mod metadata_codec;
mod request_context;

pub use metadata_codec::{decode_context_from_metadata, encode_context_to_metadata};

pub use request_context::{
    create_traced_metadata, error_to_status, extract_ctx_from_request_opt, extract_device_id,
    extract_session_id, extract_trace_id, extract_user_id, require_ctx_from_request,
    require_request_id, require_tenant_id, require_user_id, wait_for_server_ready,
};
