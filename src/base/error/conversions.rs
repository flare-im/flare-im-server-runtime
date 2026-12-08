//! 错误类型转换实现
//!
//! 提供各种错误类型之间的转换

use super::{ErrorCode, FlareError, LocalizedError};
use std::io;

impl From<io::Error> for FlareError {
    fn from(err: io::Error) -> Self {
        FlareError::io(err.to_string())
    }
}

impl From<serde_json::Error> for FlareError {
    fn from(err: serde_json::Error) -> Self {
        FlareError::serialization_error(format!("JSON 序列化错误: {}", err))
    }
}

impl From<tonic::Status> for FlareError {
    fn from(status: tonic::Status) -> Self {
        // 尝试从 status 的 details 中提取错误代码
        let code = status.code();
        let message = status.message();

        // 根据 gRPC 状态码映射到 Flare 错误代码
        let error_code = match code {
            tonic::Code::Unauthenticated => ErrorCode::AuthenticationFailed,
            tonic::Code::PermissionDenied => ErrorCode::PermissionDenied,
            tonic::Code::InvalidArgument => ErrorCode::InvalidParameter,
            tonic::Code::NotFound => ErrorCode::UserNotFound,
            tonic::Code::AlreadyExists => ErrorCode::GeneralError,
            tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
            tonic::Code::Internal => ErrorCode::InternalError,
            tonic::Code::Unavailable => ErrorCode::ServiceUnavailable,
            tonic::Code::DeadlineExceeded => ErrorCode::OperationTimeout,
            _ => ErrorCode::UnknownError,
        };

        FlareError::localized(error_code, message)
    }
}

impl From<tonic::transport::Error> for FlareError {
    fn from(err: tonic::transport::Error) -> Self {
        FlareError::localized(
            ErrorCode::NetworkError,
            format!("gRPC transport error: {err}"),
        )
    }
}

impl From<prost::EncodeError> for FlareError {
    fn from(err: prost::EncodeError) -> Self {
        FlareError::serialization_error(format!("protobuf encode error: {err}"))
    }
}

impl From<prost::DecodeError> for FlareError {
    fn from(err: prost::DecodeError) -> Self {
        FlareError::deserialization_error(format!("protobuf decode error: {err}"))
    }
}

impl From<std::num::TryFromIntError> for FlareError {
    fn from(err: std::num::TryFromIntError) -> Self {
        FlareError::localized(
            ErrorCode::InvalidParameter,
            format!("integer conversion error: {err}"),
        )
    }
}

impl From<LocalizedError> for FlareError {
    fn from(err: LocalizedError) -> Self {
        FlareError::Localized {
            code: err.code,
            reason: err.reason,
            details: err.details,
            params: err.params,
            timestamp: err.timestamp,
        }
    }
}

// ============================================================
// anyhow 错误转换支持
// ============================================================

impl From<anyhow::Error> for FlareError {
    fn from(err: anyhow::Error) -> Self {
        // 将 anyhow::Error 转换为系统错误
        FlareError::system(err.to_string())
    }
}

// ============================================================
// redis 错误转换支持
// ============================================================

#[cfg(feature = "redis")]
impl From<redis::RedisError> for FlareError {
    fn from(err: redis::RedisError) -> Self {
        FlareError::system(format!("Redis error: {}", err))
    }
}

#[cfg(feature = "postgres")]
impl From<sqlx::Error> for FlareError {
    fn from(err: sqlx::Error) -> Self {
        FlareError::localized(ErrorCode::DatabaseError, format!("database error: {err}"))
    }
}

/// 为 anyhow::Result 提供上下文扩展
///
/// 允许使用 `.context()` 和 `.with_context()` 方法将 anyhow 错误转换为 FlareError
pub trait AnyhowContext<T> {
    /// 添加上下文信息
    fn context<C>(self, context: C) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static;

    /// 使用闭包添加上下文信息
    fn with_context<C, F>(self, f: F) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static,
        F: FnOnce() -> C;
}

/// 为所有可显示的错误类型提供上下文扩展
///
/// 这允许任何 Result<T, E> 使用 `.context()` 方法，只要 E: Display。
impl<T, E> AnyhowContext<T> for Result<T, E>
where
    E: std::fmt::Display,
{
    fn context<C>(self, context: C) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static,
    {
        self.map_err(|err| FlareError::system(format!("{}: {}", context, err)))
    }

    fn with_context<C, F>(self, f: F) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static,
        F: FnOnce() -> C,
    {
        self.map_err(|err| {
            let context = f();
            FlareError::system(format!("{}: {}", context, err))
        })
    }
}

impl<T> AnyhowContext<T> for Option<T> {
    fn context<C>(self, context: C) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static,
    {
        self.ok_or_else(|| FlareError::system(context.to_string()))
    }

    fn with_context<C, F>(self, f: F) -> super::Result<T>
    where
        C: std::fmt::Display + Send + Sync + 'static,
        F: FnOnce() -> C,
    {
        self.ok_or_else(|| FlareError::system(f().to_string()))
    }
}
