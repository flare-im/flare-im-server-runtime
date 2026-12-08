use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};

#[cfg(feature = "redis-auth")]
pub mod redis;

#[cfg(feature = "redis-auth")]
pub use redis::RedisTokenStore;

/// App-scoped gateway disconnect command. Never accept a bare user ID as a
/// kick command: the same user ID may exist in multiple apps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KickSignal {
    pub app_id: String,
    pub user_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
    /// Exact gateway connection to close when an old session is replaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    /// Typed reason the gateway sends to each closed connection before closing it
    /// (e.g. `APP_UNAVAILABLE`, `TOKEN_REVOKED`), so clients can tell a
    /// revocation from a network drop. Signals without it close with a generic reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// 令牌存储接口，用于记录活跃令牌并支持撤销
pub trait TokenStore: Send + Sync {
    /// 记录一个新签发的令牌
    fn register(&self, app_id: &str, user_id: &str, jti: &str, ttl: Duration) -> Result<()>;

    /// 撤销指定令牌
    fn revoke(&self, app_id: &str, user_id: &str, jti: &str, ttl: Duration) -> Result<()>;

    /// 撤销指定用户的全部令牌
    fn revoke_user(&self, app_id: &str, user_id: &str, ttl: Duration) -> Result<()>;

    /// 检查令牌是否已被撤销
    fn is_revoked(&self, jti: &str) -> Result<bool>;

    /// 发布「踢用户」信号，通知各长连接网关关闭该用户的活连接（撤销即断）。
    /// 默认无操作；仅 redis 实现走 pubsub。
    fn publish_kick(&self, _signal: &KickSignal) -> Result<()> {
        Ok(())
    }
}
