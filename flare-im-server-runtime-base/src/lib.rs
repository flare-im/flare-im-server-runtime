//! Shared server primitives for Flare services.
//!
//! `flare-im-server-runtime-base` is the dependency-light foundation used by the rest of
//! the server-core crates. It provides context propagation, typed errors,
//! service metadata, IDs, and small utility helpers. Configuration loading lives in
//! `flare-im-server-runtime-config`.
//!
//! # Main Modules
//!
//! - [`context`] carries app, actor, trace, request, device, and audit
//!   metadata through async service boundaries.
//! - [`error`] provides typed error codes, categories, builders, and localized
//!   error payloads.
//! - [`i18n`] provides built-in English and Chinese translation tables for
//!   structured errors.
//! - [`id`] provides Snowflake-style ID generation.

pub mod context;
pub mod context_mapping;
pub mod error;
pub mod i18n;
pub mod id;
pub mod control_plane;

// Re-exports - Context
pub use context::{
    ActorContext, ActorType, AuditContext, Context, ContextError, ContextExt, Ctx, ExtendedContext,
    TaskControl, TypeMap,
};

// Re-exports - Error
pub use error::{
    ErrorBuilder, ErrorCategory, ErrorCode, FlareError, FlareServerError, LocalizedError, Result,
    ServerError,
};

// Re-exports - I18n
pub use i18n::{I18n, default_en_us_translations, default_zh_cn_translations};

// Re-exports - Types

// Re-exports - ID
pub use id::{SnowflakeError, SnowflakeGenerator};

/// Common imports for service code.
pub mod prelude {
    pub use crate::context::{Context, ContextExt, Ctx};
    pub use crate::error::{ErrorBuilder, FlareError, Result};
}
