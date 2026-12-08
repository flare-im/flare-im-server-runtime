//! Shared server primitives for Flare services.
//!
//! `flare_im_server_runtime::base` is the dependency-light foundation used by the rest of
//! the runtime modules. It provides context propagation, typed errors,
//! service metadata, IDs, and small utility helpers. Configuration loading lives in
//! `flare_im_server_runtime::config`.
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
pub mod control_plane;
pub mod error;
pub mod i18n;
pub mod id;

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
    pub use crate::base::context::{Context, ContextExt, Ctx};
    pub use crate::base::error::{ErrorBuilder, FlareError, Result};
}
