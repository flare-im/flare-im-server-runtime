//! Infrastructure adapters for Flare server applications.
//!
//! `flare_im_server_runtime::infra` collects reusable infrastructure helpers that are shared
//! across services: token validation, authenticated principals, KV storage
//! traits, metrics, and tracing subscriber setup.

pub mod auth;
pub mod kv;
pub mod metrics;
pub mod ops;
#[cfg(feature = "postgres")]
pub mod storage;
pub mod telemetry;

// KV re-exports.
pub use kv::{KvBackend, KvEntry, KvError, KvStore};

// Auth re-exports.
pub use auth::{
    AuthError, AuthenticatedPrincipal, CompositeTokenValidator, TokenClaims, TokenService,
    TokenValidationRequest, TokenValidator, TrustedIssuer,
};

// Telemetry re-exports.
pub use telemetry::{
    LogFormat, LoggingSubscriberOptions, UnknownLogFormat, init_fmt_subscriber, shutdown_tracing,
};
