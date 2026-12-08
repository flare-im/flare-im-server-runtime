//! Aggregated server-side infrastructure toolkit for Flare services.
//!
//! `flare-im-server-runtime` re-exports the lower-level server infrastructure crates
//! under one dependency for application services that want a compact import
//! surface. It covers runtime lifecycle, context propagation, typed errors,
//! HTTP/gRPC helpers, service discovery, event buses, message queues,
//! authentication, KV abstractions, and telemetry setup.
//!
//! # Modules
//!
//! - [`base`] provides context, errors, IDs, and shared service types.
//! - [`config`] loads the layered configuration tree (D21).
//! - [`lifecycle`] provides service lifecycle, task orchestration, health checks,
//!   shutdown signals, and state tracking.
//! - [`infra`] provides KV, authentication, metrics, and telemetry helpers.
//! - [`transport`] provides HTTP, gRPC, service discovery, and transport middleware.
//! - [`messaging`] provides event-bus, topic-bus, NATS, and Kafka primitives.
//! - `gateway` (feature `gateway`) provides descriptor-driven HTTP gateways and
//!   signed gRPC admission.
//!
//! The root also re-exports the items most services use, such as [`FlareError`],
//! [`Context`] and [`ServiceRuntime`].
//!
//! # Feature Flags
//!
//! Enable only the integration surfaces you need:
//!
//! - `http`: HTTP response and middleware helpers.
//! - `grpc`: tonic context, client, interceptor, and middleware helpers.
//! - `discovery`: service discovery and service clients.
//! - `nats` / `kafka`: MQ integrations.
//! - `kv`, `auth`, `telemetry`: infrastructure adapters.
//! - `proto`: optional bridge to `flare-im-core-protocol` structured payloads.
//! - `full`: all public capabilities.

pub mod base;
pub mod config;
#[cfg(feature = "gateway")]
pub mod gateway;
pub mod infra;
pub mod lifecycle;
pub mod messaging;
pub mod transport;

// Common module re-exports.
pub use base::context;
pub use base::error;

pub use base::context_mapping;

// Error types and macros.
pub use base::error::{ErrorCode, FlareError};


// Context type.
pub use base::context::Context;

// gRPC request context extraction.
#[cfg(feature = "grpc")]
pub use transport::grpc::metadata_context::{
    extract_ctx_from_request_opt, require_ctx_from_request,
};

// gRPC client helpers.
#[cfg(feature = "grpc")]
pub use transport::grpc::client::{
    ClientContextConfig, ClientContextInterceptor, SignedContextInterceptor,
    context_interceptor_with_app, context_interceptor_with_app_and_user,
    default_context_interceptor, forward_signed_context, request_with_context,
    set_context_metadata, set_signed_context_token,
};

// gRPC middleware helpers.
#[cfg(feature = "grpc")]
pub use transport::grpc::middleware::{
    ContextLayer, ContextService, SignedContextLayer, SignedContextService, SignedIdentityLayer,
    SignedIdentityService, VerifiedContext, extract_actor_id, extract_app_id, extract_context,
    extract_request_id, extract_user_id, get_context, require_actor_id, require_app_id,
    require_request_id, require_staff_permission, require_staff_permission_any, require_user_id,
    staff_claims,
};

// Transport modules.
#[cfg(feature = "http")]
pub use transport::http;

#[cfg(feature = "grpc")]
pub use transport::grpc;

#[cfg(feature = "discovery")]
pub use transport::discovery;

// Service discovery types.
#[cfg(feature = "discovery")]
pub use transport::discovery::{
    DiscoveryFactory, LoadBalanceStrategy, ServiceDiscover,
};

// Messaging layer.
pub use messaging::eventbus;
pub use messaging::mq;

// NATS JetStream support.
#[cfg(feature = "nats")]
pub use messaging::mq::nats;

// Common event-bus types.
pub use messaging::eventbus::{
    DEFAULT_TOPIC_BROADCAST_CAPACITY, EVENT_ENVELOPE_CONTENT_TYPE, EventBus, EventEnvelope,
    EventSubscriber, HEADER_CONTENT_TYPE, InMemoryEventBus, InMemoryTopicEventBus, MqEventHandler,
    MqTopicEventBus, TopicBroadcast, TopicEventBus, register_event_handler, run_event_consumer,
};

// Infrastructure modules.
pub use infra::auth;
pub use infra::kv;
#[cfg(feature = "postgres")]
pub use infra::storage;
pub use infra::telemetry;

// Authentication types.
pub use infra::auth::{
    AuthError, AuthenticatedPrincipal, CompositeTokenValidator, KeySet, SignedActorType,
    SignedContextClaims, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
    TokenClaims, TokenService, TokenValidationRequest, TokenValidator, TrustedIssuer,
};

// KV storage types.
pub use infra::kv::{KvBackend, KvStore};

// Common telemetry types.
pub use infra::telemetry::{
    LogFormat, LoggingSubscriberOptions, OtlpTracingOptions, UnknownLogFormat, init_fmt_subscriber,
    init_tracing_subscriber, shutdown_tracing,
};

// Runtime types.
pub use lifecycle::ServiceRuntime;
pub use lifecycle::config as runtime_config;
pub use lifecycle::task;

// Runtime module.
pub use lifecycle as runtime;

// Service discovery client.
#[cfg(feature = "discovery")]
pub use transport::discovery::ServiceClient;

// Middleware module.
#[cfg(all(feature = "http", not(feature = "grpc")))]
pub use transport::http::middleware;

#[cfg(all(feature = "grpc", not(feature = "http")))]
pub mod middleware {
    pub use crate::transport::grpc::middleware::{
        ContextLayer, ContextService, SignedContextLayer, SignedContextService,
        SignedIdentityLayer, SignedIdentityService, VerifiedContext, extract_actor_id,
        extract_app_id, extract_context, extract_request_id, extract_user_id, get_context,
        require_actor_id, require_app_id, require_request_id, require_user_id,
    };
}

#[cfg(all(feature = "http", feature = "grpc"))]
pub mod middleware {
    // HTTP middleware.
    pub use crate::transport::http::middleware::*;
    // gRPC middleware.
    pub use crate::transport::grpc::middleware::{
        ContextLayer, ContextService, SignedContextLayer, SignedContextService,
        SignedIdentityLayer, SignedIdentityService, VerifiedContext, extract_actor_id,
        extract_app_id, extract_context, extract_request_id, extract_user_id, get_context,
        require_actor_id, require_app_id, require_request_id, require_user_id,
    };
}

// gRPC client module.
#[cfg(feature = "grpc")]
pub mod client {
    pub use crate::transport::grpc::client::{
        ClientContextConfig, ClientContextInterceptor, SignedContextInterceptor,
        context_interceptor_with_app, context_interceptor_with_app_and_user,
        default_context_interceptor, forward_signed_context, request_with_context,
        set_context_metadata, set_signed_context_token,
    };
}

// Discovery client module.
#[cfg(feature = "discovery")]
pub mod discovery_client {
    pub use crate::transport::discovery::ServiceClient;
}
