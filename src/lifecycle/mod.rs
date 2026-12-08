//! Service runtime and lifecycle orchestration for Flare services.
//!
//! `flare_im_server_runtime::lifecycle` manages service tasks, dependency ordering, health
//! checks, shutdown signals, plugin hooks, metrics collection, middleware, and
//! state tracking. It is transport-neutral and is used by HTTP, gRPC, MQ, and
//! custom workers.
//!
//! # 核心特性
//!
//! - Unified service startup for HTTP, gRPC, MQ consumers, and custom tasks.
//! - Graceful shutdown with multiple signal sources and dependency ordering.
//! - Service orchestration with task dependencies, health checks, and state
//!   tracking.
//! - Extensible plugin hooks, middleware chains, and custom adapters.
//!
//! # Architecture
//!
//! `flare_im_server_runtime::lifecycle` provides transport-neutral traits, configuration, and
//! orchestration primitives. Concrete adapters live in sibling crates:
//!
//! - `flare_im_server_runtime::transport` implements HTTP and gRPC adapters.
//! - `flare_im_server_runtime::messaging` implements MQ consumer adapters.
//!
//! # Example
//!
//! ```rust,no_run
//! use flare_im_server_runtime::lifecycle::{ServiceRuntime, Task, TaskResult};
//! use std::pin::Pin;
//! use std::future::Future;
//!
//! // Define a custom task.
//! struct MyTask {
//!     name: String,
//! }
//!
//! impl Task for MyTask {
//!     fn name(&self) -> &str {
//!         &self.name
//!     }
//!
//!     fn run(
//!         self: Box<Self>,
//!         shutdown_rx: tokio::sync::oneshot::Receiver<()>,
//!     ) -> Pin<Box<dyn Future<Output = TaskResult> + Send>> {
//!         Box::pin(async move {
//!             // Task logic.
//!             Ok(())
//!         })
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     // Create the runtime.
//!     let runtime = ServiceRuntime::new("my-service")
//!         .add_task(Box::new(MyTask { name: "task-1".to_string() }));
//!
//!     // Run until shutdown.
//!     runtime.run().await?;
//!     Ok(())
//! }
//! ```

// Module declarations.
pub mod config;
pub mod dependency_order;
pub mod error;
pub mod health;
pub mod metrics;
pub mod middleware;
pub mod plugin;
pub mod registry;
pub mod runtime;
pub mod signal;
pub mod state;
pub mod task;

// Re-exports
pub use config::RuntimeConfig;
pub use dependency_order::topological_sort;
pub use error::{
    HealthError, MetricsError, MiddlewareError, PluginError, RegistryError, RuntimeError,
};
pub use health::{HealthCheck, HealthCheckResult, HealthChecker};
pub use metrics::MetricsCollector;
pub use middleware::{Middleware, MiddlewareChain};
pub use plugin::{Plugin, PluginChain, PluginContext};
pub use registry::{ServiceRegistration, ServiceRegistry};
pub use runtime::{HealthFailureAction, ServiceRuntime};
pub use signal::{
    ChannelSignal, CompositeSignal, CtrlCSignal, ShutdownSignal, UnixSignal, UnixSignalKind,
};
pub use state::{RuntimeEvent, StateEvent, StateTracker, TaskSnapshot};
pub use task::{SpawnTask, Task, TaskResult, TaskState, TaskSupervisor};
