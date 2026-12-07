//! Flare 服务端进程的配置加载（规范 D21–D24，设计 `flare-im-engineering/designs/server-configuration.md`）。
//!
//! 一棵配置树，六个顶层段：`deployment`、`observability`、`registry`、`resources`（本 crate 定义）、
//! `product`（产品 kit 定义）、`services.<svc>`（服务定义）。来源由低到高：代码默认值 → 约定变量
//! （`HOSTNAME`、`OTEL_*`）→ `base.toml` → `services/*.toml` → `environments/<env>.toml` → `overrides/*.toml`
//! → `FLARE_<AREA>__<PATH>` → `--set`。表深合并，数组整体替换。
//!
//! 服务代码只经这里读配置，不直接读环境变量；密钥字段用 [`Secret`]，只接受 `env:` / `file:` 引用。
//!
//! ```ignore
//! let (args, _rest) = ConfigArgs::extract(std::env::args())?;
//! let tree = ConfigTree::load(&PRODUCT, &args)?;
//! let config = ConversationConfig::load(&tree)?;
//! if handle_config_flags(&tree) == Flow::Exit {
//!     return Ok(());
//! }
//! ```

mod args;
mod flags;
mod problem;
mod resources;
mod secret;
mod sections;
mod sources;
mod tree;

pub use args::ConfigArgs;
pub use flags::{Flow, handle_config_flags};
pub use problem::{ConfigError, Problem, Problems, collect};
pub use resources::{
    Kafka, KafkaResource, Nats, NatsResource, ObjectStorage, ObjectStorageResource, Postgres,
    PostgresResource, Redis, RedisResource, ResourceKind, ResourceRef,
};
pub use secret::Secret;
pub use sections::{
    Deployment, LoadBalance, LogFormat, Logging, Metrics, Observability, Registry, RegistryMode,
    RuntimeSections, Tier, Tracing,
};
pub use tree::{ConfigTree, Product, ServiceEntry, ServiceSection, Validate, ValidateContext};
