//! 统一服务发现与负载均衡模块
//!
//! 提供统一的服务发现抽象，支持多种后端（etcd、consul、DNS、Service Mesh），
//! 完全兼容 tower 生态系统，支持命名空间、版本控制和自定义标签。

pub mod backend;
pub mod balance;
pub mod config;
pub mod discover;
pub mod examples;
pub mod factory;
pub mod instance;

pub use backend::DiscoveryBackend;
pub use backend::consul::ConsulAgent;
pub use balance::BalancedChannel;
pub use config::{
    BackendType, DiscoveryConfig, HealthCheckConfig, LoadBalanceStrategy, NamespaceConfig,
    TagFilter, VersionConfig, discovery_refresh_interval_secs,
};
pub use discover::{ChannelService, ServiceClient, ServiceDiscover, ServiceDiscoverUpdater};
pub use factory::{DiscoveryFactory, ServiceRegistry};
pub use flare_im_server_runtime_base::config::EnvPrefix;
pub use instance::{InstanceMetadata, ServiceInstance};
