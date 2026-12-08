use std::collections::BTreeMap;
use std::net::SocketAddr;

use serde::Deserialize;
use url::Url;

/// 档位：决定 `Validate` 的严格程度，与环境名无关（多个生产环境共用 `production`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    #[default]
    Development,
    Staging,
    Production,
}

/// `deployment`：这个部署实例是谁、在哪。`environment` 只来自 `--env` / `FLARE_<AREA>_ENV`。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub environment: String,
    #[serde(default)]
    pub tier: Tier,
    #[serde(default)]
    pub region: Option<String>,
    /// 默认取 `HOSTNAME`。
    #[serde(default)]
    pub instance_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Logging {
    /// `tracing` 的过滤表达式，如 `info` 或 `info,sqlx=warn`。
    #[serde(default = "default_level")]
    pub level: String,
    #[serde(default)]
    pub format: LogFormat,
}

impl Default for Logging {
    fn default() -> Self {
        Self {
            level: default_level(),
            format: LogFormat::default(),
        }
    }
}

fn default_level() -> String {
    "info".into()
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metrics {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tracing {
    /// 默认取 `OTEL_EXPORTER_OTLP_ENDPOINT`。
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    /// 默认取 `OTEL_SERVICE_NAME`。
    #[serde(default)]
    pub service_name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observability {
    #[serde(default)]
    pub logging: Logging,
    #[serde(default)]
    pub metrics: Metrics,
    #[serde(default)]
    pub tracing: Tracing,
    /// 运维只读接口的令牌（32 字节小写十六进制）；不设则不开这个接口。
    #[serde(default)]
    pub ops_read_token: Option<crate::config::Secret>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegistryMode {
    Consul,
    Etcd,
    /// 默认：零配置能在本机起来；生产档位不允许（`ConfigTree` 校验）。
    #[default]
    Static,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadBalance {
    #[default]
    ConsistentHash,
    RoundRobin,
    Random,
    LeastConnections,
}

/// `registry`：服务发现。`static` 时用地址簿 `[registry.static.<product>] <svc> = "url"`。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registry {
    #[serde(default)]
    pub mode: RegistryMode,
    #[serde(default)]
    pub endpoints: Vec<String>,
    #[serde(default = "default_namespace")]
    pub namespace: String,
    #[serde(default = "default_ttl")]
    pub ttl_secs: u64,
    #[serde(default)]
    pub load_balance: LoadBalance,
    /// 发现结果的本地缓存时长。
    #[serde(default = "default_discover_cache_ttl")]
    pub discover_cache_ttl_secs: u64,
    /// 实例列表的刷新间隔，至少 5 秒。
    #[serde(default = "default_refresh_interval")]
    pub refresh_interval_secs: u64,
    /// 只发现健康检查通过的实例。
    #[serde(default = "default_true")]
    pub passing_only: bool,
    /// consul 用 HTTP `/health` 检查代替 TTL 心跳。
    #[serde(default)]
    pub http_check: bool,
    /// 注册进注册中心的对外地址（容器里设成服务名）；不设用监听地址，`0.0.0.0` 换成环回。
    #[serde(default)]
    pub advertise_host: Option<String>,
    #[serde(default, rename = "static")]
    pub static_addresses: BTreeMap<String, BTreeMap<String, Url>>,
}

fn default_namespace() -> String {
    "flare".into()
}

fn default_ttl() -> u64 {
    30
}

fn default_discover_cache_ttl() -> u64 {
    15
}

fn default_refresh_interval() -> u64 {
    60
}

fn default_true() -> bool {
    true
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            mode: RegistryMode::default(),
            endpoints: Vec::new(),
            namespace: default_namespace(),
            ttl_secs: default_ttl(),
            load_balance: LoadBalance::default(),
            discover_cache_ttl_secs: default_discover_cache_ttl(),
            refresh_interval_secs: default_refresh_interval(),
            passing_only: true,
            http_check: false,
            advertise_host: None,
            static_addresses: BTreeMap::new(),
        }
    }
}

impl Registry {
    /// 心跳间隔：TTL 的三分之一，至少 1 秒。
    pub fn heartbeat_secs(&self) -> u64 {
        (self.ttl_secs / 3).max(1)
    }

    /// 静态地址簿里 `<product>.<svc>` 的地址。
    pub fn static_address(&self, product: &str, service: &str) -> Option<&Url> {
        self.static_addresses.get(product)?.get(service)
    }
}

/// 运行时定义的三个共享段（资源按引用取，见 `ConfigTree::resource`）。
#[derive(Debug, Clone)]
pub struct RuntimeSections {
    pub deployment: Deployment,
    pub observability: Observability,
    pub registry: Registry,
}
