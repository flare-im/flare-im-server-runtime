//! Consul 服务发现后端

use async_trait::async_trait;
use reqwest::Client as HttpClient;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::discovery::{DiscoveryBackend, DiscoveryConfig, ServiceInstance};
use base64::Engine;
use flare_im_server_runtime_base::config::EnvPrefix;
use flare_im_server_runtime_infra::kv::{KvBackend, KvEntry, KvError};

struct DiscoverCacheEntry {
    instances: Vec<ServiceInstance>,
    fetched_at: Instant,
}

/// 进程级 Consul 句柄：共享 HTTP 连接池与发现缓存。
///
/// 每个进程在 bootstrap 里建一个，经 [`crate::discovery::DiscoveryFactory`] 注入每个 Consul 后端；
/// 各 ServiceDiscover 各开 client 会占满 Consul 的并发连接上限。
#[derive(Clone)]
pub struct ConsulAgent {
    http: Arc<HttpClient>,
    discover_cache: Arc<Mutex<HashMap<String, DiscoverCacheEntry>>>,
}

impl ConsulAgent {
    /// 过渡用：旧的 `DiscoveryFactory` 入口共用这一个实例。调用方都改为注入后删除。
    pub fn shared() -> &'static ConsulAgent {
        static SHARED: LazyLock<ConsulAgent> = LazyLock::new(ConsulAgent::new);
        &SHARED
    }

    /// 本地 Consul 必须直连：系统 / 环境 HTTP 代理会拦截 localhost，导致注册失败。
    ///
    /// reqwest 只在 TLS 后端初始化失败时建不出 client，这时进程本就无法工作，所以在启动时直接 panic。
    pub fn new() -> Self {
        let http = HttpClient::builder()
            .no_proxy()
            .pool_max_idle_per_host(32)
            .build()
            .expect("build Consul HTTP client");
        Self {
            http: Arc::new(http),
            discover_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

fn discover_cache_ttl(env: EnvPrefix) -> Duration {
    Duration::from_secs(
        env.parse::<u64>("CONSUL_DISCOVER_CACHE_TTL_SECS")
            .filter(|&v| v > 0)
            .unwrap_or(15),
    )
}

fn discover_cache_key(
    service_type: &str,
    namespace: Option<&str>,
    version: Option<&str>,
    tags: Option<&HashMap<String, String>>,
) -> String {
    let mut key = format!(
        "{}|ns={}|ver={}",
        service_type,
        namespace.unwrap_or(""),
        version.unwrap_or("")
    );
    if let Some(tag_filters) = tags {
        let mut pairs: Vec<_> = tag_filters.iter().collect();
        pairs.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in pairs {
            key.push('|');
            key.push_str(k);
            key.push('=');
            key.push_str(v);
        }
    }
    key
}

fn response_is_rate_limited(status: reqwest::StatusCode, body: &str) -> bool {
    status.as_u16() == 429
        || body.contains("too many concurrent connections")
        || body.contains("rate limit")
}

/// Consul 服务发现后端
pub struct ConsulBackend {
    http_client: Arc<HttpClient>,
    discover_cache: Arc<Mutex<HashMap<String, DiscoverCacheEntry>>>,
    consul_url: String,
    /// 调优变量前缀（`<prefix>_SERVICE_ADVERTISE_HOST`、`<prefix>_CONSUL_*`）
    env: EnvPrefix,
    /// 默认命名空间（用于 unregister 等操作）
    _default_namespace: String,
}

impl ConsulBackend {
    /// 创建新的 Consul 后端
    pub async fn new(
        config: &DiscoveryConfig,
        agent: &ConsulAgent,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let consul_url = config
            .backend_config
            .get("url")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| "http://localhost:8500".to_string());

        let default_namespace = config
            .namespace
            .as_ref()
            .and_then(|ns| ns.default.clone())
            .unwrap_or_else(|| "default".to_string());

        Ok(Self {
            http_client: agent.http.clone(),
            discover_cache: agent.discover_cache.clone(),
            consul_url,
            env: config.env,
            _default_namespace: default_namespace,
        })
    }

    /// 更新 TTL 检查状态（用于 Consul TTL 健康检查）
    ///
    /// # 参数
    /// * `check_id` - 检查 ID，格式为 "service:<instance_id>"
    /// * `status` - 状态："pass", "warn", "fail"
    pub async fn update_ttl_check(
        &self,
        check_id: &str,
        status: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{}/v1/agent/check/{}/{}", self.consul_url, status, check_id);
        self.http_client.put(&url).send().await?;
        Ok(())
    }
}

#[async_trait]
impl KvBackend for ConsulBackend {
    /// 获取键值
    async fn get(&self, key: &str) -> Result<Option<KvEntry>, KvError> {
        let url = format!("{}/v1/kv/{}", self.consul_url, key.trim_start_matches('/'));

        match self.http_client.get(&url).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    let body: Vec<serde_json::Value> = response.json().await.map_err(|e| {
                        KvError::OperationFailed(format!("Failed to parse consul response: {}", e))
                    })?;

                    if let Some(first) = body.first() {
                        // 从响应中提取Value字段并进行base64解码
                        if let Some(value_base64) = first.get("Value").and_then(|v| v.as_str()) {
                            // base64解码
                            let value_bytes = base64::engine::general_purpose::STANDARD
                                .decode(value_base64)
                                .map_err(|e| {
                                    KvError::OperationFailed(format!(
                                        "Failed to decode base64 value from consul: {}",
                                        e
                                    ))
                                })?;

                            let entry = KvEntry {
                                key: first
                                    .get("Key")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string(),
                                value: value_bytes,
                                version: first.get("Version").and_then(|v| v.as_u64()).unwrap_or(0),
                                create_revision: first
                                    .get("CreateIndex")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0),
                                mod_revision: first
                                    .get("ModifyIndex")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0),
                                lease: first.get("Lease").and_then(|v| v.as_i64()).unwrap_or(0),
                            };

                            Ok(Some(entry))
                        } else {
                            Err(KvError::KeyNotFound(key.to_string()))
                        }
                    } else {
                        Ok(None)
                    }
                } else {
                    Err(KvError::OperationFailed(format!(
                        "Failed to get key from consul, status: {}",
                        response.status()
                    )))
                }
            }
            Err(e) => Err(KvError::OperationFailed(format!(
                "Failed to get key from consul: {}",
                e
            ))),
        }
    }

    /// 获取多个键值
    async fn get_range(&self, key: &str, _range_end: &str) -> Result<Vec<KvEntry>, KvError> {
        // Consul 不直接支持范围查询，我们可以通过前缀查询来模拟
        let keys = self.prefix_keys(key).await?;
        let mut entries = Vec::new();
        for k in keys {
            let k_owned = k.clone();
            if let Some(entry) = self.get(&k_owned).await? {
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    /// 设置键值
    async fn put(&self, key: &str, value: &[u8]) -> Result<(), KvError> {
        let url = format!("{}/v1/kv/{}", self.consul_url, key.trim_start_matches('/'));
        let value_base64 = base64::engine::general_purpose::STANDARD.encode(value);

        match self.http_client.put(&url).body(value_base64).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    Ok(())
                } else {
                    Err(KvError::OperationFailed(format!(
                        "Failed to put key to consul, status: {}",
                        response.status()
                    )))
                }
            }
            Err(e) => Err(KvError::OperationFailed(format!(
                "Failed to put key to consul: {}",
                e
            ))),
        }
    }

    /// 删除键
    async fn delete(&self, key: &str) -> Result<bool, KvError> {
        let url = format!("{}/v1/kv/{}", self.consul_url, key.trim_start_matches('/'));

        match self.http_client.delete(&url).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    Ok(true)
                } else {
                    Err(KvError::OperationFailed(format!(
                        "Failed to delete key from consul, status: {}",
                        response.status()
                    )))
                }
            }
            Err(e) => Err(KvError::OperationFailed(format!(
                "Failed to delete key from consul: {}",
                e
            ))),
        }
    }

    /// 删除范围内的键
    async fn delete_range(&self, key: &str, _range_end: &str) -> Result<u64, KvError> {
        // Consul 不直接支持范围删除，我们可以通过前缀查询来模拟
        let keys = self.prefix_keys(key).await?;
        let mut count = 0u64;

        for k in keys {
            if self.delete(&k).await? {
                count += 1;
            }
        }

        Ok(count)
    }

    /// 获取键的前缀列表
    async fn prefix_keys(&self, prefix: &str) -> Result<Vec<String>, KvError> {
        let url = format!(
            "{}/v1/kv/{}?keys",
            self.consul_url,
            prefix.trim_start_matches('/')
        );

        match self.http_client.get(&url).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    let keys: Vec<String> = response.json().await.map_err(|e| {
                        KvError::OperationFailed(format!("Failed to parse consul response: {}", e))
                    })?;
                    Ok(keys)
                } else {
                    Err(KvError::OperationFailed(format!(
                        "Failed to get prefix keys from consul, status: {}",
                        response.status()
                    )))
                }
            }
            Err(e) => Err(KvError::OperationFailed(format!(
                "Failed to get prefix keys from consul: {}",
                e
            ))),
        }
    }
}

#[async_trait]
impl DiscoveryBackend for ConsulBackend {
    async fn discover(
        &self,
        service_type: &str,
        namespace: Option<&str>,
        version: Option<&str>,
        tags: Option<&HashMap<String, String>>,
    ) -> Result<Vec<ServiceInstance>, Box<dyn std::error::Error + Send + Sync>> {
        let cache_key = discover_cache_key(service_type, namespace, version, tags);
        let ttl = discover_cache_ttl(self.env);

        {
            let cache = self.discover_cache.lock().await;
            if let Some(entry) = cache.get(&cache_key)
                && entry.fetched_at.elapsed() < ttl
            {
                return Ok(entry.instances.clone());
            }
        }

        match self
            .discover_uncached(service_type, namespace, version, tags)
            .await
        {
            Ok(instances) => {
                let mut cache = self.discover_cache.lock().await;
                cache.insert(
                    cache_key,
                    DiscoverCacheEntry {
                        instances: instances.clone(),
                        fetched_at: Instant::now(),
                    },
                );
                Ok(instances)
            }
            Err(error) => {
                let cache = self.discover_cache.lock().await;
                if let Some(entry) = cache.get(&cache_key) {
                    tracing::warn!(
                        service_type = %service_type,
                        error = %error,
                        stale_age_secs = entry.fetched_at.elapsed().as_secs(),
                        "Consul discover failed; using stale cached instances"
                    );
                    return Ok(entry.instances.clone());
                }
                Err(error)
            }
        }
    }

    async fn register(
        &self,
        instance: ServiceInstance,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{}/v1/agent/service/register", self.consul_url);

        let mut tags = Vec::new();
        for (key, value) in &instance.tags {
            tags.push(format!("{}={}", key, value));
        }
        if let Some(version) = &instance.version {
            tags.push(format!("version={}", version));
        }
        if let Some(namespace) = &instance.namespace {
            tags.push(format!("namespace={}", namespace));
        }

        // 处理地址：注册进 Consul 的必须是**别人能连上的**地址，不是绑定地址。
        //
        // 绑 0.0.0.0 时以前一律登记成 127.0.0.1。单机部署没问题（大家都在同一台），
        // 但**容器里每个 127.0.0.1 都是各自的 loopback**：服务注册成功、健康检查也过，
        // 而任何跨服务调用都会 `tcp connect error`——注册表看着完全正常，
        // 排查时很难想到问题出在登记的地址上。
        //
        // 所以给一个显式的对外地址入口：容器编排里把它设成服务名（compose 网络的
        // DNS 能解析），不设时保持原行为，单机部署不受影响。
        let service_ip = instance.address.ip();
        let advertise_host = self
            .env
            .var("SERVICE_ADVERTISE_HOST")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let service_address = match advertise_host {
            Some(host) => host,
            None if service_ip.is_unspecified() => {
                // 0.0.0.0 或 :: 转换为 127.0.0.1 或 ::1
                if service_ip.is_ipv4() {
                    "127.0.0.1".to_string()
                } else {
                    "::1".to_string()
                }
            }
            None => service_ip.to_string(),
        };

        // 构建健康检查配置
        // 对于 gRPC 服务，默认使用 TTL 检查（因为可能没有 HTTP 健康检查端点）
        // 如果设置了 <prefix>_CONSUL_USE_HTTP_CHECK 环境变量，则使用 HTTP 检查
        let check_id = format!("service:{}", instance.instance_id);
        let check = if self.env.var("CONSUL_USE_HTTP_CHECK").is_ok() {
            // HTTP 健康检查模式
            serde_json::json!({
                "HTTP": format!("http://{}:{}/health", service_address, instance.address.port()),
                "Interval": "10s",
                "Timeout": "5s",
                "DeregisterCriticalServiceAfter": "90s"
            })
        } else {
            // TTL 检查模式（默认，适合 gRPC 服务）
            // TTL 检查的 check_id 格式为 "service:<service_id>"
            // 服务需要定期调用 Consul 的 TTL 更新接口来保持健康状态
            //
            // TTL 配置策略（从环境变量读取，默认 45 秒）：
            // - 快速感知：心跳 15s，TTL 30s（故障检测 < 30s，适合关键服务）
            // - 平衡模式：心跳 20s，TTL 45s（故障检测 < 45s，推荐）
            // - 宽松模式：心跳 30s，TTL 60s（故障检测 < 60s，适合非关键服务）
            //
            // TTL 应该是心跳间隔的 2-2.5 倍，确保网络抖动时不会误判
            let ttl_seconds = self.env.parse::<u64>("CONSUL_TTL_SECONDS").unwrap_or(45); // 默认 45 秒（平衡模式）

            let deregister_seconds = ttl_seconds * 2; // 注销延迟 = TTL * 2

            serde_json::json!({
                "CheckID": check_id.clone(),
                "TTL": format!("{}s", ttl_seconds),
                "DeregisterCriticalServiceAfter": format!("{}s", deregister_seconds)
            })
        };

        let payload = serde_json::json!({
            "ID": instance.instance_id,
            "Name": instance.service_type,
            "Tags": tags,
            "Meta": instance_meta(&instance),
            "Address": service_address,
            "Port": instance.address.port(),
            "Check": check
        });

        self.http_client.put(&url).json(&payload).send().await?;

        Ok(())
    }

    async fn heartbeat(
        &self,
        instance: &ServiceInstance,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Consul TTL 检查：调用专门的 TTL 更新 API
        // check_id 格式为 "service:<instance_id>"
        let check_id = format!("service:{}", instance.instance_id);
        let url = format!("{}/v1/agent/check/pass/{}", self.consul_url, check_id);

        // 使用 timeout 确保请求不会无限等待，避免阻塞心跳任务
        match tokio::time::timeout(
            tokio::time::Duration::from_secs(5),
            self.http_client.put(&url).send(),
        )
        .await
        {
            Ok(Ok(resp)) => {
                if !resp.status().is_success() {
                    return Err(
                        format!("Consul TTL update failed with status: {}", resp.status()).into(),
                    );
                }
                Ok(())
            }
            Ok(Err(e)) => Err(format!("Consul TTL update request failed: {}", e).into()),
            Err(_) => Err("Consul TTL update timeout (5s)".into()),
        }
    }

    async fn unregister(
        &self,
        instance_id: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{}/v1/agent/service/deregister/{}",
            self.consul_url, instance_id
        );
        self.http_client.put(&url).send().await?;
        Ok(())
    }

    async fn watch(
        &self,
        service_type: &str,
    ) -> Result<
        tokio::sync::mpsc::Receiver<ServiceInstance>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        // Consul watch 实现
        let (_tx, rx) = tokio::sync::mpsc::channel(100);
        let http_client = self.http_client.clone();
        let consul_url = self.consul_url.clone();
        let service_type = service_type.to_string();

        tokio::spawn(async move {
            let mut index = 0u64;
            loop {
                let url = format!("{}/v1/health/service/{}", consul_url, service_type);
                let resp = http_client
                    .get(&url)
                    .query(&[
                        ("passing", "true"),
                        ("index", &index.to_string()),
                        ("wait", "10s"),
                    ])
                    .send()
                    .await;

                if let Ok(resp) = resp {
                    if let Some(new_index) = resp
                        .headers()
                        .get("X-Consul-Index")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        index = new_index;
                    }

                    // 解析响应并发送实例
                    if let Ok(services) = resp.json::<Vec<serde_json::Value>>().await {
                        // 解析并发送实例（简化实现）
                        // 实际应该调用 discover 方法并发送实例
                        let _ = services; // 暂时忽略，避免未使用变量警告
                    }
                }
            }
        });

        Ok(rx)
    }
}

/// `<prefix>_CONSUL_PASSING_ONLY`：发现时是否只要健康检查通过的实例。默认只要通过的——否则健康检查已经
/// 失败、但还没到 `DeregisterCriticalServiceAfter` 的实例（宕机的网关最长要等 TTL × 2）仍会被选中，
/// 调用方一直往死实例上连。显式设 `false`/`0`/`no`/`off` 才返回全部实例（排查用）。
fn passing_only_from(value: Option<&str>) -> bool {
    !matches!(
        value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("false" | "0" | "no" | "off")
    )
}

/// 注册时随实例写进 Consul `Meta` 的元数据：region / zone 是一等字段（不只是标签），
/// 发现方按可用区挑实例、运维在 Consul 里查看都读它。
fn instance_meta(instance: &ServiceInstance) -> serde_json::Map<String, serde_json::Value> {
    let mut meta = serde_json::Map::new();
    let fields = [
        ("region", instance.metadata.region.as_deref()),
        ("zone", instance.metadata.zone.as_deref()),
    ];
    for (key, value) in fields {
        if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
            meta.insert(
                key.to_string(),
                serde_json::Value::String(value.to_string()),
            );
        }
    }
    meta
}

/// 发现结果里的 region / zone：优先 `Meta`，其次同名标签（老版本只写标签）。
fn apply_location_metadata(instance: &mut ServiceInstance, service: &serde_json::Value) {
    let meta = service.get("Meta");
    let pick = |key: &str, tags: &HashMap<String, String>| {
        meta.and_then(|meta| meta.get(key))
            .and_then(|value| value.as_str())
            .map(str::to_string)
            .or_else(|| tags.get(key).cloned())
            .filter(|value| !value.is_empty())
    };
    let region = pick("region", &instance.tags);
    let zone = pick("zone", &instance.tags);
    instance.metadata.region = region;
    instance.metadata.zone = zone;
}

impl ConsulBackend {
    /// 向 Consul 要这个服务的健康条目（可只要通过检查的），限流时报错。
    async fn fetch_health_entries(
        &self,
        service_type: &str,
        tags: Option<&HashMap<String, String>>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let passing_only = passing_only_from(self.env.var("CONSUL_PASSING_ONLY").ok().as_deref());

        let url = format!("{}/v1/health/service/{}", self.consul_url, service_type);
        let mut query_params = vec![];
        if passing_only {
            query_params.push(("passing", "true"));
        }

        let resp = self
            .http_client
            .get(&url)
            .query(&query_params)
            .send()
            .await?;

        let status = resp.status();
        let resp_text = resp
            .text()
            .await
            .map_err(|e| format!("Failed to read response body: {}", e))?;

        if response_is_rate_limited(status, &resp_text) {
            return Err(format!(
                "Consul rate limited (status={}): {}",
                status,
                resp_text.chars().take(120).collect::<String>()
            )
            .into());
        }

        tracing::trace!(
            service_type = %service_type,
            url = %url,
            status = %status,
            response_len = resp_text.len(),
            tag_filters = ?tags,
            "Consul service discovery response"
        );

        let services: Vec<serde_json::Value> = serde_json::from_str(&resp_text).map_err(|e| {
            tracing::error!(
                service_type = %service_type,
                error = %e,
                response_preview = %resp_text.chars().take(500).collect::<String>(),
                "Failed to parse Consul response as JSON"
            );
            format!(
                "error decoding response body: {} (response preview: {})",
                e,
                resp_text.chars().take(200).collect::<String>()
            )
        })?;
        Ok(services)
    }

    async fn discover_uncached(
        &self,
        service_type: &str,
        namespace: Option<&str>,
        version: Option<&str>,
        tags: Option<&HashMap<String, String>>,
    ) -> Result<Vec<ServiceInstance>, Box<dyn std::error::Error + Send + Sync>> {
        let services = self.fetch_health_entries(service_type, tags).await?;

        let total_services_count = services.len();
        tracing::trace!(
            service_type = %service_type,
            services_count = total_services_count,
            "Parsed Consul services"
        );

        let mut instances = Vec::new();
        for svc in services {
            let Some(instance) = instance_from_health_entry(service_type, &svc).await? else {
                continue;
            };

            if let Some(ns) = namespace
                && !instance.matches_namespace(Some(ns))
            {
                continue;
            }

            if let Some(ver) = version
                && !instance.matches_version(Some(ver))
            {
                continue;
            }

            if let Some(tag_filters) = tags
                && !instance.matches_tags(tag_filters)
            {
                continue;
            }

            instances.push(instance);
        }

        tracing::debug!(
            service_type = %service_type,
            total_found = total_services_count,
            filtered_count = instances.len(),
            tag_filters = ?tags,
            "Consul service discovery completed"
        );

        Ok(instances)
    }
}

/// 一条 Consul 健康条目转成服务实例；地址既不是 IP 也解析不了时跳过（返回 `None`）。
async fn instance_from_health_entry(
    service_type: &str,
    svc: &serde_json::Value,
) -> Result<Option<ServiceInstance>, Box<dyn std::error::Error + Send + Sync>> {
    let service = svc.get("Service").ok_or("Invalid service format")?;
    let address = service
        .get("Address")
        .and_then(|v| v.as_str())
        .ok_or("Missing address")?;
    let port = service
        .get("Port")
        .and_then(|v| v.as_u64())
        .ok_or("Missing port")?;

    // 注册进 Consul 的地址**可能是主机名**（容器编排里就是服务名），
    // 而 `SocketAddr::parse` 只认 IP 字面量。以前直接 parse，遇到主机名会
    // 整个发现调用失败（`?` 会中断整批实例），调用方于是退到静态兜底 ——
    // 表现是「服务明明注册着，却发现不到」。
    //
    // 所以先按 IP 解析，失败再走一次 DNS。IP 字面量的路径一字不变。
    let endpoint = format!("{}:{}", address, port);
    let socket_addr = match endpoint.parse::<SocketAddr>() {
        Ok(addr) => addr,
        Err(_) => match tokio::net::lookup_host(&endpoint).await {
            Ok(mut addrs) => addrs
                .next()
                .ok_or_else(|| format!("Invalid address: {endpoint} resolved to nothing"))?,
            Err(e) => {
                // 单个实例解析不了不该拖垮整批：跳过它，其余照常返回。
                tracing::warn!(
                    service_type = %service_type,
                    endpoint = %endpoint,
                    error = %e,
                    "skip instance: address is neither an IP nor resolvable"
                );
                return Ok(None);
            }
        },
    };

    let default_id = format!("{}-{}", service_type, address);
    let instance_id = service
        .get("ID")
        .and_then(|v| v.as_str())
        .unwrap_or(&default_id);

    let mut instance = ServiceInstance::new(service_type, instance_id, socket_addr);

    if let Some(tags_array) = service.get("Tags").and_then(|v| v.as_array()) {
        for tag in tags_array {
            if let Some(tag_str) = tag.as_str() {
                if let Some((key, value)) = tag_str.split_once('=') {
                    instance = instance.with_tag(key, value);
                } else {
                    instance = instance.with_tag(tag_str, "true");
                }
            }
        }
    }
    apply_location_metadata(&mut instance, service);

    let instance_tags: Vec<String> = instance
        .tags
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();
    tracing::trace!(
        service_type = %service_type,
        instance_id = %instance.instance_id,
        address = %instance.address,
        tags = ?instance_tags,
        "Found service instance from Consul"
    );
    Ok(Some(instance))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 默认只要健康检查通过的实例；只有显式关掉才返回全部。
    #[test]
    fn passing_only_is_the_default_and_can_be_disabled_explicitly() {
        assert!(passing_only_from(None));
        for enabled in ["true", "1", "TRUE", "", "yes", "unexpected"] {
            assert!(passing_only_from(Some(enabled)), "{enabled:?}");
        }
        for disabled in ["false", "0", "no", "off", " False "] {
            assert!(!passing_only_from(Some(disabled)), "{disabled:?}");
        }
    }

    /// region / zone 随注册写进 Meta，发现时读回实例元数据（老实例只有标签时读标签）。
    #[test]
    fn region_and_zone_round_trip_through_consul_meta() {
        let mut instance = ServiceInstance::new(
            "access-gateway",
            "gateway-a",
            "127.0.0.1:60052".parse().unwrap(),
        );
        instance.metadata.region = Some("cn-north".into());
        instance.metadata.zone = Some("az-1".into());
        let meta = instance_meta(&instance);
        assert_eq!(
            meta.get("region").and_then(|v| v.as_str()),
            Some("cn-north")
        );
        assert_eq!(meta.get("zone").and_then(|v| v.as_str()), Some("az-1"));

        let service = serde_json::json!({ "Meta": meta });
        let mut discovered = ServiceInstance::new(
            "access-gateway",
            "gateway-a",
            "127.0.0.1:60052".parse().unwrap(),
        );
        apply_location_metadata(&mut discovered, &service);
        assert_eq!(discovered.metadata.region.as_deref(), Some("cn-north"));
        assert_eq!(discovered.metadata.zone.as_deref(), Some("az-1"));

        let legacy = serde_json::json!({});
        let mut tagged = ServiceInstance::new(
            "access-gateway",
            "gateway-b",
            "127.0.0.1:60052".parse().unwrap(),
        )
        .with_tag("zone", "az-2");
        apply_location_metadata(&mut tagged, &legacy);
        assert_eq!(tagged.metadata.zone.as_deref(), Some("az-2"));
        assert_eq!(tagged.metadata.region, None);

        // 未配置 region / zone 的实例不写 Meta 字段。
        let bare = ServiceInstance::new(
            "access-gateway",
            "gateway-c",
            "127.0.0.1:60052".parse().unwrap(),
        );
        assert!(instance_meta(&bare).is_empty());
    }
}
