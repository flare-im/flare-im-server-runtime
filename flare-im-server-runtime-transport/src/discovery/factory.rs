//! 服务发现工厂
//!
//! 提供快速构建方法，包含服务注册和发现，使用最优默认配置

use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tracing::{error, info, warn};

use flare_im_server_runtime_base::config::EnvPrefix;

use crate::discovery::backend::consul::{ConsulAgent, ConsulBackend};
use crate::discovery::backend::dns::DnsBackend;
use crate::discovery::backend::etcd::EtcdBackend;
use crate::discovery::backend::mesh::MeshBackend;
use crate::discovery::{
    BackendType, DiscoveryBackend, DiscoveryConfig, HealthCheckConfig, LoadBalanceStrategy,
    ServiceDiscover, ServiceDiscoverUpdater, ServiceInstance, discovery_refresh_interval_secs,
};

/// 服务发现工厂
pub struct DiscoveryFactory;

impl DiscoveryFactory {
    /// 旧入口：用进程共享的 [`ConsulAgent::shared`]。调用方迁到 `*_with_consul` 后删除。
    pub async fn create_backend(
        config: &DiscoveryConfig,
    ) -> Result<Arc<dyn DiscoveryBackend>, Box<dyn std::error::Error + Send + Sync>> {
        Self::create_backend_with_consul(ConsulAgent::shared(), config).await
    }

    /// 旧入口，见 [`Self::create_backend`]。
    pub async fn create_discover(
        config: DiscoveryConfig,
    ) -> Result<(ServiceDiscover, ServiceDiscoverUpdater), Box<dyn std::error::Error + Send + Sync>>
    {
        Self::create_discover_with_consul(ConsulAgent::shared(), config).await
    }

    /// 旧入口，见 [`Self::create_backend`]。
    pub async fn create_with_defaults(
        env: EnvPrefix,
        backend_type: BackendType,
        backend_endpoints: Vec<String>,
        service_type: String,
    ) -> Result<(ServiceDiscover, ServiceDiscoverUpdater), Box<dyn std::error::Error + Send + Sync>>
    {
        Self::create_with_defaults_with_consul(
            ConsulAgent::shared(),
            env,
            backend_type,
            backend_endpoints,
            service_type,
        )
        .await
    }

    /// 旧入口，见 [`Self::create_backend`]。
    pub async fn register_and_discover(
        env: EnvPrefix,
        backend_type: BackendType,
        backend_endpoints: Vec<String>,
        service_type: String,
        instance: ServiceInstance,
    ) -> Result<
        (ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        Self::register_and_discover_with_consul(
            ConsulAgent::shared(),
            env,
            backend_type,
            backend_endpoints,
            service_type,
            instance,
        )
        .await
    }

    /// 从配置创建服务发现后端
    pub async fn create_backend_with_consul(
        consul: &ConsulAgent,
        config: &DiscoveryConfig,
    ) -> Result<Arc<dyn DiscoveryBackend>, Box<dyn std::error::Error + Send + Sync>> {
        match config.backend {
            BackendType::Etcd => {
                let backend = EtcdBackend::new(config).await?;
                Ok(Arc::new(backend))
            }
            BackendType::Consul => {
                let backend = ConsulBackend::new(config, consul).await?;
                Ok(Arc::new(backend))
            }
            BackendType::Dns => {
                let backend = DnsBackend::new(config).await?;
                Ok(Arc::new(backend))
            }
            BackendType::Mesh => {
                let backend = MeshBackend::new(config).await?;
                Ok(Arc::new(backend))
            }
        }
    }

    /// 从配置创建 ServiceDiscover（带自动刷新）
    pub async fn create_discover_with_consul(
        consul: &ConsulAgent,
        config: DiscoveryConfig,
    ) -> Result<(ServiceDiscover, ServiceDiscoverUpdater), Box<dyn std::error::Error + Send + Sync>>
    {
        let backend = Self::create_backend_with_consul(consul, &config).await?;
        ServiceDiscover::from_backend(backend, config).await
    }

    /// 使用最优默认配置创建服务发现
    ///
    /// # 参数
    /// * `consul` - 进程级 Consul 句柄（非 Consul 后端不用）
    /// * `env` - 调优变量的前缀（Core 传 `FLARE_CORE`，IM 传 `FLARE_IM`）
    /// * `backend_type` - 后端类型
    /// * `backend_endpoints` - 后端地址列表（如 etcd endpoints）
    /// * `service_type` - 要发现的服务类型
    ///
    /// # 默认配置（可通过环境变量调整）
    /// - 心跳间隔：20 秒（可通过 `<prefix>_SERVICE_HEARTBEAT_INTERVAL` 调整）
    /// - TTL：45 秒（Consul，可通过 `<prefix>_CONSUL_TTL_SECONDS` 调整）或 60 秒（etcd，可通过 `<prefix>_ETCD_TTL_SECONDS` 调整）
    /// - 刷新间隔：30 秒
    /// - 健康检查：启用，间隔 10 秒，超时 5 秒
    /// - 负载均衡：P2C（Power of Two Choices）
    /// - 失败阈值：3 次
    /// - 成功阈值：2 次
    ///
    /// # 心跳配置建议
    /// - **快速感知**：`<prefix>_SERVICE_HEARTBEAT_INTERVAL=15 <prefix>_CONSUL_TTL_SECONDS=30` → 故障检测 < 30s
    /// - **平衡模式**（推荐）：`<prefix>_SERVICE_HEARTBEAT_INTERVAL=20 <prefix>_CONSUL_TTL_SECONDS=45` → 故障检测 < 45s
    /// - **宽松模式**：`<prefix>_SERVICE_HEARTBEAT_INTERVAL=30 <prefix>_CONSUL_TTL_SECONDS=60` → 故障检测 < 60s
    pub async fn create_with_defaults_with_consul(
        consul: &ConsulAgent,
        env: EnvPrefix,
        backend_type: BackendType,
        backend_endpoints: Vec<String>,
        service_type: String,
    ) -> Result<(ServiceDiscover, ServiceDiscoverUpdater), Box<dyn std::error::Error + Send + Sync>>
    {
        let mut backend_config = HashMap::new();

        match backend_type {
            BackendType::Etcd => {
                backend_config.insert("endpoints".to_string(), json!(backend_endpoints));
                backend_config.insert("service_type".to_string(), json!(service_type));
                // etcd TTL 可通过环境变量调整，默认 60 秒（心跳间隔 20 秒的 3 倍）
                let etcd_ttl = env.parse::<u64>("ETCD_TTL_SECONDS").unwrap_or(60); // 默认 60 秒
                backend_config.insert("ttl".to_string(), json!(etcd_ttl));
            }
            BackendType::Consul => {
                backend_config.insert(
                    "url".to_string(),
                    json!(
                        backend_endpoints
                            .first()
                            .unwrap_or(&"http://localhost:8500".to_string())
                    ),
                );
                backend_config.insert("service_type".to_string(), json!(service_type));
            }
            BackendType::Dns => {
                backend_config.insert("domain".to_string(), json!("local"));
                backend_config.insert("service_type".to_string(), json!(service_type));
            }
            BackendType::Mesh => {
                backend_config.insert(
                    "xds_server".to_string(),
                    json!(
                        backend_endpoints
                            .first()
                            .unwrap_or(&"http://localhost:8080".to_string())
                    ),
                );
                backend_config.insert("service_type".to_string(), json!(service_type));
            }
        }

        let config = DiscoveryConfig {
            env,
            backend: backend_type,
            backend_config,
            namespace: None,
            version: None,
            tag_filters: vec![],
            load_balance: LoadBalanceStrategy::ConsistentHash, // 默认一致性哈希，适合大多数场景
            health_check: Some(HealthCheckConfig {
                interval: 10,         // 健康检查间隔：10 秒（心跳间隔的 1/3）
                timeout: 5,           // 超时：5 秒
                failure_threshold: 3, // 连续失败 3 次后标记为不健康
                success_threshold: 2, // 连续成功 2 次后标记为健康
                path: Some("/health".to_string()),
            }),
            refresh_interval: Some(discovery_refresh_interval_secs(env)),
        };

        Self::create_discover_with_consul(consul, config).await
    }

    /// 快速构建：服务注册 + 发现（推荐用于生产环境）
    ///
    /// 同时提供服务注册和发现功能，自动处理心跳续期和生命周期管理
    ///
    /// # 参数
    /// * `consul` - 进程级 Consul 句柄（非 Consul 后端不用）
    /// * `env` - 调优变量的前缀（Core 传 `FLARE_CORE`，IM 传 `FLARE_IM`）
    /// * `backend_type` - 后端类型
    /// * `backend_endpoints` - 后端地址列表
    /// * `service_type` - 服务类型
    /// * `instance` - 要注册的服务实例
    ///
    /// # 返回
    /// * `ServiceRegistry` - 服务注册器（自动处理心跳和注销）
    /// * `ServiceDiscover` - 服务发现器
    /// * `ServiceDiscoverUpdater` - 服务发现更新器
    ///
    /// # 默认配置（可通过环境变量调整）
    /// - 心跳间隔：20 秒（平衡检测速度和开销，可通过 `<prefix>_SERVICE_HEARTBEAT_INTERVAL` 环境变量调整）
    /// - TTL：45 秒（心跳间隔的 2.25 倍，可通过 `<prefix>_CONSUL_TTL_SECONDS` 环境变量调整）
    /// - 刷新间隔：30 秒（与服务发现同步）
    /// - 健康检查：启用，间隔 10 秒
    ///
    /// # 心跳配置建议
    /// - **快速感知**（关键服务）：心跳 15s，TTL 30s → 故障检测 < 30s
    /// - **平衡模式**（推荐）：心跳 20s，TTL 45s → 故障检测 < 45s
    /// - **宽松模式**（非关键服务）：心跳 30s，TTL 60s → 故障检测 < 60s
    pub async fn register_and_discover_with_consul(
        consul: &ConsulAgent,
        env: EnvPrefix,
        backend_type: BackendType,
        backend_endpoints: Vec<String>,
        service_type: String,
        instance: ServiceInstance,
    ) -> Result<
        (ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        // 创建后端
        let mut backend_config = HashMap::new();
        match backend_type {
            BackendType::Etcd => {
                backend_config.insert("endpoints".to_string(), json!(backend_endpoints));
                backend_config.insert("service_type".to_string(), json!(service_type.clone()));
                backend_config.insert("ttl".to_string(), json!(90)); // TTL = 心跳间隔 * 3
            }
            BackendType::Consul => {
                backend_config.insert(
                    "url".to_string(),
                    json!(
                        backend_endpoints
                            .first()
                            .unwrap_or(&"http://localhost:8500".to_string())
                    ),
                );
                backend_config.insert("service_type".to_string(), json!(service_type.clone()));
            }
            _ => {
                return Err("DNS 和 Mesh 后端不支持服务注册".into());
            }
        }

        let config = DiscoveryConfig {
            env,
            backend: backend_type,
            backend_config,
            namespace: None,
            version: None,
            tag_filters: vec![],
            load_balance: LoadBalanceStrategy::ConsistentHash,
            health_check: Some(HealthCheckConfig {
                interval: 10,
                timeout: 5,
                failure_threshold: 3,
                success_threshold: 2,
                path: Some("/health".to_string()),
            }),
            refresh_interval: Some(discovery_refresh_interval_secs(env)),
        };

        let backend = Self::create_backend_with_consul(consul, &config).await?;

        // 注册服务实例
        backend.register(instance.clone()).await?;
        info!(
            service_type = %service_type,
            instance_id = %instance.instance_id,
            address = %instance.address,
            "✅ Service registered"
        );

        // 创建服务发现器
        let (discover, updater) =
            ServiceDiscover::from_backend(backend.clone(), config.clone()).await?;

        // 创建服务注册器（自动处理心跳和注销）
        // 心跳机制通过 DiscoveryBackend::heartbeat() 统一处理，各后端自行实现
        // 心跳间隔可通过环境变量调整，默认 20 秒（平衡检测速度和开销）
        let heartbeat_interval = env.parse::<u64>("SERVICE_HEARTBEAT_INTERVAL").unwrap_or(20); // 默认 20 秒（平衡模式）

        let registry = ServiceRegistry::new(backend, instance, heartbeat_interval);

        Ok((registry, discover, updater))
    }
}

/// 服务注册器
///
/// 自动处理服务注册、心跳续期和注销
/// 从架构角度考虑：
/// - 心跳间隔：30 秒（最优：平衡网络开销和故障检测速度）
/// - TTL：心跳间隔的 2-3 倍（60-90 秒），确保网络抖动时不会误判
/// - 优雅关闭：自动注销服务实例
/// - 统一接口：通过 `DiscoveryBackend::heartbeat()` 方法统一处理心跳，各后端自行实现
pub struct ServiceRegistry {
    backend: Arc<dyn DiscoveryBackend>,
    instance: ServiceInstance,
    #[allow(dead_code)] // 保留用于未来扩展（如动态调整心跳间隔）
    heartbeat_interval: u64,
    shutdown_tx: Option<mpsc::Sender<()>>,
    /// 心跳任务句柄。注销前必须先终止它并等它真正退出：在途心跳失败会重新注册，
    /// 晚于注销完成的重新注册会让已下线的实例在注册中心里再挂一个 TTL。
    heartbeat_task: Option<tokio::task::JoinHandle<()>>,
}

impl ServiceRegistry {
    /// 创建新的服务注册器
    ///
    /// # 参数
    /// * `backend` - 服务发现后端
    /// * `instance` - 服务实例
    /// * `heartbeat_interval` - 心跳间隔（秒），默认 20 秒（可通过 `<prefix>_SERVICE_HEARTBEAT_INTERVAL` 环境变量调整）
    ///
    /// # 说明
    /// 心跳机制通过 `DiscoveryBackend::heartbeat()` 方法统一处理，
    /// 各后端自行实现最适合的心跳方式：
    /// - **etcd**: 重新注册服务以续期 lease TTL（默认实现）
    /// - **Consul**: 调用 TTL 更新 API（ConsulBackend 重写实现）
    /// - **DNS/Mesh**: 使用默认实现或重写
    pub fn new(
        backend: Arc<dyn DiscoveryBackend>,
        instance: ServiceInstance,
        heartbeat_interval: u64,
    ) -> Self {
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        let instance_clone = instance.clone();
        let backend_clone = backend.clone();
        let interval_secs = heartbeat_interval;

        // 启动心跳任务
        // 使用统一的 heartbeat() 方法，各后端自行实现最适合的心跳方式
        // 心跳间隔设置为 TTL 的 1/2，确保在 TTL 过期前至少发送 2 次心跳
        let heartbeat_task = tokio::spawn(async move {
            let mut interval_timer = interval(Duration::from_secs(interval_secs));
            let mut shutdown_rx = shutdown_rx;
            let mut consecutive_failures = 0u64;

            // 立即发送一次心跳，确保服务注册后立即更新 TTL 状态
            beat_once(
                &*backend_clone,
                &instance_clone,
                &mut consecutive_failures,
                true,
            )
            .await;

            loop {
                tokio::select! {
                    _ = interval_timer.tick() => {
                        beat_once(&*backend_clone, &instance_clone, &mut consecutive_failures, false).await;
                    }
                    _ = shutdown_rx.recv() => {
                        tracing::trace!(
                            instance_id = %instance_clone.instance_id,
                            "🛑 Heartbeat task stopped"
                        );
                        break;
                    }
                }
            }
        });

        Self {
            backend,
            instance,
            heartbeat_interval,
            shutdown_tx: Some(shutdown_tx),
            heartbeat_task: Some(heartbeat_task),
        }
    }

    /// 发出停止信号并终止心跳任务。
    ///
    /// 停止信号只在任务回到 `select!` 时才被看到，而在途的心跳（或心跳失败后的重新注册）
    /// 可能还要跑很久，所以这里直接 abort：被取消的请求即使已落到后端，随后的注销也会把它清掉。
    fn stop_heartbeat(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.try_send(());
        }
        let task = self.heartbeat_task.take()?;
        task.abort();
        Some(task)
    }

    /// 获取服务实例
    pub fn instance(&self) -> &ServiceInstance {
        &self.instance
    }

    /// 手动发送心跳（通常不需要，自动心跳会处理）
    pub async fn heartbeat(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.backend.heartbeat(&self.instance).await
    }

    /// 更新服务实例信息（如健康状态、权重等）
    pub async fn update_instance(
        &mut self,
        instance: ServiceInstance,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.instance = instance.clone();
        self.backend.register(instance).await
    }
}

/// 发一次心跳；失败就重新注册。`initial` 只影响日志措辞。
async fn beat_once(
    backend: &dyn DiscoveryBackend,
    instance: &ServiceInstance,
    consecutive_failures: &mut u64,
    initial: bool,
) {
    match backend.heartbeat(instance).await {
        Ok(_) => {
            if *consecutive_failures > 0 && !initial {
                tracing::info!(
                    instance_id = %instance.instance_id,
                    recovered_after_failures = *consecutive_failures,
                    "Service heartbeat recovered"
                );
            }
            *consecutive_failures = 0;
            tracing::trace!(instance_id = %instance.instance_id, initial, "Heartbeat sent");
        }
        Err(e) => {
            *consecutive_failures += 1;
            if initial {
                tracing::warn!(
                    instance_id = %instance.instance_id,
                    consecutive_failures = *consecutive_failures,
                    error = %e,
                    "Failed to send initial heartbeat"
                );
            } else {
                error!(
                    instance_id = %instance.instance_id,
                    consecutive_failures = *consecutive_failures,
                    error = %e,
                    "Failed to send heartbeat"
                );
            }
            match backend.register(instance.clone()).await {
                Ok(_) => {
                    tracing::warn!(
                        instance_id = %instance.instance_id,
                        recovered_after_failures = *consecutive_failures,
                        initial,
                        "Service re-registered after heartbeat failure"
                    );
                    *consecutive_failures = 0;
                }
                Err(register_error) => {
                    error!(
                        instance_id = %instance.instance_id,
                        consecutive_failures = *consecutive_failures,
                        error = %register_error,
                        initial,
                        "Failed to re-register service after heartbeat failure"
                    );
                }
            }
        }
    }
}

impl ServiceRegistry {
    /// 优雅关闭：停止心跳并注销服务
    ///
    /// 应该在服务关闭前显式调用此方法，而不是依赖 Drop
    pub async fn shutdown(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Some(heartbeat_task) = self.stop_heartbeat() {
            // 等心跳任务真正退出后再注销，注销之后不会再有心跳或重新注册
            let _ = heartbeat_task.await;

            // 注销服务实例
            let instance_id = self.instance.instance_id.clone();
            match self.backend.unregister(&instance_id).await {
                Ok(_) => {
                    info!(
                        instance_id = %instance_id,
                        "✅ Service unregistered"
                    );
                    Ok(())
                }
                Err(e) => {
                    warn!(
                        instance_id = %instance_id,
                        error = %e,
                        "⚠️ Failed to unregister service"
                    );
                    Err(e)
                }
            }
        } else {
            // 已经关闭过了
            Ok(())
        }
    }
}

impl Drop for ServiceRegistry {
    fn drop(&mut self) {
        // 如果心跳任务还在，说明没有显式调用 shutdown
        // 尝试在 Drop 中注销（但可能失败，因为 runtime 可能正在关闭）
        if let Some(heartbeat_task) = self.stop_heartbeat() {
            // 尝试在 Drop 中注销（使用 try_current 检查 runtime 是否可用）
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let backend = self.backend.clone();
                let instance_id = self.instance.instance_id.clone();
                // 使用 spawn 但不等待，因为 Drop 是同步的
                handle.spawn(async move {
                    // 等心跳任务真正退出后再注销
                    let _ = heartbeat_task.await;
                    match backend.unregister(&instance_id).await {
                        Ok(_) => {
                            tracing::trace!(
                                instance_id = %instance_id,
                                "✅ Service unregistered (from Drop)"
                            );
                        }
                        Err(e) => {
                            tracing::warn!(
                                instance_id = %instance_id,
                                error = %e,
                                "⚠️ Failed to unregister service (from Drop)"
                            );
                        }
                    }
                });
            } else {
                // Runtime 不可用，无法注销
                tracing::warn!(
                    instance_id = %self.instance.instance_id,
                    "⚠️ Cannot unregister service: tokio runtime not available"
                );
            }
        }
    }
}

#[cfg(test)]
mod registry_shutdown_tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    /// 记录调用顺序的后端：第 2 次心跳（首个定时心跳）挂起到测试放行，
    /// 放行后失败，模拟注销与在途心跳交错时 etcd 租约已被撤销。
    struct RecordingBackend {
        events: Mutex<Vec<&'static str>>,
        heartbeats: AtomicUsize,
        heartbeat_started: Notify,
        release_heartbeat: Notify,
        unregistered: Notify,
    }

    impl RecordingBackend {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                events: Mutex::new(Vec::new()),
                heartbeats: AtomicUsize::new(0),
                heartbeat_started: Notify::new(),
                release_heartbeat: Notify::new(),
                unregistered: Notify::new(),
            })
        }

        fn events(&self) -> Vec<&'static str> {
            self.events.lock().unwrap().clone()
        }

        fn after_unregister(&self) -> Vec<&'static str> {
            let events = self.events();
            let at = events
                .iter()
                .position(|event| *event == "unregister")
                .expect("unregister must have been called");
            events[at + 1..].to_vec()
        }
    }

    #[async_trait]
    impl DiscoveryBackend for RecordingBackend {
        async fn discover(
            &self,
            _service_type: &str,
            _namespace: Option<&str>,
            _version: Option<&str>,
            _tags: Option<&HashMap<String, String>>,
        ) -> Result<Vec<ServiceInstance>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(vec![])
        }

        async fn register(
            &self,
            _instance: ServiceInstance,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.events.lock().unwrap().push("register");
            Ok(())
        }

        async fn unregister(
            &self,
            _instance_id: &str,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.events.lock().unwrap().push("unregister");
            self.unregistered.notify_one();
            Ok(())
        }

        async fn watch(
            &self,
            _service_type: &str,
        ) -> Result<mpsc::Receiver<ServiceInstance>, Box<dyn std::error::Error + Send + Sync>>
        {
            Ok(mpsc::channel(1).1)
        }

        async fn heartbeat(
            &self,
            _instance: &ServiceInstance,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let call = self.heartbeats.fetch_add(1, Ordering::SeqCst);
            self.events.lock().unwrap().push("heartbeat");
            if call == 0 {
                return Ok(());
            }
            self.heartbeat_started.notify_one();
            self.release_heartbeat.notified().await;
            Err("lease revoked".into())
        }
    }

    fn instance() -> ServiceInstance {
        ServiceInstance::new("test", "node-1", "127.0.0.1:20001".parse().unwrap())
    }

    /// 在途心跳失败后会重新注册；若注销时心跳任务还活着，实例会在注销后重新出现。
    #[tokio::test]
    async fn shutdown_stops_heartbeat_before_unregister() {
        let backend = RecordingBackend::new();
        let mut registry = ServiceRegistry::new(backend.clone(), instance(), 3600);
        tokio::time::timeout(Duration::from_secs(5), backend.heartbeat_started.notified())
            .await
            .expect("first interval heartbeat must start");

        tokio::time::timeout(Duration::from_secs(5), registry.shutdown())
            .await
            .expect("shutdown must not wait for the in-flight heartbeat")
            .unwrap();

        backend.release_heartbeat.notify_one();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            backend.after_unregister(),
            Vec::<&str>::new(),
            "nothing may touch the registry after unregister: {:?}",
            backend.events()
        );
    }

    #[tokio::test]
    async fn drop_stops_heartbeat_before_unregister() {
        let backend = RecordingBackend::new();
        let registry = ServiceRegistry::new(backend.clone(), instance(), 3600);
        tokio::time::timeout(Duration::from_secs(5), backend.heartbeat_started.notified())
            .await
            .expect("first interval heartbeat must start");

        drop(registry);
        tokio::time::timeout(Duration::from_secs(5), backend.unregistered.notified())
            .await
            .expect("drop must unregister in the background");

        backend.release_heartbeat.notify_one();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            backend.after_unregister(),
            Vec::<&str>::new(),
            "nothing may touch the registry after unregister: {:?}",
            backend.events()
        );
    }

    #[tokio::test]
    async fn second_shutdown_is_a_no_op() {
        let backend = RecordingBackend::new();
        let mut registry = ServiceRegistry::new(backend.clone(), instance(), 3600);
        tokio::time::timeout(Duration::from_secs(5), backend.heartbeat_started.notified())
            .await
            .expect("first interval heartbeat must start");
        registry.shutdown().await.unwrap();
        registry.shutdown().await.unwrap();
        drop(registry);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let unregisters = backend
            .events()
            .iter()
            .filter(|event| **event == "unregister")
            .count();
        assert_eq!(unregisters, 1);
    }
}
