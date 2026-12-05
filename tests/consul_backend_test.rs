//! Consul 服务发现后端测试
//!
//! 用例都标了 `#[ignore]`：默认的 `cargo test` 只记为 ignored；`-- --ignored` 显式运行时
//! Consul 必须可达，否则直接失败，不会把没跑的用例记为通过。

use flare_im_server_runtime::discovery::backend::consul::{ConsulAgent, ConsulBackend};
use flare_im_server_runtime::discovery::{
    BackendType, DiscoveryBackend, DiscoveryConfig, DiscoveryTuning, NamespaceConfig,
    ServiceInstance,
};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

/// 测试辅助函数：创建 Consul 配置
fn create_consul_config() -> DiscoveryConfig {
    let mut backend_config = HashMap::new();
    backend_config.insert("url".to_string(), json!("http://localhost:8500"));
    backend_config.insert("service_type".to_string(), json!("test-service"));

    DiscoveryConfig {
        tuning: DiscoveryTuning {
            discover_cache_ttl_secs: 1,
            ..DiscoveryTuning::default()
        },
        backend: BackendType::Consul,
        backend_config,
        namespace: Some(NamespaceConfig {
            default: Some("default".to_string()),
            separator: Some("/".to_string()),
        }),
        version: None,
        tag_filters: vec![],
        load_balance: flare_im_server_runtime::discovery::LoadBalanceStrategy::RoundRobin,
        health_check: None,
        refresh_interval: Some(30),
    }
}

/// 测试辅助函数：创建测试服务实例
fn create_test_instance(id: &str, port: u16) -> ServiceInstance {
    ServiceInstance::new(
        "test-service",
        id,
        format!("127.0.0.1:{}", port).parse::<SocketAddr>().unwrap(),
    )
    .with_namespace("default")
    .with_version("v1.0.0")
    .with_tag("environment", "test")
    .with_tag("region", "us-east-1")
    .with_weight(100)
    .with_health(true)
}

async fn register_passing(backend: &ConsulBackend, instance: &ServiceInstance) {
    backend.register(instance.clone()).await.expect("register");
    backend
        .heartbeat(instance)
        .await
        .expect("publish heartbeat");
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_backend_creation() {
    let config = create_consul_config();

    ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_register_and_discover() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 创建测试实例
    let instance1 = create_test_instance("instance-1", 8080);
    let instance2 = create_test_instance("instance-2", 8081);

    // 注册实例
    register_passing(&backend, &instance1).await;
    register_passing(&backend, &instance2).await;

    // 等待 Consul 同步
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // 发现服务
    let instances = backend
        .discover("test-service", None, None, None)
        .await
        .expect("Failed to discover services");

    assert!(
        !instances.is_empty(),
        "Should discover at least one instance"
    );

    // 验证实例
    let found_instance1 = instances.iter().find(|i| i.instance_id == "instance-1");
    assert!(found_instance1.is_some(), "Should find instance-1");

    let found_instance2 = instances.iter().find(|i| i.instance_id == "instance-2");
    assert!(found_instance2.is_some(), "Should find instance-2");

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_namespace_filtering() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 创建不同命名空间的实例
    let instance1 = create_test_instance("instance-1", 8080).with_namespace("test");
    let instance2 = create_test_instance("instance-2", 8081).with_namespace("production");

    register_passing(&backend, &instance1).await;
    register_passing(&backend, &instance2).await;

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // 只查询 test 命名空间
    let instances = backend
        .discover("test-service", Some("test"), None, None)
        .await
        .expect("Failed to discover services");

    assert_eq!(instances.len(), 1);
    assert_eq!(instances[0].instance_id, instance1.instance_id);

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_version_filtering() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 创建不同版本的实例
    let instance1 = create_test_instance("instance-1", 8080).with_version("v1.0.0");
    let instance2 = create_test_instance("instance-2", 8081).with_version("v2.0.0");

    register_passing(&backend, &instance1).await;
    register_passing(&backend, &instance2).await;

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // 只查询 v1.0.0 版本
    let instances = backend
        .discover("test-service", None, Some("v1.0.0"), None)
        .await
        .expect("Failed to discover services");

    assert_eq!(instances.len(), 1);
    assert_eq!(instances[0].version.as_deref(), Some("v1.0.0"));

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_tag_filtering() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 创建不同标签的实例
    let instance1 = create_test_instance("instance-1", 8080)
        .with_tag("environment", "test")
        .with_tag("region", "us-east-1");
    let instance2 = create_test_instance("instance-2", 8081)
        .with_tag("environment", "production")
        .with_tag("region", "us-east-1");

    register_passing(&backend, &instance1).await;
    register_passing(&backend, &instance2).await;

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // 按标签过滤
    let mut tag_filters = HashMap::new();
    tag_filters.insert("environment".to_string(), "test".to_string());

    let instances = backend
        .discover("test-service", None, None, Some(&tag_filters))
        .await
        .expect("Failed to discover services");

    assert_eq!(instances.len(), 1);
    assert_eq!(instances[0].instance_id, instance1.instance_id);

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_unregister() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 注册实例
    let instance = create_test_instance("instance-1", 8080);
    register_passing(&backend, &instance).await;

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // 验证实例存在
    let instances = backend
        .discover("test-service", None, None, None)
        .await
        .expect("Failed to discover services");
    assert!(instances.iter().any(|i| i.instance_id == "instance-1"));

    // 注销实例
    backend
        .unregister("instance-1")
        .await
        .expect("Failed to unregister instance");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let instances = backend
                .discover("test-service", None, None, None)
                .await
                .expect("discover after deregistration");
            if instances
                .iter()
                .all(|instance| instance.instance_id != "instance-1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("deregistered instance should disappear");
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_watch() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    // 启动 watch
    let mut receiver = backend
        .watch("test-service")
        .await
        .expect("Failed to start watch");

    // 注册新实例（应该在 watch 中收到通知）
    let instance = create_test_instance("instance-1", 8080);
    register_passing(&backend, &instance).await;

    let observed = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .expect("receive registered instance before timeout")
        .expect("watch should remain open");
    assert_eq!(observed.instance_id, instance.instance_id);

    // 清理
    backend.unregister("instance-1").await.ok();
}

#[tokio::test]
#[ignore = "requires a running Consul at localhost:8500"]
async fn test_consul_health_check() {
    let config = create_consul_config();

    let backend = ConsulBackend::new(&config, &ConsulAgent::new())
        .await
        .unwrap_or_else(|e| panic!("Consul not available at localhost:8500: {e}"));

    let instance = create_test_instance("instance-1", 8080);
    backend.register(instance.clone()).await.expect("register");

    let before_heartbeat = backend
        .discover("test-service", None, None, None)
        .await
        .expect("discover before first heartbeat");
    assert!(before_heartbeat.is_empty());

    backend
        .heartbeat(&instance)
        .await
        .expect("publish heartbeat");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let instances = backend
                .discover("test-service", None, None, None)
                .await
                .expect("discover after heartbeat");
            if instances
                .iter()
                .any(|live| live.instance_id == instance.instance_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("healthy instance should appear");
    backend
        .unregister(&instance.instance_id)
        .await
        .expect("unregister");
}
