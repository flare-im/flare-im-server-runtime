//! etcd 服务发现后端测试
//!
//! 用例都标了 `#[ignore]`：默认的 `cargo test` 只记为 ignored；`-- --ignored` 显式运行时
//! etcd 必须可达，否则直接失败，不会把没跑的用例记为通过。

use flare_im_server_runtime::discovery::backend::etcd::EtcdBackend;
use flare_im_server_runtime::discovery::{
    BackendType, DiscoveryBackend, DiscoveryConfig, NamespaceConfig, ServiceInstance,
};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

/// 测试辅助函数：创建 etcd 配置
fn create_etcd_config() -> DiscoveryConfig {
    let mut backend_config = HashMap::new();
    backend_config.insert("endpoints".to_string(), json!(["http://localhost:2379"]));
    backend_config.insert("service_type".to_string(), json!("test-service"));
    backend_config.insert("ttl".to_string(), json!(30));

    DiscoveryConfig {
        tuning: Default::default(),
        backend: BackendType::Etcd,
        backend_config,
        namespace: Some(NamespaceConfig {
            default: Some("test".to_string()),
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
    .with_namespace("test")
    .with_version("v1.0.0")
    .with_tag("environment", "test")
    .with_tag("region", "us-east-1")
    .with_weight(100)
    .with_health(true)
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_backend_creation() {
    let config = create_etcd_config();

    EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_register_and_discover() {
    let config = create_etcd_config();

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 创建测试实例
    let mut instance1 = create_test_instance("instance-1", 8080);
    instance1.namespace = None;
    let instance2 = create_test_instance("instance-2", 8081);

    // 注册实例
    backend
        .register(instance1.clone())
        .await
        .expect("Failed to register instance 1");
    backend
        .register(instance2.clone())
        .await
        .expect("Failed to register instance 2");

    // 等待 etcd 同步
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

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
    assert_eq!(
        found_instance1.and_then(|instance| instance.namespace.as_deref()),
        Some("test")
    );

    let found_instance2 = instances.iter().find(|i| i.instance_id == "instance-2");
    assert!(found_instance2.is_some(), "Should find instance-2");

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_namespace_filtering() {
    let test_namespace = "namespace-filter-test";
    let other_namespace = "namespace-filter-other";
    let mut config = create_etcd_config();
    config.namespace.as_mut().unwrap().default = Some(test_namespace.to_string());

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 创建不同命名空间的实例
    let instance1 = create_test_instance("instance-1", 8080).with_namespace(test_namespace);
    let instance2 = create_test_instance("instance-2", 8081).with_namespace(other_namespace);

    backend
        .register(instance1.clone())
        .await
        .expect("Failed to register instance 1");
    backend
        .register(instance2.clone())
        .await
        .expect("Failed to register instance 2");

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // 只查询 test 命名空间
    let instances = backend
        .discover("test-service", Some(test_namespace), None, None)
        .await
        .expect("Failed to discover services");

    assert_eq!(
        instances.len(),
        1,
        "Should find only one instance in test namespace"
    );
    assert_eq!(instances[0].instance_id, "instance-1");

    backend
        .unregister("instance-1")
        .await
        .expect("unregister test instance");
    let mut production = config;
    production.namespace.as_mut().unwrap().default = Some(other_namespace.to_string());
    EtcdBackend::new(&production)
        .await
        .expect("connect to the other namespace")
        .unregister("instance-2")
        .await
        .expect("unregister other namespace instance");
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_version_filtering() {
    let config = create_etcd_config();

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 创建不同版本的实例
    let instance1 = create_test_instance("instance-1", 8080).with_version("v1.0.0");
    let instance2 = create_test_instance("instance-2", 8081).with_version("v2.0.0");

    backend
        .register(instance1.clone())
        .await
        .expect("Failed to register instance 1");
    backend
        .register(instance2.clone())
        .await
        .expect("Failed to register instance 2");

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // 只查询 v1.0.0 版本
    let instances = backend
        .discover("test-service", None, Some("v1.0.0"), None)
        .await
        .expect("Failed to discover services");

    assert_eq!(
        instances.len(),
        1,
        "Should find only one instance with v1.0.0"
    );
    assert_eq!(instances[0].version.as_ref().unwrap(), "v1.0.0");

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_tag_filtering() {
    let config = create_etcd_config();

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 创建不同标签的实例
    let instance1 = create_test_instance("instance-1", 8080)
        .with_tag("environment", "test")
        .with_tag("region", "us-east-1");
    let instance2 = create_test_instance("instance-2", 8081)
        .with_tag("environment", "production")
        .with_tag("region", "us-east-1");

    backend
        .register(instance1.clone())
        .await
        .expect("Failed to register instance 1");
    backend
        .register(instance2.clone())
        .await
        .expect("Failed to register instance 2");

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // 按标签过滤
    let mut tag_filters = HashMap::new();
    tag_filters.insert("environment".to_string(), "test".to_string());

    let instances = backend
        .discover("test-service", None, None, Some(&tag_filters))
        .await
        .expect("Failed to discover services");

    assert_eq!(
        instances.len(),
        1,
        "Should find only one instance with environment=test"
    );
    assert_eq!(instances[0].tags.get("environment").unwrap(), "test");

    // 清理
    backend.unregister("instance-1").await.ok();
    backend.unregister("instance-2").await.ok();
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_unregister() {
    let config = create_etcd_config();

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 注册实例
    let instance = create_test_instance("instance-1", 8080);
    backend
        .register(instance.clone())
        .await
        .expect("Failed to register instance");

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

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

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // 验证实例已删除
    let instances = backend
        .discover("test-service", None, None, None)
        .await
        .expect("Failed to discover services");
    assert!(!instances.iter().any(|i| i.instance_id == "instance-1"));
}

#[tokio::test]
#[ignore = "requires a running etcd at localhost:2379"]
async fn test_etcd_watch() {
    let config = create_etcd_config();

    let backend = EtcdBackend::new(&config)
        .await
        .unwrap_or_else(|e| panic!("etcd not available at localhost:2379: {e}"));

    // 启动 watch
    let mut receiver = backend
        .watch("test-service")
        .await
        .expect("Failed to start watch");

    let instance = create_test_instance("instance-1", 8080);
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            backend.register(instance.clone()).await.expect("register");
            if let Ok(observed) =
                tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await
            {
                break observed.expect("watch should remain open");
            }
        }
    })
    .await
    .expect("receive registered instance before timeout");
    assert_eq!(observed.instance_id, instance.instance_id);

    // 清理
    backend.unregister("instance-1").await.ok();
}
