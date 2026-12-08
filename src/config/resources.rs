use std::collections::BTreeMap;
use std::marker::PhantomData;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use url::Url;

use crate::config::secret::{Secret, record_resource};

/// 资源种类：`resources.<KIND>.<name>`。
pub trait ResourceKind {
    const KIND: &'static str;
    type Spec: DeserializeOwned;
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresResource {
    pub url: Secret,
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    #[serde(default)]
    pub min_connections: u32,
}

fn default_max_connections() -> u32 {
    10
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisResource {
    pub url: Secret,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsResource {
    pub url: Secret,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaResource {
    pub brokers: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectStorageResource {
    pub endpoint: Url,
    pub bucket: String,
    #[serde(default)]
    pub region: Option<String>,
    pub access_key: Secret,
    pub secret_key: Secret,
    #[serde(default)]
    pub path_style: bool,
}

/// 全部资源的形状；加载时只做类型检查，不解析密钥。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    dead_code,
    reason = "only deserialized to type-check every declared resource"
)]
pub(crate) struct ResourcesShape {
    #[serde(default)]
    pub postgres: BTreeMap<String, PostgresResource>,
    #[serde(default)]
    pub redis: BTreeMap<String, RedisResource>,
    #[serde(default)]
    pub nats: BTreeMap<String, NatsResource>,
    #[serde(default)]
    pub kafka: BTreeMap<String, KafkaResource>,
    #[serde(default)]
    pub object_storage: BTreeMap<String, ObjectStorageResource>,
}

macro_rules! kind {
    ($name:ident, $kind:literal, $spec:ty) => {
        pub struct $name;
        impl ResourceKind for $name {
            const KIND: &'static str = $kind;
            type Spec = $spec;
        }
    };
}

kind!(Postgres, "postgres", PostgresResource);
kind!(Redis, "redis", RedisResource);
kind!(Nats, "nats", NatsResource);
kind!(Kafka, "kafka", KafkaResource);
kind!(ObjectStorage, "object_storage", ObjectStorageResource);

/// 私有段里对资源的引用（名字）。名字是否存在由 `ConfigTree` 自动核对；取规格用 `ConfigTree::resource`。
pub struct ResourceRef<K: ResourceKind> {
    name: String,
    kind: PhantomData<fn() -> K>,
}

impl<K: ResourceKind> ResourceRef<K> {
    /// A reference fixed by the service rather than read from its section (a one-shot job's
    /// login, say). `ConfigTree::resource` still reports it when it is not declared.
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: PhantomData,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl<K: ResourceKind> Clone for ResourceRef<K> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            kind: PhantomData,
        }
    }
}

impl<K: ResourceKind> std::fmt::Debug for ResourceRef<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", K::KIND, self.name)
    }
}

impl<'de, K: ResourceKind> Deserialize<'de> for ResourceRef<K> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let name = String::deserialize(de)?;
        record_resource(K::KIND, &name);
        Ok(Self {
            name,
            kind: PhantomData,
        })
    }
}
