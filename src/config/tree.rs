use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use figment::Figment;
use figment::value::{Dict, Value};
use serde::de::DeserializeOwned;

use crate::config::args::ConfigArgs;
use crate::config::problem::{ConfigError, Problem, Problems, from_figment, origin_of};
use crate::config::resources::{ResourceKind, ResourceRef, ResourcesShape};
use crate::config::secret::scoped;
use crate::config::sections::{
    Deployment, Observability, Registry, RegistryMode, RuntimeSections, Tier,
};
use crate::config::sources::assemble;

/// 六个固定顶层段。
const TOP_LEVEL: &[&str] = &[
    "deployment",
    "observability",
    "registry",
    "resources",
    "product",
    "services",
];

/// 产品：环境变量前缀与服务目录，由产品 kit 以常量提供。
#[derive(Debug)]
pub struct Product {
    /// 地址簿里的产品键：`core` / `im` / `console`。
    pub name: &'static str,
    /// `FLARE_CORE` / `FLARE_IM` / `FLARE_CONSOLE`。
    pub env_prefix: &'static str,
    pub services: &'static [ServiceEntry],
}

#[derive(Debug, Clone, Copy)]
pub struct ServiceEntry {
    /// 段键：crate 名去掉 `flare-`、连字符换下划线。
    pub key: &'static str,
    /// 注册中心里的名字。
    pub discovery_name: &'static str,
    pub default_port: u16,
}

impl Product {
    pub fn service(&self, key: &str) -> Option<&ServiceEntry> {
        self.services.iter().find(|s| s.key == key)
    }
}

/// 私有段 `services.<KEY>`。
pub trait ServiceSection: DeserializeOwned + Validate {
    const KEY: &'static str;
}

/// 语义检查（第 4 级）：往 `out` 里写相对本段的路径，不提前返回。
pub trait Validate {
    fn validate(&self, _cx: &ValidateContext<'_>, _out: &mut Problems) {}
}

pub struct ValidateContext<'a> {
    pub product: &'a Product,
    pub deployment: &'a Deployment,
    pub registry: &'a Registry,
}

/// 一次加载的结果：合并后的树、来源、已检查过的运行时段。
pub struct ConfigTree {
    product: &'static Product,
    figment: Figment,
    vars: Arc<BTreeMap<String, String>>,
    files: Vec<PathBuf>,
    runtime: RuntimeSections,
    args: ConfigArgs,
}

impl ConfigTree {
    /// 从进程环境加载。
    pub fn load(product: &'static Product, args: &ConfigArgs) -> Result<Self, ConfigError> {
        let vars = std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)));
        Self::from_sources(product, args, vars)
    }

    /// 给定变量表加载，不读进程环境（测试与工具用）。
    pub fn from_sources(
        product: &'static Product,
        args: &ConfigArgs,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        let vars: Arc<BTreeMap<String, String>> = Arc::new(vars.into_iter().collect());
        let mut early = Vec::new();
        let assembled = assemble(product.env_prefix, args, &vars, &mut early);
        let figment = assembled.figment;
        let mut problems = Problems::default();
        problems.extend(early);
        check_shape(product, &figment, &mut problems);

        let shape_only = |path: &str, problems: &mut Problems| {
            let (result, _) = scoped(None, || {
                figment
                    .focus(path)
                    .extract::<ResourcesShape>()
                    .map_err(|e| from_figment(e, path))
            });
            if let Err(e) = result {
                problems.extend(e);
            }
        };
        shape_only("resources", &mut problems);

        let deployment = section::<Deployment>(&figment, "deployment", &vars, &mut problems);
        let observability =
            section::<Observability>(&figment, "observability", &vars, &mut problems);
        let registry = section::<Registry>(&figment, "registry", &vars, &mut problems);
        let (Some(deployment), Some(observability), Some(registry)) =
            (deployment, observability, registry)
        else {
            return Err(problems.into_error());
        };
        check_registry(product, &deployment, &registry, &mut problems);
        let runtime = RuntimeSections {
            deployment,
            observability,
            registry,
        };
        problems.finish(Self {
            product,
            figment,
            vars,
            files: assembled.files,
            runtime,
            args: args.clone(),
        })
    }

    pub fn product_info(&self) -> &'static Product {
        self.product
    }

    pub fn runtime(&self) -> &RuntimeSections {
        &self.runtime
    }

    pub fn args(&self) -> &ConfigArgs {
        &self.args
    }

    /// 合并的文件，按顺序。
    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }

    /// `product` 段（类型由产品 kit 定义）。
    pub fn product<T: DeserializeOwned + Validate>(&self) -> Result<T, ConfigError> {
        self.extract("product")
    }

    /// 私有段 `services.<T::KEY>`。
    pub fn service<T: ServiceSection>(&self) -> Result<T, ConfigError> {
        if self.product.service(T::KEY).is_none() {
            return Err(ConfigError {
                problems: vec![problem(
                    format!("services.{}", T::KEY),
                    format!("not in the {} service catalog", self.product.name),
                )],
            });
        }
        self.extract(&format!("services.{}", T::KEY))
    }

    /// 按引用取资源规格，同时解析其中的密钥。
    pub fn resource<K: ResourceKind>(&self, r: &ResourceRef<K>) -> Result<K::Spec, ConfigError> {
        let path = format!("resources.{}.{}", K::KIND, r.name());
        if self.figment.find_value(&path).is_err() {
            return Err(ConfigError {
                problems: vec![problem(path, "resource is not declared")],
            });
        }
        let mut problems = Problems::default();
        match section::<K::Spec>(&self.figment, &path, &self.vars, &mut problems) {
            Some(value) => problems.finish(value),
            None => Err(problems.into_error()),
        }
    }

    /// 服务目录里的默认监听地址 `0.0.0.0:<默认端口>`。
    pub fn default_listen<T: ServiceSection>(&self) -> SocketAddr {
        let port = self.product.service(T::KEY).map_or(0, |s| s.default_port);
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))
    }

    /// 启动日志的第一行。
    pub fn summary(&self) -> String {
        let files: Vec<String> = self.files.iter().map(|f| f.display().to_string()).collect();
        format!(
            "config: environment={} tier={:?} files=[{}]",
            self.runtime.deployment.environment,
            self.runtime.deployment.tier,
            if files.is_empty() {
                "none, defaults and env only".into()
            } else {
                files.join(", ")
            }
        )
    }

    /// 生效配置，每行 `path = value  # 来源`；只会含密钥引用，不含密钥值。
    pub fn render(&self) -> String {
        let mut lines = Vec::new();
        if let Ok(Value::Dict(_, root)) = self.figment.extract::<Value>() {
            leaves(&self.figment, "", &root, &mut lines);
        }
        lines.join("\n")
    }

    fn extract<T: DeserializeOwned + Validate>(&self, path: &str) -> Result<T, ConfigError> {
        let mut problems = Problems::default();
        let Some(value) = section::<T>(&self.figment, path, &self.vars, &mut problems) else {
            return Err(problems.into_error());
        };
        let cx = ValidateContext {
            product: self.product,
            deployment: &self.runtime.deployment,
            registry: &self.runtime.registry,
        };
        let mut semantic = Problems::default();
        value.validate(&cx, &mut semantic);
        problems.extend(semantic.prefixed(path));
        problems.finish(value)
    }
}

fn problem(path: impl Into<String>, message: impl Into<String>) -> Problem {
    Problem {
        path: path.into(),
        message: message.into(),
        origin: None,
    }
}

/// 提取一段并解析密钥；缺失密钥与不存在的资源引用都记为问题。
fn section<T: DeserializeOwned>(
    figment: &Figment,
    path: &str,
    vars: &Arc<BTreeMap<String, String>>,
    problems: &mut Problems,
) -> Option<T> {
    let (result, scope) = scoped(Some(vars.clone()), || {
        figment
            .focus(path)
            .extract::<T>()
            .map_err(|e| from_figment(e, path))
    });
    for missing in scope.missing {
        problems.add(problem(path, missing));
    }
    for (kind, name) in scope.resources {
        if figment
            .find_value(&format!("resources.{kind}.{name}"))
            .is_err()
        {
            problems.add(problem(path, format!("unknown {kind} resource `{name}`")));
        }
    }
    result.map_err(|e| problems.extend(e)).ok()
}

/// 第 1 级：顶层段、服务目录（资源种类由 `ResourcesShape` 的 `deny_unknown_fields` 检查）。
fn check_shape(product: &Product, figment: &Figment, problems: &mut Problems) {
    let root = match figment.extract::<Dict>() {
        Ok(root) => root,
        Err(e) => {
            problems.extend(from_figment(e, ""));
            return;
        }
    };
    let origin = |path: &str| figment.find_metadata(path).map(origin_of);
    for key in root.keys() {
        if !TOP_LEVEL.contains(&key.as_str()) {
            problems.add(Problem {
                path: key.clone(),
                message: format!(
                    "unknown top-level section, expected one of {}",
                    TOP_LEVEL.join(", ")
                ),
                origin: origin(key),
            });
        }
    }
    let table = |name: &str| match root.get(name) {
        Some(Value::Dict(_, d)) => Some(d.clone()),
        _ => None,
    };
    if let Some(services) = table("services") {
        for key in services.keys() {
            if product.service(key).is_none() {
                let path = format!("services.{key}");
                problems.add(Problem {
                    message: format!("not in the {} service catalog", product.name),
                    origin: origin(&path),
                    path,
                });
            }
        }
    }
}

/// 注册中心：本产品的地址簿键在服务目录里；非 static 要有端点；生产档位不用 static。
fn check_registry(
    product: &Product,
    deployment: &Deployment,
    registry: &Registry,
    problems: &mut Problems,
) {
    if let Some(own) = registry.static_addresses.get(product.name) {
        for key in own.keys().filter(|k| product.service(k).is_none()) {
            problems.push(
                format!("registry.static.{}.{key}", product.name),
                format!("not in the {} service catalog", product.name),
            );
        }
    }
    if registry.refresh_interval_secs < 5 {
        problems.push("registry.refresh_interval_secs", "at least 5");
    }
    if registry.ttl_secs == 0 || registry.discover_cache_ttl_secs == 0 {
        problems.push(
            "registry",
            "ttl_secs and discover_cache_ttl_secs must be positive",
        );
    }
    if registry.mode != RegistryMode::Static && registry.endpoints.is_empty() {
        problems.push(
            "registry.endpoints",
            format!("required when mode is {:?}", registry.mode).to_lowercase(),
        );
    }
    if deployment.tier == Tier::Production && registry.mode == RegistryMode::Static {
        problems.push(
            "registry.mode",
            "static registry is not allowed in the production tier",
        );
    }
}

fn leaves(figment: &Figment, prefix: &str, dict: &Dict, out: &mut Vec<String>) {
    for (key, value) in dict {
        let path = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        match value {
            Value::Dict(_, inner) => leaves(figment, &path, inner, out),
            leaf => {
                let rendered = render_value(leaf);
                let origin = figment
                    .find_metadata(&path)
                    .map(origin_of)
                    .unwrap_or_default();
                out.push(format!("{path} = {rendered}  # {origin}"));
            }
        }
    }
}

fn render_value(value: &Value) -> String {
    match value {
        Value::String(_, s) => format!("{s:?}"),
        Value::Char(_, c) => format!("{:?}", c.to_string()),
        Value::Bool(_, b) => b.to_string(),
        Value::Num(_, n) => n
            .to_u128()
            .map(|u| u.to_string())
            .or_else(|| n.to_i128().map(|i| i.to_string()))
            .or_else(|| n.to_f64().map(|f| f.to_string()))
            .unwrap_or_default(),
        Value::Empty(_, _) => "<empty>".into(),
        Value::Array(_, items) => format!(
            "[{}]",
            items
                .iter()
                .map(render_value)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Dict(_, _) => "{..}".into(),
    }
}
