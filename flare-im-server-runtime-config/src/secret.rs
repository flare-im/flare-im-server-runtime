use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Deserializer};
use zeroize::Zeroizing;

const MAX_SECRET_FILE: u64 = 64 * 1024;

/// 反序列化期间的上下文：密钥从哪读、记下缺失的密钥与引用到的资源名。
/// 只由 `ConfigTree` 在提取一个段时设置；serde 的 `default` 函数也在这期间运行。
pub(crate) struct Scope {
    /// `None` 时只做形状检查：不解析密钥，也不记缺失。
    vars: Option<Arc<BTreeMap<String, String>>>,
    pub(crate) missing: Vec<String>,
    pub(crate) resources: Vec<(&'static str, String)>,
}

thread_local! {
    static SCOPE: RefCell<Option<Scope>> = const { RefCell::new(None) };
}

/// 在一个作用域里运行 `f`，返回结果与作用域里记下的东西。
pub(crate) fn scoped<T>(
    vars: Option<Arc<BTreeMap<String, String>>>,
    f: impl FnOnce() -> T,
) -> (T, Scope) {
    let previous = SCOPE.with(|s| {
        s.replace(Some(Scope {
            vars,
            missing: Vec::new(),
            resources: Vec::new(),
        }))
    });
    let out = f();
    let scope = SCOPE
        .with(|s| s.replace(previous))
        .expect("config scope set above");
    (out, scope)
}

pub(crate) fn record_resource(kind: &'static str, name: &str) {
    SCOPE.with(|s| {
        if let Some(scope) = s.borrow_mut().as_mut() {
            scope.resources.push((kind, name.to_string()));
        }
    });
}

/// 密钥：配置里只写引用 `env:NAME` 或 `file:/绝对路径`，加载时解析。
/// 不实现 `Serialize`；`Debug` 只显示引用；丢弃时清零。
#[derive(Clone)]
pub struct Secret {
    reference: String,
    value: Zeroizing<String>,
}

impl Secret {
    pub fn expose(&self) -> &str {
        &self.value
    }

    pub fn reference(&self) -> &str {
        &self.reference
    }

    /// 给 `#[serde(default = "...")]` 用：默认读 `env:NAME`。
    ///
    /// # Panics
    /// 只能在 `ConfigTree` 提取段时调用（serde 的 default 函数正是在那时运行）；在别处反序列化配置类型是编程错误。
    pub fn env_default(name: &str) -> Self {
        Self::resolve(format!("env:{name}")).expect("Secret::env_default used outside ConfigTree")
    }

    fn resolve(reference: String) -> Result<Self, String> {
        let source = if let Some(name) = reference.strip_prefix("env:") {
            if name.is_empty() {
                return Err("secret reference `env:` needs a variable name".into());
            }
            Source::Env(name.to_string())
        } else if let Some(path) = reference.strip_prefix("file:") {
            if !Path::new(path).is_absolute() {
                return Err(format!("secret file `{path}` must be an absolute path"));
            }
            Source::File(path.to_string())
        } else {
            return Err("secret must be a reference `env:NAME` or `file:/absolute/path`, not a literal value".into());
        };
        SCOPE.with(|s| {
            let mut guard = s.borrow_mut();
            let scope = guard
                .as_mut()
                .ok_or("secrets resolve only while ConfigTree extracts a section")?;
            let Some(vars) = scope.vars.as_ref() else {
                return Ok(Self {
                    reference,
                    value: Zeroizing::new(String::new()),
                });
            };
            let value = match source.read(vars) {
                Ok(v) => v,
                Err(why) => {
                    scope.missing.push(format!("secret {reference}: {why}"));
                    Zeroizing::new(String::new())
                }
            };
            Ok(Self { reference, value })
        })
    }
}

enum Source {
    Env(String),
    File(String),
}

impl Source {
    fn read(&self, vars: &BTreeMap<String, String>) -> Result<Zeroizing<String>, String> {
        match self {
            Source::Env(name) => vars
                .get(name)
                .filter(|v| !v.is_empty())
                .map(|v| Zeroizing::new(v.clone()))
                .ok_or_else(|| format!("env {name} is not set")),
            Source::File(path) => {
                let len = std::fs::metadata(path).map_err(|e| format!("{e}"))?.len();
                if len > MAX_SECRET_FILE {
                    return Err(format!("file is larger than {MAX_SECRET_FILE} bytes"));
                }
                let raw =
                    Zeroizing::new(std::fs::read_to_string(path).map_err(|e| format!("{e}"))?);
                let trimmed = raw.trim_end_matches(['\n', '\r']);
                if trimmed.is_empty() {
                    return Err("file is empty".into());
                }
                Ok(Zeroizing::new(trimmed.to_string()))
            }
        }
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<secret {}>", self.reference)
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let reference = String::deserialize(de)?;
        Self::resolve(reference).map_err(serde::de::Error::custom)
    }
}
