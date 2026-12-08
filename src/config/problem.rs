use std::fmt;

use figment::{Metadata, Source};

/// 一条配置问题：路径、说明、来源（文件或变量）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub path: String,
    pub message: String,
    pub origin: Option<String>,
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = if self.path.is_empty() {
            "<root>"
        } else {
            &self.path
        };
        write!(f, "{path}: {}", self.message)?;
        if let Some(origin) = &self.origin {
            write!(f, " ({origin})")?;
        }
        Ok(())
    }
}

/// 一次加载里的全部问题，一起报出。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    pub problems: Vec<Problem>,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.problems.len();
        write!(f, "config: {n} problem{}", if n == 1 { "" } else { "s" })?;
        for problem in &self.problems {
            write!(f, "\n  {problem}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ConfigError {}

/// 收集问题，不提前返回；`Validate` 往这里写相对路径，由 `ConfigTree` 补上段路径。
#[derive(Debug, Default)]
pub struct Problems(Vec<Problem>);

impl Problems {
    pub fn push(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.0.push(Problem {
            path: path.into(),
            message: message.into(),
            origin: None,
        });
    }

    /// 成功取值；失败把问题并进来并返回 `None`。
    pub fn take<T>(&mut self, result: Result<T, ConfigError>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(err) => {
                self.0.extend(err.problems);
                None
            }
        }
    }

    /// Runs a nested part's [`Validate`](crate::config::Validate) and records its problems under `prefix`.
    pub fn nested<T: crate::config::Validate + ?Sized>(
        &mut self,
        prefix: &str,
        value: &T,
        cx: &crate::config::ValidateContext<'_>,
    ) {
        let mut inner = Problems::default();
        value.validate(cx, &mut inner);
        self.0.extend(inner.prefixed(prefix));
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn add(&mut self, problem: Problem) {
        self.0.push(problem);
    }

    pub(crate) fn extend(&mut self, problems: impl IntoIterator<Item = Problem>) {
        self.0.extend(problems);
    }

    /// 给相对路径补上段前缀。
    pub(crate) fn prefixed(self, prefix: &str) -> Vec<Problem> {
        self.0
            .into_iter()
            .map(|mut p| {
                p.path = join_path(prefix, &p.path);
                p
            })
            .collect()
    }

    /// 已知失败时转成错误；没有问题时补一条兜底。
    pub(crate) fn into_error(self) -> ConfigError {
        if self.0.is_empty() {
            return ConfigError {
                problems: vec![Problem {
                    path: String::new(),
                    message: "configuration incomplete".into(),
                    origin: None,
                }],
            };
        }
        ConfigError { problems: self.0 }
    }

    pub(crate) fn finish<T>(self, value: T) -> Result<T, ConfigError> {
        if self.0.is_empty() {
            Ok(value)
        } else {
            Err(ConfigError { problems: self.0 })
        }
    }
}

/// 把多段结果合成一个：任何一段失败都带出全部问题。
pub fn collect<T>(build: impl FnOnce(&mut Problems) -> Option<T>) -> Result<T, ConfigError> {
    let mut problems = Problems::default();
    match build(&mut problems) {
        Some(value) => problems.finish(value),
        None => Err(problems.into_error()),
    }
}

pub(crate) fn join_path(prefix: &str, path: &str) -> String {
    match (prefix.is_empty(), path.is_empty()) {
        (true, _) => path.to_string(),
        (_, true) => prefix.to_string(),
        _ => format!("{prefix}.{path}"),
    }
}

pub(crate) fn origin_of(metadata: &Metadata) -> String {
    match &metadata.source {
        Some(Source::File(path)) => path.display().to_string(),
        _ => metadata.name.to_string(),
    }
}

/// figment 的错误链转成问题；`base` 是 focus 前的段路径。
pub(crate) fn from_figment(err: figment::Error, base: &str) -> Vec<Problem> {
    err.into_iter()
        .map(|e| Problem {
            path: join_path(base, &e.path.join(".")),
            message: e.kind.to_string(),
            origin: e.metadata.as_ref().map(origin_of),
        })
        .collect()
}
