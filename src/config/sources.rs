use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use figment::providers::{Format, Toml};
use figment::value::{Dict, Map, Value};
use figment::{Figment, Metadata, Profile, Provider};

use crate::config::args::ConfigArgs;
use crate::config::problem::{Problem, origin_of};

pub(crate) const DEFAULT_ENV: &str = "development";

/// 第三方约定变量 → 配置路径（最低一层，文件可覆盖）。
const CONVENTIONAL: &[(&str, &str)] = &[
    ("HOSTNAME", "deployment.instance_id"),
    (
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "observability.tracing.otlp_endpoint",
    ),
    ("OTEL_SERVICE_NAME", "observability.tracing.service_name"),
];

/// 合并好的来源。
pub(crate) struct Assembled {
    pub figment: Figment,
    /// 按合并顺序列出的文件。
    pub files: Vec<PathBuf>,
}

/// 按优先级合并：约定变量 → 文件（base → services → environments → overrides）→ `FLARE_<AREA>__*` → `--set` → 环境名。
pub(crate) fn assemble(
    prefix: &str,
    args: &ConfigArgs,
    vars: &BTreeMap<String, String>,
    problems: &mut Vec<Problem>,
) -> Assembled {
    let environment = args
        .env
        .clone()
        .or_else(|| vars.get(&format!("{prefix}_ENV")).cloned())
        .filter(|e| !e.is_empty())
        .unwrap_or_else(|| DEFAULT_ENV.into());

    let mut figment = Figment::new();
    for (var, path) in CONVENTIONAL {
        if let Some(v) = vars.get(*var).filter(|v| !v.is_empty()) {
            figment = figment.merge(Single::new(
                format!("env {var}"),
                path,
                Value::from(v.clone()),
            ));
        }
    }

    let locations: Vec<PathBuf> = if args.config.is_empty() {
        vars.get(&format!("{prefix}_CONFIG"))
            .map(|v| {
                v.split(':')
                    .filter(|p| !p.is_empty())
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default()
    } else {
        args.config.clone()
    };
    let mut files = Vec::new();
    for location in &locations {
        files.extend(expand(location, &environment, problems));
    }
    for file in &files {
        figment = figment.merge(Toml::file_exact(file));
    }
    // 环境名只来自参数：文件写了就报错（先有环境名才知道读哪个环境文件）
    if figment.find_value("deployment.environment").is_ok() {
        problems.push(Problem {
            path: "deployment.environment".into(),
            message: format!("set by --env or {prefix}_ENV, not in files"),
            origin: figment
                .find_metadata("deployment.environment")
                .map(origin_of),
        });
    }

    let overlay = format!("{prefix}__");
    for (var, raw) in vars.iter().filter(|(k, _)| k.starts_with(&overlay)) {
        let segments: Vec<String> = var[overlay.len()..]
            .split("__")
            .map(str::to_ascii_lowercase)
            .collect();
        if segments.iter().any(String::is_empty) {
            problems.push(Problem {
                path: String::new(),
                message: "empty path segment in override variable".into(),
                origin: Some(format!("env {var}")),
            });
            continue;
        }
        figment = figment.merge(Single::new(
            format!("env {var}"),
            &segments.join("."),
            parse_value(raw),
        ));
    }
    for (path, raw) in &args.set {
        figment = figment.merge(Single::new(format!("--set {path}"), path, parse_value(raw)));
    }
    figment = figment.merge(Single::new(
        "--env".into(),
        "deployment.environment",
        Value::from(environment.clone()),
    ));
    Assembled { figment, files }
}

fn parse_value(raw: &str) -> Value {
    raw.parse()
        .unwrap_or_else(|never: std::convert::Infallible| match never {})
}

/// 目录 → base.toml、services/*.toml、environments/<env>.toml、overrides/*.toml；文件 → 自身。
fn expand(location: &Path, environment: &str, problems: &mut Vec<Problem>) -> Vec<PathBuf> {
    let location = std::path::absolute(location).unwrap_or_else(|_| location.to_path_buf());
    if location.is_file() {
        return vec![location];
    }
    if !location.is_dir() {
        problems.push(Problem {
            path: String::new(),
            message: format!("config path {} does not exist", location.display()),
            origin: None,
        });
        return Vec::new();
    }
    let mut files = Vec::new();
    let base = location.join("base.toml");
    if base.is_file() {
        files.push(base);
    }
    files.extend(toml_files(&location.join("services"), problems));
    let env_file = location
        .join("environments")
        .join(format!("{environment}.toml"));
    if env_file.is_file() {
        files.push(env_file);
    } else if environment != DEFAULT_ENV {
        problems.push(Problem {
            path: "deployment.environment".into(),
            message: format!(
                "environment `{environment}` has no file {}",
                env_file.display()
            ),
            origin: None,
        });
    }
    files.extend(toml_files(&location.join("overrides"), problems));
    files
}

fn toml_files(dir: &Path, problems: &mut Vec<Problem>) -> Vec<PathBuf> {
    if !dir.is_dir() {
        return Vec::new();
    }
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            let mut files: Vec<PathBuf> = entries
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.is_file() && p.extension().is_some_and(|x| x == "toml"))
                .collect();
            files.sort();
            files
        }
        Err(e) => {
            problems.push(Problem {
                path: String::new(),
                message: format!("cannot read {}: {e}", dir.display()),
                origin: None,
            });
            Vec::new()
        }
    }
}

/// 一个值一个来源：环境变量、`--set`、约定变量。来源名就是变量名或参数。
struct Single {
    name: String,
    nested: Dict,
}

impl Single {
    fn new(name: String, path: &str, value: Value) -> Self {
        let nested = match figment::util::nest(path, value) {
            Value::Dict(_, dict) => dict,
            _ => Dict::new(),
        };
        Self { name, nested }
    }
}

impl Provider for Single {
    fn metadata(&self) -> Metadata {
        Metadata::named(self.name.clone())
    }

    fn data(&self) -> Result<Map<Profile, Dict>, figment::Error> {
        Ok(Profile::Default.collect(self.nested.clone()))
    }
}
