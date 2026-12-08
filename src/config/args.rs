use std::path::PathBuf;

use crate::config::problem::{ConfigError, Problem};

/// 配置相关的命令行参数；其余参数原样留给服务自己的命令行。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigArgs {
    /// `--config <path>`，可重复；目录或文件。
    pub config: Vec<PathBuf>,
    /// `--env <name>`。
    pub env: Option<String>,
    /// `--set <path>=<value>`，可重复。
    pub set: Vec<(String, String)>,
    /// `--check-config`：检查完退出。
    pub check: bool,
    /// `--print-config`：打印生效配置后退出。
    pub print: bool,
}

impl ConfigArgs {
    /// 取走配置参数，返回剩下的参数（含 argv[0]）；`--` 之后的全部原样保留。
    pub fn extract(
        args: impl IntoIterator<Item = String>,
    ) -> Result<(Self, Vec<String>), ConfigError> {
        let mut out = Self::default();
        let mut rest = Vec::new();
        let mut problems = Vec::new();
        let mut it = args.into_iter();
        while let Some(arg) = it.next() {
            let (flag, inline) = match arg.split_once('=') {
                Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
                _ => (arg.clone(), None),
            };
            match flag.as_str() {
                "--" => {
                    rest.push(arg);
                    rest.extend(it.by_ref());
                }
                "--config" => match value(inline.clone(), &mut it, "--config") {
                    Ok(v) => out.config.push(PathBuf::from(v)),
                    Err(p) => problems.push(p),
                },
                "--env" => match value(inline.clone(), &mut it, "--env") {
                    Ok(v) => out.env = Some(v),
                    Err(p) => problems.push(p),
                },
                "--set" => match value(inline.clone(), &mut it, "--set") {
                    Ok(v) => match v.split_once('=') {
                        Some((k, v)) if !k.trim().is_empty() => {
                            out.set.push((k.trim().to_string(), v.to_string()))
                        }
                        _ => problems.push(Problem {
                            path: "args".into(),
                            message: format!("--set expects <path>=<value>, got `{v}`"),
                            origin: None,
                        }),
                    },
                    Err(p) => problems.push(p),
                },
                "--check-config" if inline.is_none() => out.check = true,
                "--print-config" if inline.is_none() => out.print = true,
                _ => rest.push(arg),
            }
        }
        if problems.is_empty() {
            Ok((out, rest))
        } else {
            Err(ConfigError { problems })
        }
    }
}

fn value(
    inline: Option<String>,
    it: &mut impl Iterator<Item = String>,
    name: &str,
) -> Result<String, Problem> {
    inline.or_else(|| it.next()).ok_or_else(|| Problem {
        path: "args".into(),
        message: format!("{name} needs a value"),
        origin: None,
    })
}
