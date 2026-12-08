use crate::config::tree::ConfigTree;

/// `handle_config_flags` 的结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    /// 没有配置开关，继续装配。
    Continue,
    /// 已按开关输出，进程应退出（退出码 0）。
    Exit,
}

/// 处理 `--check-config` / `--print-config`。到这里配置已通过全部检查，所以 check 只需报告来源。
pub fn handle_config_flags(tree: &ConfigTree) -> Flow {
    let args = tree.args();
    if !args.check && !args.print {
        return Flow::Continue;
    }
    if args.print {
        println!("{}", tree.render());
    }
    if args.check {
        println!("{}\nconfig ok", tree.summary());
    }
    Flow::Exit
}
