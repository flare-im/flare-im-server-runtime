//! 插件系统模块
//!
//! 提供插件抽象和管理

mod chain;
mod r#trait;

pub use chain::PluginChain;
pub use r#trait::{Plugin, PluginContext};
