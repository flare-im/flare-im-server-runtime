/// 运行时调优变量的上下文前缀，由调用方传入：Core 传 `FLARE_CORE`，IM 传 `FLARE_IM`。
///
/// 共享运行时不认任何上下文，变量名一律是 `<prefix>_<KEY>`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvPrefix(&'static str);

impl EnvPrefix {
    pub const fn new(prefix: &'static str) -> Self {
        assert!(!prefix.is_empty(), "env prefix must not be empty");
        Self(prefix)
    }

    /// 完整变量名 `<prefix>_<key>`，也用于报错。
    pub fn name(&self, key: &str) -> String {
        format!("{}_{key}", self.0)
    }

    /// `<prefix>_<key>` 的原始读取结果。
    pub fn var(&self, key: &str) -> Result<String, std::env::VarError> {
        std::env::var(self.name(key))
    }

    /// `<prefix>_<key>` 解析成 `T`；未设置或解析失败为 `None`。
    pub fn parse<T: std::str::FromStr>(&self, key: &str) -> Option<T> {
        self.var(key)
            .ok()
            .and_then(|value| value.trim().parse().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::EnvPrefix;

    #[test]
    fn names_carry_the_caller_prefix() {
        assert_eq!(
            EnvPrefix::new("FLARE_IM").name("CONSUL_TTL_SECONDS"),
            "FLARE_IM_CONSUL_TTL_SECONDS"
        );
        assert_eq!(
            EnvPrefix::new("FLARE_TEST_PREFIX_UNSET").parse::<u64>("X"),
            None
        );
    }
}
