use std::sync::Arc;

use anyhow::{Result, anyhow};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};

use super::token::{TokenClaims, TokenService};

/// 额外信任的 JWT 发行方（如 IM Server 登录签发的 access_token）。
#[derive(Debug, Clone)]
pub struct TrustedIssuer {
    issuer: String,
    decoding_key: DecodingKey,
}

impl TrustedIssuer {
    pub fn new(secret: impl Into<String>, issuer: impl Into<String>) -> Self {
        let secret = secret.into();
        let issuer = issuer.into();
        let decoding_key = DecodingKey::from_secret(secret.as_bytes());
        Self {
            issuer,
            decoding_key,
        }
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn validate(&self, token: &str) -> Result<TokenClaims> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[self.issuer.as_str()]);
        decode::<TokenClaims>(token, &self.decoding_key, &validation)
            .map(|data| data.claims)
            .map_err(|err| anyhow!("invalid token for issuer {}: {err}", self.issuer))
    }

    /// 校验签名与签发方，但不看 `exp`。
    fn decode_allow_expired(&self, token: &str) -> Result<TokenClaims> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.validate_exp = false;
        decode::<TokenClaims>(token, &self.decoding_key, &validation)
            .map(|data| data.claims)
            .map_err(|err| anyhow!("invalid token for issuer {}: {err}", self.issuer))
    }
}

/// 主 TokenService + 可选额外 issuer，用于 IM 长连接等多来源 JWT 校验。
#[derive(Clone)]
pub struct CompositeTokenValidator {
    primary: Arc<TokenService>,
    trusted: Vec<TrustedIssuer>,
}

impl CompositeTokenValidator {
    pub fn new(primary: Arc<TokenService>) -> Self {
        Self {
            primary,
            trusted: Vec::new(),
        }
    }

    pub fn with_trusted_issuer(
        mut self,
        secret: impl Into<String>,
        issuer: impl Into<String>,
    ) -> Self {
        self.trusted.push(TrustedIssuer::new(secret, issuer));
        self
    }

    pub fn push_trusted_issuer(&mut self, secret: impl Into<String>, issuer: impl Into<String>) {
        self.trusted.push(TrustedIssuer::new(secret, issuer));
    }

    pub fn validate_token(&self, token: &str) -> Result<TokenClaims> {
        let primary_err = match self.primary.validate_token(token) {
            Ok(claims) => return Ok(claims),
            Err(err) => err,
        };
        let mut last_err: Option<anyhow::Error> = None;
        for trusted in &self.trusted {
            match trusted.validate(token) {
                Ok(claims) => return Ok(claims),
                Err(err) => last_err = Some(err),
            }
        }
        // With no trusted issuers configured, keep the primary validator's
        // concrete failure (expired, bad signature, revoked, ...). Replacing
        // it with a generic message made reconnect failures impossible to
        // diagnose from the gateway log.
        Err(last_err.unwrap_or(primary_err))
    }

    /// 令牌是否只是过期了：签名与签发方能被主 TokenService 或某个受信 issuer 验过（主服务照查
    /// 撤销），`exp` 已经过去。被撤销、签名不对、签发方不认的令牌都不算。
    pub fn is_expired(&self, token: &str) -> bool {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default();
        let expired = |claims: TokenClaims| (claims.exp as u64) <= now;
        if let Ok(claims) = self.primary.decode_claims_allow_expired(token) {
            return expired(claims);
        }
        self.trusted
            .iter()
            .any(|trusted| trusted.decode_allow_expired(token).is_ok_and(expired))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composite_accepts_primary_and_trusted_issuer() {
        let primary = Arc::new(TokenService::new("im-secret", "flare-im-core", 3600));
        let composite = CompositeTokenValidator::new(primary.clone())
            .with_trusted_issuer("business-secret", "flare-im");

        let im_token = primary
            .generate_token("usr_a", None, Some("default"))
            .expect("im token");
        let business = TokenService::new("business-secret", "flare-im", 3600);
        let business_token = business
            .generate_token("usr_b", None, Some("default"))
            .expect("business token");

        assert_eq!(
            composite.validate_token(&im_token).expect("im").sub,
            "usr_a"
        );
        assert_eq!(
            composite
                .validate_token(&business_token)
                .expect("business")
                .sub,
            "usr_b"
        );
    }
}
