use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;

use super::{
    AuthError, AuthenticatedPrincipal, CompositeTokenValidator, TokenService,
    TokenValidationRequest, TokenValidator,
};

#[derive(Debug, Clone, Deserialize)]
pub struct AuthProviderConfig {
    /// 联调开关：允许不带 app 凭据、直接按 userId 签发。默认关；开启等于任何人可冒任意身份。
    #[serde(default)]
    pub dev_issue: bool,
    /// 业务后端签发凭据（服务端到服务端）。客户端永远不持有。
    #[serde(default)]
    pub app_credentials: Vec<AppCredential>,
    /// 刷新宽限：token 过期后多久内仍可换新。
    #[serde(default = "default_refresh_grace_secs")]
    pub refresh_grace_secs: u64,
}

impl Default for AuthProviderConfig {
    fn default() -> Self {
        Self {
            dev_issue: false,
            app_credentials: Vec::new(),
            refresh_grace_secs: default_refresh_grace_secs(),
        }
    }
}

fn default_refresh_grace_secs() -> u64 {
    7 * 24 * 3600
}

/// 业务后端调用签发接口的凭据：`x-app-id` + `x-app-secret`。`app_id` 就是令牌所属的数据面应用，
/// 由部署配置决定，签发调用方不能另行指定。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AppCredential {
    pub app_id: String,
    pub secret: String,
}

impl AppCredential {
    /// 解析 `app1:secret1,app2:secret2` 形式的环境变量。
    pub fn parse_list(value: &str) -> Result<Vec<Self>> {
        let mut out = Vec::new();
        for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let Some((app_id, secret)) = item.split_once(':') else {
                // Never include input: a malformed entry may itself contain the secret.
                anyhow::bail!("app credential must be `app_id:secret`");
            };
            let (app_id, secret) = (app_id.trim(), secret.trim());
            if app_id.is_empty() || secret.len() < 16 {
                anyhow::bail!(
                    "app credential needs a non-empty app_id and a secret of at least 16 bytes"
                );
            }
            if out.iter().any(|cred: &Self| cred.app_id == app_id) {
                anyhow::bail!("duplicate app credential id");
            }
            out.push(Self {
                app_id: app_id.to_string(),
                secret: secret.to_string(),
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TrustedIssuerConfig {
    pub issuer: String,
    pub secret: String,
}

#[derive(Clone)]
pub struct CoreJwtTokenValidator {
    validator: CompositeTokenValidator,
}

impl CoreJwtTokenValidator {
    pub fn new(validator: CompositeTokenValidator) -> Self {
        Self { validator }
    }
}

#[async_trait]
impl TokenValidator for CoreJwtTokenValidator {
    async fn validate(
        &self,
        request: TokenValidationRequest,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        let claims = match self.validator.validate_token(&request.token) {
            Ok(claims) => claims,
            // 签名与签发方都对、只是过期了：给出可识别的过期结论，链式校验据此不让「校验器不可用」
            // 盖掉它，客户端会去换令牌，而不是带着过期令牌一直退避重连。
            Err(err) if self.validator.is_expired(&request.token) => {
                return Err(AuthError::expired_token(err));
            }
            Err(err) => return Err(AuthError::InvalidToken(err.to_string())),
        };
        // This validator protects normal user API routes. A refresh or control
        // token has a valid signature but must never become a User principal.
        // Legacy access tokens omit token_use; preserve that documented case.
        if !matches!(claims.token_use.as_deref(), None | Some("access")) {
            return Err(AuthError::Forbidden("token is not an access token".into()));
        }
        Ok(AuthenticatedPrincipal::from_token_claims(claims))
    }
}

#[derive(Clone)]
pub struct ChainedTokenValidator {
    layers: Vec<Arc<dyn TokenValidator>>,
}

impl ChainedTokenValidator {
    pub fn new(layers: Vec<Arc<dyn TokenValidator>>) -> Self {
        Self { layers }
    }
}

#[async_trait]
impl TokenValidator for ChainedTokenValidator {
    async fn validate(
        &self,
        request: TokenValidationRequest,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        let mut expired: Option<AuthError> = None;
        let mut last_invalid: Option<AuthError> = None;
        let mut had_unavailable: Option<AuthError> = None;
        for layer in &self.layers {
            match layer.validate(request.clone()).await {
                Ok(principal) => return Ok(principal),
                Err(err @ (AuthError::Forbidden(_) | AuthError::MissingToken)) => return Err(err),
                Err(err @ AuthError::InvalidToken(_)) if err.is_expired_token() => {
                    expired.get_or_insert(err);
                }
                Err(err @ AuthError::InvalidToken(_)) => last_invalid = Some(err),
                Err(err @ AuthError::ProviderUnavailable(_)) => had_unavailable = Some(err),
            }
        }
        Err(expired
            .or(had_unavailable)
            .or(last_invalid)
            .unwrap_or_else(|| {
                AuthError::InvalidToken("no validator accepted the token".to_string())
            }))
    }
}

pub fn build_core_jwt_token_validator(
    token_service: Arc<TokenService>,
    trusted_issuers: &[TrustedIssuerConfig],
) -> Result<Arc<dyn TokenValidator>> {
    let mut validator = CompositeTokenValidator::new(token_service);
    for trusted in trusted_issuers {
        let issuer = trusted.issuer.trim();
        let secret = trusted.secret.trim();
        if issuer.is_empty() || secret.is_empty() {
            anyhow::bail!("trusted token issuer and secret cannot be empty");
        }
        validator.push_trusted_issuer(secret.to_string(), issuer.to_string());
    }
    Ok(Arc::new(CoreJwtTokenValidator::new(validator)))
}

#[cfg(test)]
mod tests {
    use super::super::{TOKEN_EXPIRED_REASON, TokenClaims};
    use super::*;
    use std::collections::HashMap;
    use std::time::Duration;

    #[derive(Clone)]
    struct StubValidator {
        // token 值 -> 结果（Ok(user_id) / Err）
        accepts: Option<String>,
        result: std::sync::Arc<std::sync::Mutex<Option<AuthError>>>,
    }

    #[async_trait]
    impl TokenValidator for StubValidator {
        async fn validate(
            &self,
            request: TokenValidationRequest,
        ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
            if let Some(err) = self.result.lock().unwrap().take() {
                return Err(err);
            }
            if self.accepts.as_deref() == Some(request.token.as_str()) {
                return Ok(AuthenticatedPrincipal {
                    user_id: format!("u-{}", request.token),
                    app_id: None,
                    device_id: None,
                    expires_at: None,
                    scopes: Vec::new(),
                    metadata: HashMap::new(),
                });
            }
            Err(AuthError::InvalidToken("stub: not my token".into()))
        }
    }

    fn stub(accepts: &str) -> Arc<dyn TokenValidator> {
        Arc::new(StubValidator {
            accepts: Some(accepts.to_string()),
            result: std::sync::Arc::new(std::sync::Mutex::new(None)),
        })
    }

    fn req(token: &str) -> TokenValidationRequest {
        TokenValidationRequest {
            token: token.into(),
            trace_id: None,
            request_id: None,
            path: None,
            method: None,
        }
    }

    #[tokio::test]
    async fn chained_checks_each_configured_local_validator() {
        let chain = ChainedTokenValidator::new(vec![stub("core-tok"), stub("3p-tok")]);
        assert_eq!(
            chain.validate(req("core-tok")).await.unwrap().user_id,
            "u-core-tok"
        );
        assert_eq!(
            chain.validate(req("3p-tok")).await.unwrap().user_id,
            "u-3p-tok"
        );
        // 两层都不认 -> InvalidToken
        assert!(matches!(
            chain.validate(req("nope")).await.unwrap_err(),
            AuthError::InvalidToken(_)
        ));
    }

    #[tokio::test]
    async fn chained_unavailability_is_retryable() {
        // 合并后应为 ProviderUnavailable（可重试），而不是把可能合法的三方 token 永久拒掉。
        let local = stub("core-tok");
        let down = Arc::new(StubValidator {
            accepts: None,
            result: std::sync::Arc::new(std::sync::Mutex::new(Some(
                AuthError::ProviderUnavailable("validator unavailable".into()),
            ))),
        });
        let chain = ChainedTokenValidator::new(vec![local, down]);
        assert!(matches!(
            chain.validate(req("3p-tok")).await.unwrap_err(),
            AuthError::ProviderUnavailable(_)
        ));
    }

    struct UnavailableValidator;

    #[async_trait]
    impl TokenValidator for UnavailableValidator {
        async fn validate(
            &self,
            _request: TokenValidationRequest,
        ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
            Err(AuthError::ProviderUnavailable(
                "validator unavailable".into(),
            ))
        }
    }

    fn unavailable_validator() -> Arc<dyn TokenValidator> {
        Arc::new(UnavailableValidator)
    }

    /// 本地签发、签名有效但已过期 100 s 的令牌（超过 jsonwebtoken 默认 60 s 的容差）。
    fn expired_core_token(secret: &str) -> String {
        use jsonwebtoken::{EncodingKey, Header, encode};
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as usize;
        encode(
            &Header::default(),
            &TokenClaims {
                sub: "user-a".into(),
                iss: "flare-im-core".into(),
                exp: now - 100,
                iat: now - 200,
                jti: "j-expired".into(),
                device_id: None,
                app_id: Some("app-a".into()),
                token_use: None,
            },
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap()
    }

    /// ProviderUnavailable 盖掉——那样客户端会带着过期令牌一直退避重连。
    #[tokio::test]
    async fn chained_keeps_a_verified_expiry_when_another_validator_is_unavailable() {
        let secret = "a-strong-shared-secret-with-more-than-32-bytes!";
        let token_service = Arc::new(TokenService::new(secret, "flare-im-core", 3600));
        let local = Arc::new(CoreJwtTokenValidator::new(CompositeTokenValidator::new(
            token_service,
        )));
        let expired = expired_core_token(secret);

        let err = local.validate(req(&expired)).await.unwrap_err();
        assert!(err.is_expired_token(), "{err}");

        let chain = ChainedTokenValidator::new(vec![local, unavailable_validator()]);
        let err = chain.validate(req(&expired)).await.unwrap_err();
        assert!(
            matches!(&err, AuthError::InvalidToken(_)) && err.is_expired_token(),
            "{err}"
        );

        let foreign = expired_core_token("another-secret-with-more-than-32-bytes-long!!");
        let err = chain.validate(req(&foreign)).await.unwrap_err();
        assert!(matches!(err, AuthError::ProviderUnavailable(_)), "{err}");
    }

    /// 过期结论只认签名有效的本地令牌：被篡改、乱码、别家签名的都不是「过期」。
    #[tokio::test]
    async fn only_signature_valid_tokens_are_reported_as_expired() {
        let secret = "a-strong-shared-secret-with-more-than-32-bytes!";
        let token_service = Arc::new(TokenService::new(secret, "flare-im-core", 3600));
        let composite = CompositeTokenValidator::new(token_service.clone())
            .with_trusted_issuer("business-secret-with-more-than-32-bytes-long!", "flare-im");
        let local = CoreJwtTokenValidator::new(composite.clone());

        assert!(composite.is_expired(&expired_core_token(secret)));
        let live = token_service
            .generate_token("user-a", None, Some("app-a"))
            .unwrap();
        assert!(!composite.is_expired(&live));
        for token in [
            "garbage".to_string(),
            expired_core_token("another-secret-with-more-than-32-bytes-long!!"),
        ] {
            assert!(!composite.is_expired(&token));
            let err = local.validate(req(&token)).await.unwrap_err();
            assert!(
                matches!(&err, AuthError::InvalidToken(_)) && !err.is_expired_token(),
                "{err}"
            );
        }
    }

    #[test]
    fn expired_token_marker_is_a_prefix_token() {
        assert!(AuthError::expired_token("ExpiredSignature").is_expired_token());
        assert!(AuthError::InvalidToken(TOKEN_EXPIRED_REASON.into()).is_expired_token());
        assert!(!AuthError::InvalidToken("TOKEN_EXPIREDX".into()).is_expired_token());
        assert!(
            !AuthError::InvalidToken("invalid token: ExpiredSignature".into()).is_expired_token()
        );
        assert!(!AuthError::ProviderUnavailable("TOKEN_EXPIRED".into()).is_expired_token());
    }

    #[tokio::test]
    async fn chained_forbidden_short_circuits() {
        let forbid = Arc::new(StubValidator {
            accepts: None,
            result: std::sync::Arc::new(std::sync::Mutex::new(Some(AuthError::Forbidden(
                "nope".into(),
            )))),
        });
        let never = stub("never");
        let chain = ChainedTokenValidator::new(vec![forbid, never]);
        assert!(matches!(
            chain.validate(req("x")).await.unwrap_err(),
            AuthError::Forbidden(_)
        ));
    }

    #[tokio::test]
    async fn core_jwt_validator_accepts_core_token() {
        let token_service = Arc::new(TokenService::new("secret", "flare-im-core", 3600));
        let token = token_service
            .generate_token("user-a", Some("device-a"), Some("app-a"))
            .expect("token");
        let validator = CoreJwtTokenValidator::new(CompositeTokenValidator::new(token_service));

        let principal = validator
            .validate(TokenValidationRequest {
                token,
                trace_id: None,
                request_id: None,
                path: None,
                method: None,
            })
            .await
            .expect("principal");

        assert_eq!(principal.user_id, "user-a");
        assert_eq!(principal.app_id.as_deref(), Some("app-a"));
        assert_eq!(principal.device_id.as_deref(), Some("device-a"));
    }

    #[tokio::test]
    async fn core_jwt_validator_rejects_refresh_and_control_tokens() {
        let token_service = Arc::new(TokenService::new("secret", "flare-im-core", 3600));
        let refresh = token_service
            .generate_refresh_token("user-a", Some("device-a"), Some("app-a"))
            .expect("refresh token");
        let control = token_service
            .generate_token_with_use(
                "operator-a",
                None,
                Some("app-a"),
                Duration::from_secs(60),
                Some("control"),
            )
            .expect("control token");
        let validator = CoreJwtTokenValidator::new(CompositeTokenValidator::new(token_service));
        let chain = ChainedTokenValidator::new(vec![Arc::new(validator.clone()), stub(&refresh)]);
        assert!(matches!(
            chain
                .validate(TokenValidationRequest {
                    token: refresh.clone(),
                    trace_id: None,
                    request_id: None,
                    path: None,
                    method: None,
                })
                .await,
            Err(AuthError::Forbidden(_))
        ));
        for token in [refresh, control] {
            assert!(matches!(
                validator
                    .validate(TokenValidationRequest {
                        token,
                        trace_id: None,
                        request_id: None,
                        path: None,
                        method: None,
                    })
                    .await,
                Err(AuthError::Forbidden(_))
            ));
        }
    }
}
