use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
};

use crate::infra::auth::{
    KeySet, SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
    TokenClaims, TokenService,
    api_key::{ApiKeyPepper, ApiKeyToken},
    api_key_policy::{ApiKeyGrant, ApiKeyPolicyError},
    token::public_key_fingerprint,
    trusted_proxy::TrustedProxyChain,
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use flare_im_core_protocol_grpc::flare::gateway::v1::{
    Route,
    route::{Audience, Scope},
};
use http::{HeaderMap, Method, StatusCode};
use prost_reflect::DynamicMessage;

use crate::gateway::{
    context::validate_scope, errors::GatewayError, routes::Binding, snapshot::Snapshot,
};

pub struct AuthRequest<'a> {
    pub options: &'a Route,
    pub method: &'a Method,
    pub path: &'a str,
    pub headers: &'a HeaderMap,
    pub request_id: &'a str,
    pub app: Option<&'a str>,
    pub captures: &'a [(String, String)],
    pub source_ip: Option<IpAddr>,
}

/// A verified caller and the deadline that limits this RPC's signature.
/// Only the identity is passed to credential exchange and authorization code.
pub struct RpcAuthentication {
    pub identity: SignedContextIdentity,
    expires_at: Option<u64>,
}

impl RpcAuthentication {
    pub fn until(identity: SignedContextIdentity, expires_at: u64) -> Self {
        Self {
            identity,
            expires_at: Some(expires_at),
        }
    }

    pub fn sign(&self, signer: &SignedContextSigner) -> Result<String> {
        match self.expires_at {
            Some(expiry) => signer.sign_until(&self.identity, expiry),
            None => signer.sign(&self.identity),
        }
    }
}

impl From<SignedContextIdentity> for RpcAuthentication {
    fn from(identity: SignedContextIdentity) -> Self {
        Self {
            identity,
            expires_at: None,
        }
    }
}

/// A decoded request and the identity just admitted by the provider.
pub struct ExchangeRequest<'a> {
    pub binding: &'a Binding,
    pub message: &'a DynamicMessage,
    pub identity: &'a SignedContextIdentity,
    pub headers: &'a HeaderMap,
    pub peer_ip: Option<IpAddr>,
}

#[allow(
    clippy::double_must_use,
    reason = "async-trait annotates boxed futures"
)]
#[async_trait]
pub trait AuthProvider: Send + Sync {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError>;

    /// Providers backed by expiring access tokens retain the verified expiry here.
    async fn authenticate_for_rpc(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<RpcAuthentication, GatewayError> {
        self.authenticate(request).await.map(Into::into)
    }

    /// Optional admission before reading the body of a public route.
    fn admit_public(&self, _request: AuthRequest<'_>) -> Result<(), GatewayError> {
        Ok(())
    }

    /// Confirm and canonicalize a public application target read from a typed request body.
    async fn admit_public_app(&self, app: String) -> Result<String, GatewayError> {
        Ok(app)
    }

    /// Construct transport metadata for a credential exchange owned by this provider.
    /// The gateway continues to sign identity and idempotency metadata itself.
    fn exchange_request(&self, _request: ExchangeRequest<'_>) -> Result<HeaderMap, GatewayError> {
        Ok(HeaderMap::new())
    }

    /// Translate the owning service's credentials into this audience's response headers.
    fn exchange_response(
        &self,
        _binding: &Binding,
        _metadata: &tonic::metadata::MetadataMap,
    ) -> Result<HeaderMap, GatewayError> {
        Ok(HeaderMap::new())
    }
}

pub struct UserApplication {
    /// Construct with a trusted application public key and issuer.
    verifier: TokenService,
    pub revoked_tokens: HashSet<String>,
    /// Access tokens issued at or before the cutoff (seconds since epoch) are revoked.
    pub user_cutoffs: HashMap<String, usize>,
}

impl UserApplication {
    pub fn from_public_key(public_key: &str, issuer: &str) -> Result<Self> {
        ensure!(!issuer.is_empty(), "application token issuer is required");
        Ok(Self {
            verifier: TokenService::from_ed25519_public_key(public_key, issuer)?,
            revoked_tokens: HashSet::new(),
            user_cutoffs: HashMap::new(),
        })
    }
}

pub struct UserJwtProvider {
    pub material: Snapshot<HashMap<String, UserApplication>>,
}

#[async_trait]
impl AuthProvider for UserJwtProvider {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        Ok(self.authenticate_for_rpc(request).await?.identity)
    }

    async fn authenticate_for_rpc(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<RpcAuthentication, GatewayError> {
        require_audience(&request, Audience::User)?;
        let material = self.material.require_fresh()?;
        let token = bearer(request.headers, 8192)?;
        // The unverified claim selects material only. The verified token must
        // bind the same application before any principal can be constructed.
        let app = unverified_application(token)?;
        let local = material.value.get(&app).ok_or_else(unauthenticated)?;
        let claims = local
            .verifier
            .validate_access_token(token)
            .map_err(|_| unauthenticated())?;
        if claims.app_id.as_deref() != Some(&app)
            || claims.sub.is_empty()
            || local.revoked_tokens.contains(&claims.jti)
            || local
                .user_cutoffs
                .get(&claims.sub)
                .is_some_and(|cutoff| claims.iat <= *cutoff)
        {
            return Err(unauthenticated());
        }
        check_app(request.app, &app)?;
        let identity =
            SignedContextIdentity::new(SignedActorType::User, claims.sub, app, request.request_id);
        let identity = match claims.device_id {
            Some(device_id) => identity.with_device_id(device_id),
            None => identity,
        };
        Ok(RpcAuthentication::until(identity, claims.exp as u64))
    }
}

fn unverified_application(token: &str) -> Result<String, GatewayError> {
    let payload = token.split('.').nth(1).ok_or_else(unauthenticated)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| unauthenticated())?;
    let claims: TokenClaims = serde_json::from_slice(&bytes).map_err(|_| unauthenticated())?;
    claims
        .app_id
        .filter(|app| !app.is_empty() && app != "*")
        .ok_or_else(unauthenticated)
}

pub struct ApiKeyProvider {
    pub material: Snapshot<HashMap<String, ApiKeyGrant>>,
    pub pepper: ApiKeyPepper,
    pub trusted_proxies: TrustedProxyChain,
}

#[async_trait]
impl AuthProvider for ApiKeyProvider {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        require_audience(&request, Audience::Service)?;
        let material = self.material.require_fresh()?;
        let token =
            ApiKeyToken::parse(bearer(request.headers, 256)?).map_err(|_| unauthenticated())?;
        let grant = material
            .value
            .get(token.key_id())
            .ok_or_else(unauthenticated)?;
        let peer = request
            .source_ip
            .ok_or_else(|| forbidden("API_KEY_SOURCE_REQUIRED"))?;
        let source_ip = self
            .trusted_proxies
            .resolve(peer, single_header(request.headers, "x-forwarded-for")?)
            .map_err(|_| GatewayError::invalid("API_KEY_SOURCE_INVALID"))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|time| i64::try_from(time.as_millis()).ok())
            .ok_or_else(|| unavailable("AUTH_CLOCK_UNAVAILABLE"))?;
        let authorized = grant
            .authorize(
                &token,
                &self.pepper,
                request.app,
                &request.options.permission,
                source_ip,
                now,
            )
            .map_err(|error| match error {
                ApiKeyPolicyError::Forbidden => forbidden("API_KEY_FORBIDDEN"),
                ApiKeyPolicyError::Unauthenticated => unauthenticated(),
                _ => unavailable("AUTH_MATERIAL_INVALID"),
            })?;
        Ok(SignedContextIdentity::new(
            SignedActorType::Service,
            authorized.service_account_id,
            authorized.app_id,
            request.request_id,
        )
        .with_credential_id(authorized.key_id)
        .with_roles(vec![request.options.permission.clone()]))
    }
}

/// Plain key material is supplied by the host after resolving its configuration references.
pub struct Issuer {
    pub kid: String,
    pub public_key: String,
    pub permission_prefixes: Vec<String>,
    pub apps: HashSet<String>,
    pub deployment_scope: bool,
}

struct IssuerGrant {
    permission_prefixes: Vec<String>,
    apps: HashSet<String>,
    deployment_scope: bool,
}

pub struct SignedStaffProvider {
    verifier: SignedContextVerifier,
    issuers: HashMap<String, IssuerGrant>,
}

impl SignedStaffProvider {
    pub fn new(
        issuers: impl IntoIterator<Item = Issuer>,
        audience: &str,
        purpose: &str,
    ) -> Result<Self> {
        let mut keys = KeySet::empty();
        let mut grants = HashMap::new();
        let mut fingerprints = HashSet::new();
        for issuer in issuers {
            ensure!(!grants.contains_key(&issuer.kid), "duplicate staff issuer");
            ensure!(
                fingerprints.insert(public_key_fingerprint(&issuer.public_key)?),
                "staff issuers must use distinct public keys"
            );
            ensure!(
                !issuer.permission_prefixes.is_empty()
                    && issuer
                        .permission_prefixes
                        .iter()
                        .all(|prefix| !prefix.is_empty()
                            && prefix.len() <= 128
                            && prefix.bytes().all(
                                |byte| byte.is_ascii_alphanumeric() || b":._-".contains(&byte)
                            )),
                "invalid issuer permission prefixes"
            );
            ensure!(
                !issuer.apps.contains("*") || issuer.apps.len() == 1,
                "wildcard issuer application must stand alone"
            );
            keys.insert(&issuer.kid, &issuer.public_key)?;
            grants.insert(
                issuer.kid,
                IssuerGrant {
                    permission_prefixes: issuer.permission_prefixes,
                    apps: issuer.apps,
                    deployment_scope: issuer.deployment_scope,
                },
            );
        }
        ensure!(!grants.is_empty(), "at least one staff issuer is required");
        let verifier = SignedContextVerifier::from_key_set(keys).with_scope(audience, purpose)?;
        Ok(Self {
            verifier,
            issuers: grants,
        })
    }
}

#[async_trait]
impl AuthProvider for SignedStaffProvider {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        require_audience(&request, Audience::Staff)?;
        let token = single_header(request.headers, "x-flare-ctx")?
            .filter(|value| value.len() <= 8192)
            .ok_or_else(unauthenticated)?;
        let claims = self
            .verifier
            .verify_http(token, request.method.as_str(), request.path)
            .map_err(|_| unauthenticated())?;
        let issuer = self.issuers.get(&claims.kid).ok_or_else(unauthenticated)?;
        validate_scope(
            request.options,
            claims.actor_type,
            &claims.app_id,
            request.app,
            claims.permission.as_deref(),
        )
        .map_err(GatewayError::from_rpc)?;
        let allowed = match request.options.scope() {
            Scope::App => issuer.apps.contains("*") || issuer.apps.contains(&claims.app_id),
            Scope::Deployment => issuer.deployment_scope && claims.tenant_id.is_none(),
            Scope::Unspecified => false,
        };
        if !allowed
            || !issuer
                .permission_prefixes
                .iter()
                .any(|prefix| request.options.permission.starts_with(prefix))
        {
            return Err(forbidden("ISSUER_SCOPE_DENIED"));
        }
        Ok(SignedContextIdentity {
            actor_type: claims.actor_type,
            actor_id: claims.actor_id,
            app_id: claims.app_id,
            roles: claims.roles,
            credential_id: claims.credential_id,
            request_id: claims.request_id,
            tenant_id: claims.tenant_id,
            tenant_scope: claims.tenant_scope,
            permission: claims.permission,
            perm_version: claims.perm_version,
            additional_staff_permissions: Vec::new(),
            trace_id: claims.trace_id,
            session_id: claims.session_id,
            device_id: claims.device_id,
            reason: claims.reason,
        })
    }
}

fn require_audience(request: &AuthRequest<'_>, audience: Audience) -> Result<(), GatewayError> {
    if request.options.audience() != audience {
        return Err(forbidden("AUTH_AUDIENCE_MISMATCH"));
    }
    Ok(())
}

fn check_app(target: Option<&str>, app: &str) -> Result<(), GatewayError> {
    if target.is_some_and(|target| target != app) {
        return Err(forbidden("APP_SCOPE_DENIED"));
    }
    Ok(())
}

pub fn single_header<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a str>, GatewayError> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| GatewayError::invalid("INVALID_HEADER"))?;
    if values.next().is_some() {
        return Err(GatewayError::invalid("DUPLICATE_HEADER"));
    }
    Ok(value)
}

fn bearer(headers: &HeaderMap, max_bytes: usize) -> Result<&str, GatewayError> {
    single_header(headers, "authorization")?
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, token)| {
            scheme.eq_ignore_ascii_case("bearer")
                && !token.is_empty()
                && token.len() <= max_bytes
                && !token.bytes().any(|byte| byte.is_ascii_whitespace())
        })
        .map(|(_, token)| token)
        .ok_or_else(unauthenticated)
}

fn unauthenticated() -> GatewayError {
    GatewayError::new(
        StatusCode::UNAUTHORIZED,
        "UNAUTHENTICATED",
        "invalid credentials",
    )
}

fn forbidden(reason: &'static str) -> GatewayError {
    GatewayError::new(StatusCode::FORBIDDEN, reason, "credential scope denied")
}

fn unavailable(reason: &'static str) -> GatewayError {
    GatewayError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        reason,
        "authentication unavailable",
    )
}
