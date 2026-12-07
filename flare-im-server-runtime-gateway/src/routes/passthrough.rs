use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use axum::{
    body::to_bytes,
    extract::{ConnectInfo, Request},
    response::{IntoResponse, Response},
};
use flare_im_core_protocol_grpc::flare::gateway::v1::route::Audience;
use flare_im_server_runtime_infra::auth::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, circuit_breaker::Outcome,
};
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, StatusCode,
    header::{AUTHORIZATION, CONNECTION},
};
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use reqwest::{
    Url,
    dns::{Addrs, Name, Resolve, Resolving},
};
use tokio::time::{Instant, timeout};

use crate::{
    admission::Budget,
    context::is_identity_header,
    errors::GatewayError,
    routes::{Template, gateway::hold_permit},
};

const MAX_CACHE_ENTRIES: usize = 1024;
const MAX_TOKEN_CACHE_AGE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
pub enum CredentialMode {
    None,
    Delegated,
}

pub struct PassthroughConfig {
    pub audience: Audience,
    pub namespace: String,
    pub prefix: String,
    pub upstream: Url,
    pub upstream_prefix: String,
    pub credential: CredentialMode,
    pub allow_private_upstream: bool,
    pub request_headers: HashSet<HeaderName>,
    pub response_headers: HashSet<HeaderName>,
    pub max_body_bytes: usize,
    pub timeout: Duration,
}

pub struct PassthroughRequest<'a> {
    pub audience: Audience,
    pub method: &'a Method,
    pub canonical_path: &'a str,
    pub path_params: &'a [(String, String)],
    pub headers: &'a HeaderMap,
    pub source_ip: Option<IpAddr>,
}

#[allow(
    clippy::double_must_use,
    reason = "async-trait annotates boxed futures"
)]
#[async_trait]
pub trait PassthroughAuth: Send + Sync {
    async fn authorize(
        &self,
        request: PassthroughRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError>;
}

#[allow(
    clippy::double_must_use,
    reason = "async-trait annotates boxed futures"
)]
#[async_trait]
pub trait DelegatedTokenIssuer: Send + Sync {
    /// Obtain the credential from the identity owner through its RPC.
    async fn issue(
        &self,
        principal: &SignedContextIdentity,
        namespace: &str,
    ) -> Result<DelegatedToken, GatewayError>;
}

pub struct DelegatedToken {
    pub token: String,
    pub valid_for: Duration,
}

struct CachedToken {
    value: HeaderValue,
    expires: Instant,
}

pub struct Passthrough {
    config: PassthroughConfig,
    template: Option<Template>,
    client: reqwest::Client,
    auth: Arc<dyn PassthroughAuth>,
    issuer: Option<Arc<dyn DelegatedTokenIssuer>>,
    staff_signer: Option<SignedContextSigner>,
    budget: Budget,
    max_response_bytes: usize,
    cache: Mutex<HashMap<(String, String), CachedToken>>,
}

impl Passthrough {
    pub fn new(
        config: PassthroughConfig,
        auth: Arc<dyn PassthroughAuth>,
        issuer: Option<Arc<dyn DelegatedTokenIssuer>>,
        staff_signer: Option<SignedContextSigner>,
        budget: Budget,
    ) -> Result<Self> {
        ensure!(
            config.audience != Audience::Unspecified
                && config.max_body_bytes > 0
                && !config.timeout.is_zero(),
            "invalid passthrough audience, timeout or size"
        );
        ensure!(
            matches!(config.upstream.scheme(), "http" | "https")
                && config.upstream.host().is_some()
                && config.upstream.username().is_empty()
                && config.upstream.password().is_none()
                && config.upstream.path() == "/"
                && config.upstream.query().is_none()
                && config.upstream.fragment().is_none(),
            "passthrough upstream must be a fixed HTTP origin"
        );
        ensure!(
            valid_prefix(&config.prefix)
                && (config.upstream_prefix.is_empty() || valid_prefix(&config.upstream_prefix)),
            "invalid passthrough prefix"
        );
        ensure!(
            matches!(config.credential, CredentialMode::Delegated) == issuer.is_some(),
            "delegated routes require an issuer"
        );
        ensure!(
            issuer.is_none()
                || (config.audience == Audience::User
                    && !config.namespace.is_empty()
                    && config.upstream.scheme() == "https"),
            "delegated routes require a user audience, namespace and HTTPS"
        );
        ensure!(
            staff_signer.is_none() || config.audience == Audience::Staff,
            "only staff routes can sign a staff request"
        );
        if let Some(host) = config.upstream.host_str() {
            let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
            ensure!(
                ip.is_err() || config.allow_private_upstream || ip.is_ok_and(public_ip),
                "private passthrough upstream requires explicit permission"
            );
        }
        let template = if config.prefix.contains(['{', '}']) {
            ensure!(
                config.audience == Audience::Staff,
                "only staff routes may capture passthrough path fields"
            );
            Some(Template::parse(&format!(
                "{}/{{__tail=**}}",
                config.prefix
            ))?)
        } else {
            None
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .dns_resolver(Arc::new(OriginResolver {
                allow_private: config.allow_private_upstream,
            }))
            .timeout(config.timeout)
            .build()?;
        Ok(Self {
            max_response_bytes: config.max_body_bytes,
            config,
            template,
            client,
            auth,
            issuer,
            staff_signer,
            budget,
            cache: Mutex::new(HashMap::new()),
        })
    }

    pub fn with_max_response_bytes(mut self, limit: usize) -> Result<Self> {
        ensure!(limit > 0, "invalid passthrough response limit");
        self.max_response_bytes = limit;
        Ok(self)
    }

    pub fn prefix(&self) -> &str {
        &self.config.prefix
    }

    pub fn matches(&self, path: &str) -> bool {
        if let Some(template) = &self.template {
            return template.bind(path, self.config.audience).is_some();
        }
        path.strip_prefix(self.prefix())
            .is_some_and(|tail| tail.is_empty() || tail.starts_with('/'))
    }

    pub(crate) async fn forward(&self, request: Request) -> Result<Response, GatewayError> {
        let (permit, ticket) = self.budget.enter()?;
        let result = timeout(self.config.timeout, self.exchange(request))
            .await
            .unwrap_or_else(|_| {
                Err(GatewayError::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "DEADLINE_EXCEEDED",
                    "upstream request timed out",
                ))
            });
        let outcome = match &result {
            Ok(response) if response.status().is_server_error() => Outcome::Failure,
            Ok(_) => Outcome::Success,
            Err(error)
                if error.reason == "UPSTREAM_UNAVAILABLE"
                    || error.status == StatusCode::GATEWAY_TIMEOUT =>
            {
                Outcome::Failure
            }
            Err(_) => Outcome::Neutral,
        };
        ticket.settle(outcome);
        result.map(|response| hold_permit(response, permit))
    }

    async fn exchange(&self, request: Request) -> Result<Response, GatewayError> {
        let (parts, body) = request.into_parts();
        let (uri, path_params) = self.resolve_target(&parts.uri)?;
        let identity = self
            .auth
            .authorize(PassthroughRequest {
                audience: self.config.audience,
                method: &parts.method,
                canonical_path: uri.path(),
                path_params: &path_params,
                headers: &parts.headers,
                source_ip: parts
                    .extensions
                    .get::<ConnectInfo<SocketAddr>>()
                    .map(|peer| peer.0.ip()),
            })
            .await?;
        let expected = match self.config.audience {
            Audience::User => SignedActorType::User,
            Audience::Service => SignedActorType::Service,
            Audience::Staff => SignedActorType::Staff,
            Audience::Unspecified => return Err(denied()),
        };
        if identity.actor_type != expected {
            return Err(denied());
        }
        let mut headers = copied_headers(&parts.headers, &self.config.request_headers, true);
        if let Some(issuer) = &self.issuer {
            headers.insert(
                AUTHORIZATION,
                self.delegated(issuer.as_ref(), &identity).await?,
            );
        }
        if let Some(signer) = &self.staff_signer {
            if let Some(reason) = &identity.reason {
                let encoded = utf8_percent_encode(reason, NON_ALPHANUMERIC).to_string();
                headers.insert(
                    "x-audit-reason",
                    HeaderValue::from_str(&encoded).map_err(|_| denied())?,
                );
            }
            let signed = signer
                .sign_http(&identity, parts.method.as_str(), uri.path())
                .map_err(|_| unavailable())?;
            headers.insert(
                "x-flare-ctx",
                HeaderValue::from_str(&signed).map_err(|_| unavailable())?,
            );
        }
        let body = to_bytes(body, self.config.max_body_bytes)
            .await
            .map_err(|_| {
                GatewayError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "REQUEST_BODY_TOO_LARGE",
                    "request body rejected",
                )
            })?;
        let mut upstream = self
            .client
            .request(parts.method, uri)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| unavailable())?;
        let status = upstream.status();
        let headers = copied_headers(upstream.headers(), &self.config.response_headers, false);
        let mut body = Vec::new();
        while let Some(chunk) = upstream.chunk().await.map_err(|_| unavailable())? {
            if chunk.len() > self.max_response_bytes.saturating_sub(body.len()) {
                return Err(unavailable());
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, headers, body).into_response())
    }

    fn resolve_target(
        &self,
        uri: &http::Uri,
    ) -> Result<(Url, Vec<(String, String)>), GatewayError> {
        let path = uri.path();
        let (tail, params) = if let Some(template) = &self.template {
            let mut params = template
                .bind(path, self.config.audience)
                .ok_or_else(denied)?;
            let matched = template
                .regex
                .captures(path)
                .and_then(|captures| captures.get(template.fields.len()))
                .ok_or_else(denied)?;
            // Preserve URL encoding and the slash separating the prefix from its suffix.
            params.pop();
            (&path[matched.start() - 1..], params)
        } else {
            (
                path.strip_prefix(self.prefix()).ok_or_else(denied)?,
                Vec::new(),
            )
        };
        if !safe_path(tail) {
            return Err(GatewayError::invalid("INVALID_PASSTHROUGH_PATH"));
        }
        let origin = self.config.upstream.origin().ascii_serialization();
        let path = format!("{}{}", self.config.upstream_prefix, tail);
        let mut url = Url::parse(&format!("{origin}{path}")).map_err(|_| denied())?;
        if url.origin() != self.config.upstream.origin() {
            return Err(denied());
        }
        url.set_query(uri.query());
        Ok((url, params))
    }

    async fn delegated(
        &self,
        issuer: &dyn DelegatedTokenIssuer,
        identity: &SignedContextIdentity,
    ) -> Result<HeaderValue, GatewayError> {
        // Each group is one namespace. IDs are scoped to the application.
        let key = (identity.app_id.clone(), identity.actor_id.clone());
        let at = Instant::now();
        if let Some(value) = self
            .cache
            .lock()
            .map_err(|_| unavailable())?
            .get(&key)
            .filter(|entry| entry.expires > at)
            .map(|entry| entry.value.clone())
        {
            return Ok(value);
        }
        let token = issuer.issue(identity, &self.config.namespace).await?;
        if token.token.is_empty()
            || token.token.len() > 8192
            || !token.token.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(unavailable());
        }
        let expires = at + MAX_TOKEN_CACHE_AGE.min(token.valid_for);
        if expires <= Instant::now() {
            return Err(unavailable());
        }
        let mut value =
            HeaderValue::from_str(&format!("Bearer {}", token.token)).map_err(|_| unavailable())?;
        value.set_sensitive(true);
        let mut cache = self.cache.lock().map_err(|_| unavailable())?;
        cache.retain(|_, entry| entry.expires > Instant::now());
        if cache.len() < MAX_CACHE_ENTRIES {
            cache.insert(
                key,
                CachedToken {
                    value: value.clone(),
                    expires,
                },
            );
        }
        Ok(value)
    }
}

fn valid_prefix(value: &str) -> bool {
    value.starts_with('/') && value.len() > 1 && !value.ends_with('/') && safe_path(value)
}

fn safe_path(path: &str) -> bool {
    path.split('/').all(|segment| {
        percent_decode_str(segment)
            .decode_utf8()
            .is_ok_and(|decoded| {
                !matches!(decoded.as_ref(), "." | "..")
                    && !decoded.contains(['/', '\\', '?', '#', '%'])
                    && !decoded.chars().any(char::is_control)
            })
    })
}

fn copied_headers(headers: &HeaderMap, allow: &HashSet<HeaderName>, request: bool) -> HeaderMap {
    let connection: HashSet<_> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    let mut permitted = HeaderMap::new();
    for (name, value) in headers {
        if allow.contains(name)
            && !connection.contains(name)
            && !hop_header(name)
            && (!request || !is_identity_header(name))
        {
            permitted.append(name.clone(), value.clone());
        }
    }
    permitted
}

fn hop_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
    )
}

struct OriginResolver {
    allow_private: bool,
}

impl Resolve for OriginResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let name = name.as_str().to_owned();
        let allow_private = self.allow_private;
        Box::pin(async move {
            let addresses: Vec<_> = tokio::net::lookup_host((name, 0))
                .await?
                .filter(|address| allow_private || public_ip(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(std::io::Error::other("no permitted upstream address").into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || a == 0
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 198 && matches!(b, 18 | 19))
                || (a == 192 && b == 0 && c == 0))
        }
        IpAddr::V6(ip) => {
            let [first, second, ..] = ip.segments();
            (0x2000..0x4000).contains(&first)
                && first != 0x2002
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
        }
    }
}

fn denied() -> GatewayError {
    GatewayError::new(
        StatusCode::FORBIDDEN,
        "PASSTHROUGH_DENIED",
        "upstream request denied",
    )
}

fn unavailable() -> GatewayError {
    GatewayError::new(
        StatusCode::BAD_GATEWAY,
        "UPSTREAM_UNAVAILABLE",
        "upstream request failed",
    )
}
