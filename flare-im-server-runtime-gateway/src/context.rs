use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use axum::body::to_bytes;
use flare_im_core_protocol_grpc::flare::gateway::v1::{
    Route,
    route::{Audience, Auth, Requirement, Scope},
};
use flare_im_server_runtime_base::context::Ctx;
use flare_im_server_runtime_infra::auth::{
    SignedActorType, SignedContextClaims, SignedContextIdentity, SignedContextSigner,
    SignedContextVerifier,
};
use flare_im_server_runtime_transport::grpc::middleware::signed_context::{
    SIGNED_CONTEXT_HEADER, VerifiedContext, verify_signed_context_metadata,
};
use http::{HeaderName, Request, Response};
use prost_reflect::DynamicMessage;
use tonic::{Status, body::Body, metadata::MetadataMap};
use tower::{Layer, Service};

use crate::{
    errors::GatewayError,
    routes::{Binding, Routes, string_at},
};

pub use flare_im_server_runtime_infra::auth::{
    INTERNAL_CONTEXT_TTL_SECS, TOKEN_USE_INTERNAL_CONTEXT,
};

pub(crate) fn validate_scope(
    policy: &Route,
    actor: SignedActorType,
    app: &str,
    target: Option<&str>,
    permission: Option<&str>,
) -> Result<(), Status> {
    let guest = actor == SignedActorType::Guest && policy.auth() == Auth::Public;
    let expected = match policy.audience() {
        Audience::User => SignedActorType::User,
        Audience::Service => SignedActorType::Service,
        Audience::Staff => SignedActorType::Staff,
        Audience::Unspecified => return Err(Status::permission_denied("invalid route audience")),
    };
    if !guest && actor != expected {
        return Err(Status::permission_denied("wrong route audience"));
    }
    match policy.scope() {
        Scope::App
            if !app.is_empty()
                && app != "*"
                && (actor != SignedActorType::Staff || app != "deployment")
                && target.is_none_or(|target| target == app) => {}
        Scope::Deployment
            if target.is_none() && (app.is_empty() || (guest && app == "deployment")) => {}
        _ => return Err(Status::permission_denied("application scope mismatch")),
    }
    if !policy.permission.is_empty() && permission != Some(policy.permission.as_str()) {
        return Err(Status::permission_denied("route permission mismatch"));
    }
    Ok(())
}

pub(crate) fn sign_rpc(
    signer: &SignedContextSigner,
    policy: &Route,
    mut identity: SignedContextIdentity,
    target_app: Option<&str>,
    reason: Option<String>,
    key: Option<String>,
) -> Result<MetadataMap, GatewayError> {
    validate_scope(
        policy,
        identity.actor_type,
        &identity.app_id,
        target_app,
        route_permission(
            identity.actor_type,
            identity.permission.as_deref(),
            &identity.roles,
        ),
    )
    .map_err(GatewayError::from_rpc)?;
    if identity.actor_type == SignedActorType::Staff {
        identity.permission = (!policy.permission.is_empty()).then(|| policy.permission.clone());
        if let Some(signed) = &identity.reason {
            if reason.as_ref().is_some_and(|reason| reason != signed) {
                return Err(GatewayError::invalid("AUDIT_REASON_MISMATCH"));
            }
        } else {
            identity.reason = reason;
        }
        if policy.audit_reason() == Requirement::Required && identity.reason.is_none() {
            return Err(GatewayError::invalid("AUDIT_REASON_REQUIRED"));
        }
    }
    let internal = || GatewayError::from_rpc(Status::internal("context signing failed"));
    let token = signer.sign(&identity).map_err(|_| internal())?;
    let mut metadata = MetadataMap::new();
    metadata.insert(
        SIGNED_CONTEXT_HEADER,
        token.parse().map_err(|_| internal())?,
    );
    if let Some(key) = key {
        metadata.insert("idempotency-key", key.parse().map_err(|_| internal())?);
    }
    Ok(metadata)
}

pub(crate) fn is_identity_header(name: &HeaderName) -> bool {
    let name = name.as_str();
    matches!(
        name,
        "authorization"
            | "cookie"
            | "forwarded"
            | "x-user-id"
            | "x-app-id"
            | "x-device-id"
            | "x-session-id"
            | "x-request-id"
            | "x-credential-id"
            | "x-audit-reason"
            | "x-api-key"
            | "x-app-secret"
    ) || name.starts_with("x-flare-")
        || name.starts_with("x-actor-")
        || name.starts_with("x-staff-")
        || name.starts_with("x-forwarded-")
        || name.starts_with(EXCHANGE_HEADER_PREFIX)
}

/// Host-provided credential exchange metadata. Only explicitly selected RPCs keep it.
pub const EXCHANGE_HEADER_PREFIX: &str = "x-gateway-exchange-";

pub(crate) const STAFF_REAUTH_HEADER: &str = "x-flare-staff-reauth";

/// Install on a tonic service whose exposed methods are described by this table.
/// It reads the URI from the transport and, when applicable, checks the request's
/// decoded application field before the generated service can invoke a handler.
#[derive(Clone)]
pub struct RpcContextLayer {
    routes: std::sync::Arc<HashMap<String, Vec<Binding>>>,
    verifier: SignedContextVerifier,
    max_message_bytes: usize,
    exchange_rpcs: std::sync::Arc<std::collections::HashSet<String>>,
}

impl RpcContextLayer {
    pub fn new(routes: &Routes, verifier: SignedContextVerifier, max_message_bytes: usize) -> Self {
        let mut by_rpc: HashMap<String, Vec<Binding>> = HashMap::new();
        for binding in routes.bindings() {
            by_rpc
                .entry(binding.rpc_path())
                .or_default()
                .push(binding.clone());
        }
        Self {
            routes: std::sync::Arc::new(by_rpc),
            verifier,
            max_message_bytes,
            exchange_rpcs: Default::default(),
        }
    }

    pub fn with_exchange_rpcs(mut self, paths: impl IntoIterator<Item = String>) -> Self {
        self.exchange_rpcs = std::sync::Arc::new(paths.into_iter().collect());
        self
    }
}

impl<S> Layer<S> for RpcContextLayer {
    type Service = RpcContextService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RpcContextService {
            inner,
            layer: self.clone(),
        }
    }
}

#[derive(Clone)]
pub struct RpcContextService<S> {
    inner: S,
    layer: RpcContextLayer,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for RpcContextService<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<Request<Body>> for RpcContextService<S>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let replacement = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, replacement);
        let layer = self.layer.clone();
        Box::pin(async move {
            match layer.authorize(request).await {
                Ok(request) => inner.call(request).await,
                Err(status) => Ok(status.into_http()),
            }
        })
    }
}

impl RpcContextLayer {
    async fn authorize(&self, request: Request<Body>) -> Result<Request<Body>, Status> {
        let bindings = self
            .routes
            .get(request.uri().path())
            .ok_or_else(|| Status::permission_denied("RPC is outside the gateway contract"))?;
        let allow_exchange = self.exchange_rpcs.contains(request.uri().path());
        let (mut parts, mut body) = request.into_parts();
        let metadata = MetadataMap::from_headers(parts.headers.clone());
        let ctx: Ctx = verify_signed_context_metadata(&metadata, &self.verifier)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .ok_or_else(|| Status::unauthenticated("signed context required"))?;
        let input = if bindings.iter().any(|binding| {
            !binding.options.app_param.is_empty() || binding.permission.is_template()
        }) {
            let bytes = to_bytes(
                axum::body::Body::new(body),
                self.max_message_bytes.saturating_add(5),
            )
            .await
            .map_err(|_| Status::resource_exhausted("gRPC request exceeds maximum size"))?;
            let input = decode_frame(&bindings[0], &bytes)?;
            body = Body::new(axum::body::Body::from(bytes));
            Some(input)
        } else {
            None
        };
        let app_target = |binding: &Binding| {
            input
                .as_ref()
                .and_then(|input| string_at(input, &binding.options.app_param))
                .filter(|app| !app.is_empty())
        };
        if bindings
            .iter()
            .filter_map(app_target)
            .any(|app| app != claims.app_id)
        {
            return Err(Status::permission_denied("application scope mismatch"));
        }
        let admitted = bindings.iter().find(|binding| {
            let target = app_target(binding);
            let Some(permission) = binding
                .permission
                .resolve(|name| input.as_ref().and_then(|input| string_at(input, name)))
            else {
                return false;
            };
            let mut policy = binding.options.clone();
            policy.permission = permission;
            (policy.app_param.is_empty() || target.is_some())
                && authorize_claims(&policy, claims, target.as_deref()).is_ok()
        });
        let Some(admitted) = admitted else {
            return Err(Status::permission_denied(
                "signed context does not authorize this RPC",
            ));
        };
        let stripped: Vec<_> = parts
            .headers
            .keys()
            .filter(|name| {
                is_identity_header(name)
                    && !(name.as_str() == STAFF_REAUTH_HEADER
                        && admitted.options.staff_reauthentication)
                    && !(allow_exchange && name.as_str().starts_with(EXCHANGE_HEADER_PREFIX))
            })
            .cloned()
            .collect();
        for name in stripped {
            parts.headers.remove(name);
        }
        parts.extensions.insert(ctx);
        Ok(Request::from_parts(parts, body))
    }
}

fn decode_frame(binding: &Binding, bytes: &[u8]) -> Result<DynamicMessage, Status> {
    let invalid = || Status::invalid_argument("invalid uncompressed unary gRPC frame");
    let prefix: [u8; 5] = bytes
        .get(..5)
        .ok_or_else(invalid)?
        .try_into()
        .map_err(|_| invalid())?;
    let size = u32::from_be_bytes([prefix[1], prefix[2], prefix[3], prefix[4]]) as usize;
    if prefix[0] != 0 || size != bytes.len() - prefix.len() {
        return Err(invalid());
    }
    DynamicMessage::decode(binding.rpc.input(), &bytes[5..]).map_err(|_| invalid())
}

fn authorize_claims(
    policy: &Route,
    claims: &SignedContextClaims,
    app: Option<&str>,
) -> Result<(), Status> {
    validate_scope(
        policy,
        claims.actor_type,
        &claims.app_id,
        app,
        route_permission(
            claims.actor_type,
            claims.permission.as_deref(),
            &claims.roles,
        ),
    )?;
    if policy.audit_reason() == Requirement::Required && claims.reason.is_none() {
        return Err(Status::permission_denied("signed audit reason required"));
    }
    Ok(())
}

fn route_permission<'a>(
    actor: SignedActorType,
    permission: Option<&'a str>,
    roles: &'a [String],
) -> Option<&'a str> {
    if actor == SignedActorType::Service {
        return match roles {
            [scope] => Some(scope.as_str()),
            _ => None,
        };
    }
    permission
}
