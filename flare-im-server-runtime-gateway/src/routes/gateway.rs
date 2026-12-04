use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    response::{IntoResponse, Response},
    routing::get,
};
use flare_grpc_proto::flare::gateway::v1::route::{Audience, Auth, Scope};
use flare_im_server_runtime_infra::auth::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, circuit_breaker::Outcome,
};
use http::StatusCode;
use prometheus::{Encoder, Registry, TextEncoder};
use tokio::{sync::OwnedSemaphorePermit, time::timeout};
use tonic::transport::Channel;
use uuid::Uuid;

use crate::{
    admission::{Budget, Evidence},
    auth::{AuthProvider, AuthRequest, ExchangeRequest, single_header},
    catalog::Catalog,
    context::{STAFF_REAUTH_HEADER, sign_rpc},
    errors::GatewayError,
    routes::passthrough::Passthrough,
    routes::{Binding, HEALTH, METRICS, OPENAPI, Routes},
    transcode,
};

pub struct AudienceConfig {
    pub auth: Arc<dyn AuthProvider>,
    pub signer: SignedContextSigner,
    pub upstreams: HashMap<String, Channel>,
    pub budgets: HashMap<String, Budget>,
}

pub struct Gateway {
    routes: Routes,
    audiences: Vec<Audience>,
    upstream: HashMap<Audience, AudienceConfig>,
    passthrough: Vec<Passthrough>,
    openapi: serde_json::Value,
}

impl Gateway {
    pub fn new(
        routes: Routes,
        upstream: HashMap<Audience, AudienceConfig>,
        mut passthrough: Vec<Passthrough>,
    ) -> Result<Self> {
        let audiences: Vec<_> = upstream.keys().copied().collect();
        ensure!(
            !audiences.contains(&Audience::Unspecified),
            "invalid served audience"
        );
        for binding in routes
            .bindings()
            .iter()
            .filter(|binding| audiences.contains(&binding.options.audience()))
        {
            let config = &upstream[&binding.options.audience()];
            ensure!(
                config.budgets.contains_key(&binding.options.budget),
                "{} is missing its route budget",
                binding.path
            );
            ensure!(
                config
                    .upstreams
                    .contains_key(binding.rpc.parent_service().full_name()),
                "{} is missing an upstream",
                binding.rpc_path()
            );
        }
        passthrough.sort_by(|a, b| {
            b.prefix()
                .len()
                .cmp(&a.prefix().len())
                .then_with(|| a.prefix().cmp(b.prefix()))
        });
        ensure!(
            !passthrough
                .windows(2)
                .any(|pair| pair[0].prefix() == pair[1].prefix()),
            "duplicate passthrough prefix"
        );
        let openapi = Catalog::new(&routes, &audiences)?.openapi().clone();
        Ok(Self {
            routes,
            audiences,
            upstream,
            passthrough,
            openapi,
        })
    }

    /// Extend the served route catalogue with the configured passthrough surface.
    pub fn extend_openapi(
        mut self,
        extend: impl FnOnce(&mut serde_json::Value) -> Result<()>,
    ) -> Result<Self> {
        extend(&mut self.openapi)?;
        Ok(self)
    }

    pub fn router(self) -> Router {
        let gateway = Arc::new(self);
        Router::new()
            .route(HEALTH, get(|| async { "ok" }))
            .route(OPENAPI, get(openapi))
            .fallback(dispatch)
            .with_state(gateway)
    }
}

/// Mount on an independently bound, private listener.
pub fn metrics_router(registry: Registry) -> Router {
    Router::new().route(
        METRICS,
        get(move || {
            let registry = registry.clone();
            async move {
                let encoder = TextEncoder::new();
                let mut body = Vec::new();
                match encoder.encode(&registry.gather(), &mut body) {
                    Ok(()) => ([(http::header::CONTENT_TYPE, encoder.format_type())], body)
                        .into_response(),
                    Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                }
            }
        }),
    )
}

async fn openapi(State(gateway): State<Arc<Gateway>>) -> Json<serde_json::Value> {
    Json(gateway.openapi.clone())
}

async fn dispatch(State(gateway): State<Arc<Gateway>>, request: Request) -> Response {
    let path = request.uri().path();
    let result = if path == METRICS || path == OPENAPI || path == HEALTH {
        Err(not_found())
    } else if let Some((binding, params)) =
        gateway
            .routes
            .find(&gateway.audiences, request.method(), path)
    {
        gateway.forward(binding, params, request).await
    } else if let Some(proxy) = gateway.passthrough.iter().find(|proxy| proxy.matches(path)) {
        proxy.forward(request).await
    } else {
        Err(not_found())
    };
    result.unwrap_or_else(IntoResponse::into_response)
}

impl Gateway {
    async fn forward(
        &self,
        binding: &Binding,
        params: Vec<(String, String)>,
        request: Request,
    ) -> Result<Response, GatewayError> {
        let config = &self.upstream[&binding.options.audience()];
        let budget = &config.budgets[&binding.options.budget];
        let (permit, ticket) = budget.enter()?;
        let response = timeout(
            binding.deadline(),
            Self::forward_rpc(config, binding, &params, request),
        )
        .await;
        let result = match response {
            Ok(Ok(mut response)) => {
                if binding.options.audience() == Audience::Staff || binding.options.auth() == Auth::Public {
                    response.headers_mut().insert(
                        http::header::CACHE_CONTROL,
                        http::HeaderValue::from_static("no-store"),
                    );
                }
                ticket.settle(Outcome::Success);
                return Ok(hold_permit(response, permit));
            }
            Ok(Err(error)) => error,
            Err(_) => GatewayError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "DEADLINE_EXCEEDED",
                "gateway request timed out",
            ),
        };
        ticket.settle(
            if result.status.is_server_error()
                && result.retryable != Some(false)
                && !result.reason.starts_with("AUTH_")
            {
                Outcome::Failure
            } else {
                Outcome::Neutral
            },
        );
        Err(result)
    }

    async fn forward_rpc(
        config: &AudienceConfig,
        binding: &Binding,
        params: &[(String, String)],
        request: Request,
    ) -> Result<Response, GatewayError> {
        let (parts, body) = request.into_parts();
        let source_ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0.ip());
        let target = params
            .iter()
            .find(|(field, _)| field == &binding.options.app_param)
            .map(|(_, app)| app.as_str());
        let request_id = Uuid::new_v4().to_string();
        let mut effective = binding.options.clone();
        effective.permission = binding
            .permission_for(params)
            .ok_or_else(|| GatewayError::invalid("INVALID_PERMISSION_TARGET"))?;
        let evidence = Evidence::read(&parts.headers, &effective)?;
        let identity = if binding.options.auth() == Auth::Public {
            let app = match binding.options.scope() {
                Scope::App => target.ok_or_else(|| GatewayError::invalid("APP_SCOPE_REQUIRED"))?,
                _ => "deployment",
            };
            SignedContextIdentity::new(SignedActorType::Guest, "anonymous", app, &request_id)
        } else {
            config
                .auth
                .authenticate(AuthRequest {
                    options: &effective,
                    method: &parts.method,
                    path: parts.uri.path(),
                    headers: &parts.headers,
                    request_id: &request_id,
                    app: target,
                    captures: params,
                    source_ip,
                })
                .await?
        };
        let data = to_bytes(body, binding.options.max_body_bytes as usize)
            .await
            .map_err(|_| {
                GatewayError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "REQUEST_BODY_TOO_LARGE",
                    "request body rejected",
                )
            })?;
        let message = transcode::decode_request(binding, params, parts.uri.query(), &data)?;
        let exchange = config.auth.exchange_request(ExchangeRequest {
            binding,
            message: &message,
            identity: &identity,
            headers: &parts.headers,
            peer_ip: source_ip,
        })?;
        let mut metadata = sign_rpc(
            &config.signer,
            &effective,
            identity,
            target,
            evidence.audit_reason,
            evidence.idempotency_key,
        )?;
        if effective.staff_reauthentication
            && let Some(proof) = single_header(&parts.headers, STAFF_REAUTH_HEADER)?
        {
            let mut parts = proof.split('.');
            if proof.len() > 8192
                || !(0..3).all(|_| {
                    parts.next().is_some_and(|part| {
                        !part.is_empty()
                            && part
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
                    })
                })
                || parts.next().is_some()
            {
                return Err(GatewayError::invalid("INVALID_STAFF_REAUTHENTICATION"));
            }
            let mut value: tonic::metadata::MetadataValue<_> = proof
                .parse()
                .map_err(|_| GatewayError::invalid("INVALID_STAFF_REAUTHENTICATION"))?;
            value.set_sensitive(true);
            metadata.insert(STAFF_REAUTH_HEADER, value);
        }
        let metadata = exchange_metadata(metadata, exchange)?;
        let upstream = &config.upstreams[binding.rpc.parent_service().full_name()];
        transcode::call(
            binding,
            upstream.clone(),
            message,
            metadata,
            &parts.headers,
            config.auth.as_ref(),
        )
        .await
    }
}

fn exchange_metadata(
    signed: tonic::metadata::MetadataMap,
    exchange: http::HeaderMap,
) -> Result<tonic::metadata::MetadataMap, GatewayError> {
    let mut headers = signed.into_headers();
    if exchange.keys().any(|key| {
        headers.contains_key(key)
            || !key
                .as_str()
                .starts_with(crate::context::EXCHANGE_HEADER_PREFIX)
    }) {
        return Err(GatewayError::invalid("INVALID_EXCHANGE_METADATA"));
    }
    headers.extend(exchange);
    Ok(tonic::metadata::MetadataMap::from_headers(headers))
}

pub(crate) fn hold_permit(response: Response, permit: OwnedSemaphorePermit) -> Response {
    use futures_util::StreamExt;
    let (parts, body) = response.into_parts();
    let stream = body.into_data_stream().map(move |data| {
        let _keep_alive = &permit;
        data
    });
    Response::from_parts(parts, Body::from_stream(stream))
}

fn not_found() -> GatewayError {
    GatewayError::new(StatusCode::NOT_FOUND, "ROUTE_NOT_FOUND", "route not found")
}
