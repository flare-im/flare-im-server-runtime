use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    response::{IntoResponse, Response},
    routing::get,
};
use flare_grpc_proto::flare::gateway::v1::route::{
    Audience, Auth, Kind, Response as ResponseMode, Scope,
};
use flare_im_server_runtime_infra::auth::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, circuit_breaker::Outcome,
};
use http::StatusCode;
use prometheus::{Encoder, Registry, TextEncoder};
use tokio::{sync::OwnedSemaphorePermit, time::timeout};
use tonic::{body::Body as GrpcBody, client::GrpcService, transport::Channel};
use uuid::Uuid;

use crate::{
    admission::{Budget, Evidence},
    auth::{AuthProvider, AuthRequest, ExchangeRequest, single_header},
    catalog::Catalog,
    context::{STAFF_REAUTH_HEADER, sign_rpc},
    errors::GatewayError,
    routes::passthrough::Passthrough,
    routes::{Binding, HEALTH, METRICS, OPENAPI, Routes, string_at},
    transcode,
};

pub struct AudienceConfig<T = Channel> {
    pub auth: Arc<dyn AuthProvider>,
    pub signer: SignedContextSigner,
    pub upstreams: HashMap<String, T>,
    pub budgets: HashMap<String, Budget>,
}

pub struct Gateway<T = Channel> {
    routes: Routes,
    audiences: Vec<Audience>,
    upstream: HashMap<Audience, AudienceConfig<T>>,
    passthrough: Vec<Passthrough>,
    openapi: serde_json::Value,
    data_error_code: fn(&GatewayError) -> &str,
}

impl Gateway {
    pub fn new(
        routes: Routes,
        upstream: HashMap<Audience, AudienceConfig>,
        passthrough: Vec<Passthrough>,
    ) -> Result<Self> {
        Self::with_transport(routes, upstream, passthrough)
    }
}

impl<T> Gateway<T>
where
    T: GrpcService<GrpcBody, ResponseBody = GrpcBody> + Clone + Send + Sync + 'static,
    T::Future: Send,
{
    pub fn with_transport(
        routes: Routes,
        upstream: HashMap<Audience, AudienceConfig<T>>,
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
            data_error_code: |error| &error.reason,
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

    /// Select the published error codes for data-envelope routes.
    pub fn with_data_error_code(mut self, code: fn(&GatewayError) -> &str) -> Self {
        self.data_error_code = code;
        self
    }

    pub fn router(self) -> Router {
        let gateway = Arc::new(self);
        Router::new()
            .route(HEALTH, get(|| async { "ok" }))
            .route(OPENAPI, get(openapi::<T>))
            .fallback(dispatch::<T>)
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

async fn openapi<T>(State(gateway): State<Arc<Gateway<T>>>) -> Json<serde_json::Value> {
    Json(gateway.openapi.clone())
}

async fn dispatch<T>(State(gateway): State<Arc<Gateway<T>>>, request: Request) -> Response
where
    T: GrpcService<GrpcBody, ResponseBody = GrpcBody> + Clone + Send + Sync + 'static,
    T::Future: Send,
{
    let path = request.uri().path();
    let result = if path == METRICS || path == OPENAPI || path == HEALTH {
        Err(not_found())
    } else if let Some((binding, params)) =
        gateway
            .routes
            .find(&gateway.audiences, request.method(), path)
    {
        let result = gateway.forward(binding, params, request).await;
        if binding.options.response() == ResponseMode::DataJson {
            return private_data_response(result, gateway.data_error_code);
        }
        result
    } else if let Some(proxy) = gateway.passthrough.iter().find(|proxy| proxy.matches(path)) {
        proxy.forward(request).await
    } else if gateway.audiences == [Audience::Service] {
        let methods = gateway.routes.bindings().iter().filter(|binding| {
            binding.options.audience() == Audience::Service
                && binding.template.bind(path, Audience::Service).is_some()
        });
        if methods.count() > 0 {
            return private_data_response(
                Err(GatewayError::new(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "METHOD_NOT_ALLOWED",
                    "method not allowed for route",
                )),
                gateway.data_error_code,
            );
        }
        return private_data_response(Err(not_found()), gateway.data_error_code);
    } else {
        Err(not_found())
    };
    result.unwrap_or_else(IntoResponse::into_response)
}

fn private_data_response(
    result: Result<Response, GatewayError>,
    code: fn(&GatewayError) -> &str,
) -> Response {
    use http::header;
    let mut response = match result {
        Ok(response) => response,
        Err(error) => {
            let retry_after = error.retry_after_secs;
            let mut response = (
                error.status,
                Json(serde_json::json!({"error": {"code": code(&error)}})),
            )
                .into_response();
            if let Some(seconds) = retry_after {
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, http::HeaderValue::from(seconds));
            }
            response
        }
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    response
        .headers_mut()
        .insert(header::PRAGMA, http::HeaderValue::from_static("no-cache"));
    response
}

impl<T> Gateway<T>
where
    T: GrpcService<GrpcBody, ResponseBody = GrpcBody> + Clone + Send + Sync + 'static,
    T::Future: Send,
{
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
                if no_store(binding, &response) {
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
        config: &AudienceConfig<T>,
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
        let admission = AuthRequest {
            options: &effective,
            method: &parts.method,
            path: parts.uri.path(),
            headers: &parts.headers,
            request_id: &request_id,
            app: target,
            captures: params,
            source_ip,
        };
        let authenticated = if binding.options.auth() == Auth::Public {
            config.auth.admit_public(admission)?;
            None
        } else {
            Some(config.auth.authenticate(admission).await?)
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
        let mut message = transcode::decode_request(binding, params, parts.uri.query(), &data)?;
        let body_app = if target.is_none() && !effective.app_param.is_empty() {
            let raw = string_at(&message, &effective.app_param)
                .ok_or_else(|| GatewayError::invalid("APP_SCOPE_REQUIRED"))?;
            let app = config.auth.admit_public_app(raw).await?;
            if app.is_empty() {
                return Err(GatewayError::invalid("APP_SCOPE_REQUIRED"));
            }
            message.set_field_by_name(
                &effective.app_param,
                prost_reflect::Value::String(app.clone()),
            );
            Some(app)
        } else {
            None
        };
        let target = target.or(body_app.as_deref());
        let identity = match authenticated {
            Some(identity) => identity,
            None => {
                let app = match effective.scope() {
                    Scope::App => {
                        target.ok_or_else(|| GatewayError::invalid("APP_SCOPE_REQUIRED"))?
                    }
                    _ => "deployment",
                };
                SignedContextIdentity::new(SignedActorType::Guest, "anonymous", app, &request_id)
            }
        };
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
        attach_staff_proof(
            effective.staff_reauthentication,
            &parts.headers,
            &mut metadata,
        )?;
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

fn attach_staff_proof(
    enabled: bool,
    headers: &http::HeaderMap,
    metadata: &mut tonic::metadata::MetadataMap,
) -> Result<(), GatewayError> {
    if enabled && let Some(proof) = single_header(headers, STAFF_REAUTH_HEADER)? {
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
    Ok(())
}

fn no_store(binding: &Binding, response: &Response) -> bool {
    if binding.options.audience() == Audience::Staff {
        return true;
    }
    if binding.options.auth() != Auth::Public {
        return false;
    }
    // The owner of a public binary read may opt in to explicit caching.
    binding.options.kind() != Kind::Query
        || binding.options.response() != ResponseMode::HttpBody
        || !response.headers().contains_key(http::header::CACHE_CONTROL)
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
