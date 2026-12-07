use std::{convert::Infallible, net::SocketAddr};

use flare_im_core_protocol_grpc::flare::gateway::v1::{
    GatewayAuthCheck, GatewayAuthSummary, GatewayCapabilities, GatewayConfigSummary, GatewayHealth,
    GatewayListenerSummary, GatewayRoute, GatewayRoutes, GatewayUpstream, GatewayUpstreams,
    gateway_inspect_service_server::{GatewayInspectService, GatewayInspectServiceServer},
    route::{Audience, Auth, Kind},
};
use flare_im_server_runtime_base::context::Ctx;
use flare_im_server_runtime_infra::auth::SignedContextVerifier;
use flare_im_server_runtime_transport::grpc::middleware::signed_context::VerifiedContext;
use hyper_util::rt::TokioIo;
use tokio::{io::DuplexStream, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint, Server},
};
use tower::{Layer, service_fn};

use super::Routes;
use crate::context::RpcContextLayer;

pub const INSPECT_SERVICE: &str = "flare.gateway.v1.GatewayInspectService";

pub struct InspectionConfig {
    pub service: &'static str,
    pub listen: SocketAddr,
    pub request_timeout_secs: u64,
    pub max_body_size: u64,
    pub issuer_count: u32,
}

struct InspectionState {
    config: InspectionConfig,
    routes: Vec<GatewayRoute>,
    upstreams: Vec<GatewayUpstream>,
    descriptor_sha256: String,
}

#[derive(Clone)]
struct Inspector(std::sync::Arc<InspectionState>);

/// Connect the generated service over a bounded in-process duplex stream.
/// There is no operating-system socket and no alternate HTTP mount.
pub fn inspection_channel(
    routes: &Routes,
    config: InspectionConfig,
    upstreams: impl IntoIterator<Item = GatewayUpstream>,
    verifier: SignedContextVerifier,
) -> Channel {
    let state = std::sync::Arc::new(InspectionState {
        config,
        routes: routes
            .bindings()
            .iter()
            .filter(|binding| binding.options.audience() == Audience::Staff)
            .map(|binding| GatewayRoute {
                method: binding.method.to_string(),
                path: binding.path.to_owned(),
                category: binding.options.budget.clone(),
                auth_required: binding.options.auth() == Auth::Required,
                admin_required: true,
                write: binding.options.kind() == Kind::Command,
                downstream: binding.rpc.parent_service().full_name().to_owned(),
                status: "available".into(),
            })
            .collect(),
        upstreams: upstreams
            .into_iter()
            .map(|mut upstream| {
                upstream.route = redact_origin(&upstream.route).unwrap_or_default();
                upstream.static_fallback =
                    upstream.static_fallback.as_deref().and_then(redact_origin);
                upstream
            })
            .collect(),
        descriptor_sha256: routes
            .digest()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    });
    let layer = RpcContextLayer::new(routes, verifier, 1024);
    let service = layer.layer(GatewayInspectServiceServer::new(Inspector(state)));
    let (connect, connections) = mpsc::channel::<Result<DuplexStream, Infallible>>(4);
    tokio::spawn(async move {
        if let Err(error) = Server::builder()
            .add_service(service)
            .serve_with_incoming(ReceiverStream::new(connections))
            .await
        {
            tracing::warn!(%error, "gateway inspection service stopped");
        }
    });
    Endpoint::from_static("http://inspect.invalid").connect_with_connector_lazy(service_fn(
        move |_| {
            let connect = connect.clone();
            async move {
                let (client, server) = tokio::io::duplex(64 * 1024);
                connect
                    .send(Ok(server))
                    .await
                    .map_err(|_| std::io::Error::other("inspection channel closed"))?;
                Ok::<_, std::io::Error>(TokioIo::new(client))
            }
        },
    ))
}

fn redact_origin(value: &str) -> Option<String> {
    let uri: http::Uri = value.parse().ok()?;
    let scheme = uri
        .scheme_str()
        .filter(|scheme| matches!(*scheme, "http" | "https" | "discovery"))?;
    let authority = uri.authority()?;
    // Only a host and optional port. Never echo credentials or a URL tail.
    if authority.as_str().contains('@') {
        return None;
    }
    let host = authority.host();
    let port = authority
        .port_u16()
        .map(|port| format!(":{port}"))
        .unwrap_or_default();
    Some(format!("{scheme}://{host}{port}"))
}

#[tonic::async_trait]
impl GatewayInspectService for Inspector {
    async fn check_auth(&self, request: Request<()>) -> Result<Response<GatewayAuthCheck>, Status> {
        let context = request
            .extensions()
            .get::<Ctx>()
            .ok_or_else(|| Status::unauthenticated("staff context required"))?;
        let claims = context
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .ok_or_else(|| Status::unauthenticated("staff context required"))?;
        Ok(Response::new(GatewayAuthCheck {
            user_id: claims.actor_id.clone(),
            app_id: claims.app_id.clone(),
            actor_id: Some(claims.actor_id.clone()),
            tenant_id: claims.tenant_id.clone(),
            permission: claims.permission.clone(),
            request_id: claims.request_id.clone(),
            trace_id: claims.trace_id.clone().unwrap_or_default(),
            scopes: claims.permission.iter().cloned().collect(),
        }))
    }

    async fn get_capabilities(
        &self,
        _: Request<()>,
    ) -> Result<Response<GatewayCapabilities>, Status> {
        Ok(Response::new(GatewayCapabilities {
            admin_api_version: "v1".into(),
            service: self.0.config.service.into(),
            descriptor_sha256: self.0.descriptor_sha256.clone(),
        }))
    }

    async fn check_health(&self, _: Request<()>) -> Result<Response<GatewayHealth>, Status> {
        Ok(Response::new(GatewayHealth {
            service: self.0.config.service.into(),
            status: "ok".into(),
            boundary: "management".into(),
            admin_api_version: "v1".into(),
            route_count: self.0.routes.len().try_into().unwrap_or(u32::MAX),
            upstream_count: self.0.upstreams.len().try_into().unwrap_or(u32::MAX),
        }))
    }

    async fn list_upstreams(&self, _: Request<()>) -> Result<Response<GatewayUpstreams>, Status> {
        Ok(Response::new(GatewayUpstreams {
            upstreams: self.0.upstreams.clone(),
        }))
    }

    async fn list_routes(&self, _: Request<()>) -> Result<Response<GatewayRoutes>, Status> {
        Ok(Response::new(GatewayRoutes {
            routes: self.0.routes.clone(),
        }))
    }

    async fn get_config(&self, _: Request<()>) -> Result<Response<GatewayConfigSummary>, Status> {
        let config = &self.0.config;
        Ok(Response::new(GatewayConfigSummary {
            server: Some(GatewayListenerSummary {
                bind: config.listen.ip().to_string(),
                port: u32::from(config.listen.port()),
                timeout_secs: config.request_timeout_secs,
                max_body_size: config.max_body_size,
            }),
            grpc: Some(GatewayUpstreams {
                upstreams: self
                    .0
                    .upstreams
                    .iter()
                    .map(|upstream| GatewayUpstream {
                        name: upstream.name.clone(),
                        connect_timeout_secs: upstream.connect_timeout_secs,
                        request_timeout_secs: upstream.request_timeout_secs,
                        ..Default::default()
                    })
                    .collect(),
            }),
            auth: Some(GatewayAuthSummary {
                mode: "staff_context_ed25519".into(),
                issuer_count: config.issuer_count,
            }),
            redacted_fields: ["keys", "tokens", "connection_credentials"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        }))
    }
}
