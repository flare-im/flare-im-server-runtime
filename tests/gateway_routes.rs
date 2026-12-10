use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    process::Command,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_protocol_grpc::{
    flare::gateway::v1::{GatewayUpstream, HttpRedirect, route::Audience},
    google::api::HttpBody,
};
use flare_im_server_runtime::gateway::{
    AudienceConfig, Gateway,
    admission::{Budget, BudgetConfig},
    auth::{
        ApiKeyProvider, AuthProvider, AuthRequest, ExchangeRequest, Issuer, SignedStaffProvider,
    },
    catalog::Catalog,
    context::RpcContextLayer,
    errors::GatewayError,
    routes::{
        Binding, INSPECT_SERVICE, InspectionConfig, Routes, descriptor_digest, inspection_channel,
    },
    snapshot::{Snapshot, Versioned},
    transcode::{BytesCodec, encode_json},
};
use flare_im_server_runtime::infra::auth::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
    api_key::{ApiKeyKind, ApiKeyPepper, ApiKeyToken},
    api_key_policy::ApiKeyGrant,
};
use futures_util::Stream;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Channel, Server},
};
use tower::{Layer, Service, ServiceExt};

const RPC: &str = "example.v1.FixtureService";
const GET_RPC: &str = "/example.v1.FixtureService/Get";

fn descriptors() -> &'static [u8] {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    BYTES.get_or_init(|| {
        let temporary = tempfile::tempdir().unwrap();
        let output = temporary.path().join("descriptor.bin");
        let status = Command::new("protoc")
            .args([
                "-Itests",
                "-I../flare-im-core-protocol-grpc/proto",
                "--include_imports",
            ])
            .arg(format!("--descriptor_set_out={}", output.display()))
            .arg("tests/gateway.proto")
            .status()
            .unwrap();
        assert!(status.success());
        std::fs::read(output).unwrap()
    })
}

fn routes() -> Routes {
    let bytes = descriptors();
    Routes::load(bytes, descriptor_digest(bytes)).unwrap()
}

#[test]
fn deployment_ceilings_can_only_reduce_route_limits() {
    let declared = routes();
    let limited = declared
        .clone()
        .with_limits(128, Some(Duration::from_millis(250)));
    assert_eq!(limited.digest(), declared.digest());
    for (original, bounded) in declared.bindings().iter().zip(limited.bindings()) {
        assert_eq!(
            bounded.options.max_body_bytes,
            original.options.max_body_bytes.min(128)
        );
        assert_eq!(
            bounded.deadline(),
            original.deadline().min(Duration::from_millis(250))
        );
    }
}

#[test]
fn protobuf_jstype_preserves_exact_integers_in_json_and_openapi() {
    let pool = DescriptorPool::decode(descriptors()).unwrap();
    let result = pool.get_message_by_name("example.v1.Result").unwrap();
    let cursor = json!({"sequence": u64::MAX.to_string(), "at_ms": 1_800_000_000_000_i64});
    let data = json!({
        "watermark": cursor,
        "pages": [cursor],
        "checkpoints": {"latest": cursor},
        "signed_watermarks": [i64::MIN.to_string(), i64::MAX.to_string()],
    });
    let message = DynamicMessage::deserialize(result, data.clone()).unwrap();
    let decoded = encode_json(&message).unwrap();
    for (name, value) in data.as_object().unwrap() {
        assert_eq!(&decoded[name], value);
    }

    let catalog = Catalog::new(&routes(), &[Audience::User]).unwrap();
    let doc = catalog.openapi();
    let schemas = &doc["components"]["schemas"];
    let cursor_fields = &schemas["example.v1.Cursor"]["properties"];
    assert_eq!(cursor_fields["sequence"]["type"], "string");
    assert_eq!(cursor_fields["at_ms"]["type"], "integer");
    let result_fields = &schemas["example.v1.Result"]["properties"];
    assert_eq!(
        result_fields["signed_watermarks"]["items"]["type"],
        "string"
    );
    assert_eq!(result_fields["signed_count"]["type"], "integer");
}

#[derive(Clone, PartialEq, Message)]
struct GetRequest {
    #[prost(string, tag = "1")]
    app_id: String,
    #[prost(string, tag = "2")]
    item_id: String,
    #[prost(int64, tag = "3")]
    from_time: i64,
    #[prost(string, repeated, tag = "4")]
    labels: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
struct FixtureResult {
    #[prost(int64, tag = "1")]
    signed_count: i64,
    #[prost(uint64, tag = "2")]
    unsigned_count: u64,
    #[prost(string, tag = "3")]
    precise_cursor: String,
}

fn result(number: i64) -> Bytes {
    FixtureResult {
        signed_count: number,
        unsigned_count: 2_u64.pow(53) - 1,
        precise_cursor: u64::MAX.to_string(),
    }
    .encode_to_vec()
    .into()
}

#[derive(Clone)]
struct FixtureService;

impl NamedService for FixtureService {
    const NAME: &'static str = RPC;
}
type ServiceFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl Service<Request<tonic::body::Body>> for FixtureService {
    type Response = Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = ServiceFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<tonic::body::Body>) -> Self::Future {
        Box::pin(async move {
            let mut grpc = Grpc::new(BytesCodec);
            Ok(match request.uri().path() {
                GET_RPC | "/example.v1.FixtureService/GetDynamic" => grpc.unary(Get, request).await,
                "/example.v1.FixtureService/Download" => {
                    grpc.server_streaming(StreamReply::Download, request).await
                }
                "/example.v1.FixtureService/Watch" => {
                    grpc.server_streaming(StreamReply::Events, request).await
                }
                _ => Status::unimplemented("unsupported fixture method").into_http(),
            })
        })
    }
}

struct Get;

impl UnaryService<Bytes> for Get {
    type Response = Bytes;
    type Future = ServiceFuture<Result<tonic::Response<Bytes>, Status>>;

    fn call(&mut self, request: tonic::Request<Bytes>) -> Self::Future {
        assert!(!request.metadata().contains_key("x-app-id"));
        Box::pin(async move {
            let exchange = request
                .metadata()
                .get("x-gateway-exchange-fixture")
                .cloned();
            let request = GetRequest::decode(request.into_inner()).unwrap();
            if request.item_id == "exchange-retained" {
                assert_eq!(exchange.unwrap(), "from-gateway");
            } else {
                assert!(exchange.is_none());
            }
            if request.item_id == "error" {
                return Err(GatewayError::rpc_status(
                    tonic::Code::FailedPrecondition,
                    "ITEM_UNAVAILABLE",
                    "item unavailable",
                ));
            }
            if request.item_id == "bound item" {
                assert_eq!(request.labels, ["one", "two"]);
            }
            let mut response = tonic::Response::new(result(request.from_time));
            response
                .metadata_mut()
                .insert("x-flare-etag", "\"fixture\"".parse().unwrap());
            response.metadata_mut().insert(
                "x-gateway-exchange-secret",
                "fixture-secret".parse().unwrap(),
            );
            Ok(response)
        })
    }
}

enum StreamReply {
    Download,
    Events,
}

impl ServerStreamingService<Bytes> for StreamReply {
    type Response = Bytes;
    type ResponseStream = Pin<Box<dyn Stream<Item = Result<Bytes, Status>> + Send>>;
    type Future = ServiceFuture<Result<tonic::Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: tonic::Request<Bytes>) -> Self::Future {
        let fixture = GetRequest::decode(request.into_inner()).unwrap();
        let frames = match self {
            Self::Events => vec![result(-1), result(2)],
            Self::Download if fixture.item_id == "redirect" => vec![
                HttpBody {
                    extensions: vec![prost_types::Any {
                        type_url: "type.googleapis.com/flare.gateway.v1.HttpRedirect".into(),
                        value: HttpRedirect {
                            location: "https://downloads.example.test/item".into(),
                            status: 307,
                        }
                        .encode_to_vec(),
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
                .into(),
            ],
            Self::Download => ["first", "second"]
                .into_iter()
                .map(|data| {
                    HttpBody {
                        content_type: "application/octet-stream".into(),
                        data: data.as_bytes().to_vec(),
                        extensions: vec![],
                    }
                    .encode_to_vec()
                    .into()
                })
                .collect(),
        };
        Box::pin(async move {
            let stream = Box::pin(futures_util::stream::iter(frames.into_iter().map(Ok)))
                as Self::ResponseStream;
            Ok(tonic::Response::new(stream))
        })
    }
}

fn keys(byte: u8) -> (SignedContextSigner, SignedContextVerifier, SigningKey) {
    let key = SigningKey::from_bytes(&[byte; 32]);
    let signer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap();
    (signer, verifier, key)
}

async fn serve(routes: &Routes, verifier: SignedContextVerifier) -> Channel {
    serve_with_exchange(routes, verifier, []).await
}

async fn serve_with_exchange(
    routes: &Routes,
    verifier: SignedContextVerifier,
    allowed: impl IntoIterator<Item = String>,
) -> Channel {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let protected = RpcContextLayer::new(routes, verifier, 1024)
        .with_exchange_rpcs(allowed)
        .layer(FixtureService);
    tokio::spawn(async move {
        Server::builder()
            .add_service(protected)
            .serve_with_incoming(TcpListenerStream::new(socket))
            .await
            .unwrap();
    });
    tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

struct UserFixture;

#[async_trait]
impl AuthProvider for UserFixture {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        Ok(SignedContextIdentity::new(
            SignedActorType::User,
            "user-a",
            "app-a",
            request.request_id,
        ))
    }
}

struct ExchangeFixture;

#[async_trait]
impl AuthProvider for ExchangeFixture {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        UserFixture.authenticate(request).await
    }

    fn exchange_request(&self, request: ExchangeRequest<'_>) -> Result<HeaderMap, GatewayError> {
        assert_eq!(request.peer_ip, Some("127.0.0.1".parse().unwrap()));
        assert_eq!(request.identity.actor_id, "user-a");
        assert_eq!(request.identity.app_id, "app-a");
        let name = if request.headers.contains_key("x-test-forbidden-output") {
            "x-flare-ctx"
        } else {
            "x-gateway-exchange-fixture"
        };
        let mut exchange = HeaderMap::new();
        exchange.insert(name, HeaderValue::from_static("from-gateway"));
        Ok(exchange)
    }

    fn exchange_response(
        &self,
        _binding: &Binding,
        metadata: &tonic::metadata::MetadataMap,
    ) -> Result<HeaderMap, GatewayError> {
        let mut headers = HeaderMap::new();
        if metadata.get("x-gateway-exchange-secret") == Some(&"fixture-secret".parse().unwrap()) {
            headers.append(
                "set-cookie",
                HeaderValue::from_static("access=one; Secure; HttpOnly"),
            );
            headers.append(
                "set-cookie",
                HeaderValue::from_static("refresh=two; Secure; HttpOnly"),
            );
        }
        Ok(headers)
    }
}

#[tokio::test]
async fn credential_exchange_keeps_only_host_selected_metadata() {
    let routes = routes();
    let (signer, verifier, _) = keys(88);
    let allowed = serve_with_exchange(&routes, verifier.clone(), [GET_RPC.to_owned()]).await;
    let denied = serve(&routes, verifier).await;
    for (channel, item) in [
        (allowed, "exchange-retained"),
        (denied, "exchange-stripped"),
    ] {
        let router = Gateway::new(
            routes.clone(),
            HashMap::from([(
                Audience::User,
                audience(ExchangeFixture, signer.clone(), channel),
            )]),
            vec![],
        )
        .unwrap()
        .router();
        let path = format!("/v1/apps/app-a/items/{item}");
        let (status, headers, _) = http(
            &router,
            &path,
            &[("x-gateway-exchange-fixture", "from-client")],
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers.get_all("set-cookie").iter().count(), 2);
        assert!(!headers.contains_key("x-gateway-exchange-secret"));
        let (status, _, _) = http(&router, &path, &[("x-test-forbidden-output", "true")]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}

fn audience(
    auth: impl AuthProvider + 'static,
    signer: SignedContextSigner,
    target: Channel,
) -> AudienceConfig {
    let budget = Budget::new(
        "test",
        BudgetConfig {
            max_in_flight: 16,
            requests_per_second: 1000,
            burst: 1000,
            failure_threshold: 10,
            open_for: Duration::from_secs(1),
        },
    )
    .unwrap();
    AudienceConfig {
        auth: Arc::new(auth),
        signer,
        upstreams: HashMap::from([(RPC.to_owned(), target)]),
        budgets: HashMap::from([("reads".to_owned(), budget)]),
    }
}

async fn http(
    router: &Router,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder().uri(path).extension(ConnectInfo(
        "127.0.0.1:35001".parse::<SocketAddr>().unwrap(),
    ));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    (
        parts.status,
        parts.headers,
        to_bytes(body, 256 * 1024).await.unwrap(),
    )
}

#[test]
fn gateway_preserves_http_status_in_structured_service_errors() {
    use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, grpc::with_code};

    for (code, grpc, http) in [
        (
            ErrorCode::HttpUnprocessableEntity,
            tonic::Code::FailedPrecondition,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            ErrorCode::HttpBadGateway,
            tonic::Code::Unavailable,
            StatusCode::BAD_GATEWAY,
        ),
    ] {
        let error = ErrorBuilder::new(code, "SERVICE_REFUSED").build_error();
        let error = GatewayError::from_rpc(with_code(error.into(), grpc));
        assert_eq!(error.status, http);
        assert_eq!(error.reason, "SERVICE_REFUSED");
    }
}

#[tokio::test]
async fn capability_dispatch_gateway_admits_one_mib_and_preserves_declared_errors() {
    use flare_im_core_protocol_grpc::{
        FILE_DESCRIPTOR_SET,
        capability::{
            DispatchUserCapabilityRequest, DispatchUserCapabilityResponse, ListCapabilitiesRequest,
            ListCapabilitiesResponse,
            capability_user_service_server::{CapabilityUserService, CapabilityUserServiceServer},
        },
    };

    struct Endpoint;

    #[tonic::async_trait]
    impl CapabilityUserService for Endpoint {
        async fn list_capabilities(
            &self,
            _: tonic::Request<ListCapabilitiesRequest>,
        ) -> Result<tonic::Response<ListCapabilitiesResponse>, Status> {
            Err(Status::unimplemented("fixture dispatch only"))
        }

        async fn dispatch(
            &self,
            request: tonic::Request<DispatchUserCapabilityRequest>,
        ) -> Result<tonic::Response<DispatchUserCapabilityResponse>, Status> {
            let request = request.into_inner();
            assert_eq!(request.payload.unwrap().utf8.len(), 1024 * 1024);
            Err(GatewayError::rpc_http_status_with_retry(
                StatusCode::GONE,
                "plugin.example.route.closed",
                "",
                Some(false),
            ))
        }
    }

    let service = "flare.capability.v1.CapabilityUserService";
    let routes = Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
        .unwrap()
        .for_services(&[service]);
    let path = "/api/v1/capabilities/dispatch";
    let (binding, _) = routes
        .find(&[Audience::User], &http::Method::POST, path)
        .unwrap();
    let body_limit = usize::try_from(binding.options.max_body_bytes).unwrap();
    assert_eq!(body_limit, 1024 * 1024 + 64 * 1024);

    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let server = tokio::spawn(
        Server::builder()
            .add_service(CapabilityUserServiceServer::new(Endpoint))
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let (signer, _, _) = keys(89);
    let mut config = audience(UserFixture, signer, channel.clone());
    config.upstreams = HashMap::from([(service.to_owned(), channel)]);
    let queries = config.budgets.remove("reads").unwrap();
    config.budgets.insert("queries".into(), queries);
    config.budgets.insert(
        "capability_commands".into(),
        Budget::new(
            "capability_dispatch_test",
            BudgetConfig {
                max_in_flight: 2,
                requests_per_second: 10,
                burst: 10,
                failure_threshold: 10,
                open_for: Duration::from_secs(1),
            },
        )
        .unwrap(),
    );
    let router = Gateway::new(routes, HashMap::from([(Audience::User, config)]), vec![])
        .unwrap()
        .router();

    let exact = json!({
        "capability_id": "example.route.run",
        "request_id": "r1",
        "expected_app_id": "app-a",
        "expected_user_id": "user-a",
        "payload": "x".repeat(1024 * 1024 - 2),
    })
    .to_string();
    for (body, code, reason, retryable) in [
        (
            exact,
            StatusCode::GONE,
            "plugin.example.route.closed",
            Some(false),
        ),
        (
            "x".repeat(body_limit + 1),
            StatusCode::PAYLOAD_TOO_LARGE,
            "REQUEST_BODY_TOO_LARGE",
            None,
        ),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::post(path)
                    .header("content-type", "application/json")
                    .extension(ConnectInfo(
                        "127.0.0.1:35001".parse::<SocketAddr>().unwrap(),
                    ))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), code);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["reason"], reason);
        assert_eq!(error.get("retryable").and_then(Value::as_bool), retryable);
    }
    server.abort();
}

#[tokio::test]
async fn descriptor_gateway_uses_one_path_for_binary_or_redirect_and_transcodes_queries() {
    let routes = routes();
    let (signer, verifier, _) = keys(37);
    let channel = serve(&routes, verifier).await;
    let router = Gateway::new(
        routes,
        HashMap::from([(Audience::User, audience(UserFixture, signer, channel))]),
        vec![],
    )
    .unwrap()
    .router();
    let path =
        "/v1/apps/app-a/items/bound%20item?from_time=-9007199254740991&labels=one&labels=two";
    let (status, headers, body) = http(&router, path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"], "\"fixture\"");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "signed_count": -(2_i64.pow(53) - 1), "unsigned_count": 2_u64.pow(53) - 1,
            "precise_cursor": u64::MAX.to_string(),
        })
    );
    let (status, _, body) = http(&router, path, &[("if-none-match", "W/\"fixture\"")]).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(body.is_empty());
    let (status, _, body) = http(&router, "/v1/apps/app-a/items/error", &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["reason"],
        "ITEM_UNAVAILABLE"
    );
    let (status, headers, body) = http(&router, "/v1/apps/app-a/files/local", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/octet-stream");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(body, "firstsecond");
    let (status, headers, body) = http(&router, "/v1/apps/app-a/files/redirect", &[]).await;
    assert_eq!(status, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(headers["location"], "https://downloads.example.test/item");
    assert!(body.is_empty());
    let (status, headers, body) = http(&router, "/v1/apps/app-a/watch", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "text/event-stream");
    let stream = std::str::from_utf8(&body).unwrap();
    assert_eq!(stream.matches("data:").count(), 2);
    assert!(stream.contains("\"signed_count\":-1") && stream.contains("\"signed_count\":2"));
    for path in [
        "/v1/apps/app-a/internal",
        "/work/v1/apps/app-a/items/a",
        "/metrics",
    ] {
        assert_eq!(http(&router, path, &[]).await.0, StatusCode::NOT_FOUND);
    }
    let (_, _, openapi) = http(&router, "/api-doc/openapi.json", &[]).await;
    let openapi: Value = serde_json::from_slice(&openapi).unwrap();
    assert!(
        openapi["paths"]["/v1/apps/{app_id}/files/{item_id}"]["get"]["responses"]
            .get("307")
            .is_some()
    );

    for timestamp in [2_i64.pow(53), 2_i64.pow(53) + 1, i64::MIN, i64::MAX] {
        let path = format!("/v1/apps/app-a/items/sample?from_time={timestamp}");
        let (status, _, body) = http(&router, &path, &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["signed_count"].as_i64(),
            Some(timestamp)
        );
    }
    let mut samples = Vec::new();
    for _ in 0..128 {
        let start = Instant::now();
        assert_eq!(
            http(&router, "/v1/apps/app-a/items/sample", &[]).await.0,
            StatusCode::OK
        );
        samples.push(start.elapsed());
    }
    samples.sort_unstable();
    println!(
        "sample gateway request p99 {:?} (128 requests; in-process HTTP, loopback gRPC)",
        samples[126]
    );
}

#[tokio::test]
async fn api_key_scope_selects_service_exposure_of_the_same_rpc() {
    let routes = routes();
    assert_eq!(
        routes
            .bindings()
            .iter()
            .filter(|binding| binding.rpc_path() == GET_RPC)
            .count(),
        3
    );
    let catalog = Catalog::new(&routes, &[Audience::Service]).unwrap();
    assert_eq!(
        catalog.permissions.into_iter().collect::<Vec<_>>(),
        ["items.read"]
    );
    let (signer, verifier, _) = keys(41);
    let channel = serve(&routes, verifier).await;
    let token = ApiKeyToken::generate(ApiKeyKind::Live).unwrap();
    let pepper = ApiKeyPepper::from_base64url(&URL_SAFE_NO_PAD.encode([71; 32])).unwrap();
    let (snapshot, publish) = Snapshot::channel();
    let grant = |scope: &str| {
        ApiKeyGrant::new(
            token.key_id().into(),
            "app-a".into(),
            "worker-a".into(),
            token.kind(),
            token.digest(&pepper),
            pepper.fingerprint(),
            vec![scope.into()],
            None,
            false,
            true,
            vec![],
        )
        .unwrap()
    };
    let correct = grant("items.read");
    let incorrect = grant("items.write");
    let key_id = token.key_id().to_owned();
    publish.publish(Versioned {
        version: 1,
        value: HashMap::from([(key_id.clone(), incorrect)]),
    });
    let router = Gateway::new(
        routes,
        HashMap::from([(
            Audience::Service,
            audience(
                ApiKeyProvider {
                    material: snapshot,
                    pepper,
                    trusted_proxies: Default::default(),
                },
                signer,
                channel,
            ),
        )]),
        vec![],
    )
    .unwrap()
    .router();
    let header = format!("Bearer {}", token.into_issuance_token().as_str());
    let headers = [("authorization", header.as_str())];
    let target = "/work/v1/apps/app-a/items/one";
    let (status, headers_returned, body) = http(&router, target, &headers).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(headers_returned["cache-control"], "no-store");
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let error = body["error"].as_object().unwrap();
    assert_eq!(error.len(), 1);
    assert!(error["code"].is_string());
    publish.publish(Versioned {
        version: 2,
        value: HashMap::from([(key_id, correct)]),
    });
    let (status, headers_returned, body) = http(&router, target, &headers).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers_returned["cache-control"], "no-store");
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body.as_object().unwrap().len(), 1);
    assert!(body["data"].is_object());
    assert_eq!(
        http(&router, "/work/v1/apps/app-b/items/one", &headers)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn rpc_context_rejects_bad_signature_expiry_audience_permission_and_application() {
    let routes = routes();
    let (signer, verifier, key) = keys(44);
    let channel = serve(&routes, verifier).await;
    let identity = SignedContextIdentity::new(SignedActorType::Staff, "employee", "app-a", "req")
        .with_staff_grant(None, Some("items:read".into()), 1);
    let valid = signer.sign(&identity).unwrap();
    let wrong_scope = signer
        .clone()
        .with_scope("other-audience", "internal_context")
        .unwrap()
        .sign(&identity)
        .unwrap();
    let wrong_permission = signer
        .sign(
            &identity
                .clone()
                .with_staff_grant(None, Some("items:delete".into()), 1),
        )
        .unwrap();
    let wrong_signature = keys(56).0.sign(&identity).unwrap();
    let mut claims: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(valid.split('.').nth(1).unwrap())
            .unwrap(),
    )
    .unwrap();
    claims["iat"] = json!(10);
    claims["exp"] = json!(70);
    let expired = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA),
        &claims,
        &jsonwebtoken::EncodingKey::from_ed_der(key.to_pkcs8_der().unwrap().as_bytes()),
    )
    .unwrap();
    for (token, app, expected) in [
        (wrong_signature, "app-a", tonic::Code::Unauthenticated),
        (wrong_scope, "app-a", tonic::Code::Unauthenticated),
        (expired, "app-a", tonic::Code::Unauthenticated),
        (wrong_permission, "app-a", tonic::Code::PermissionDenied),
        (valid.clone(), "app-b", tonic::Code::PermissionDenied),
        (valid, "app-a", tonic::Code::Ok),
    ] {
        let mut grpc = tonic::client::Grpc::new(channel.clone());
        grpc.ready().await.unwrap();
        let mut request = tonic::Request::new(Bytes::from(
            GetRequest {
                app_id: app.into(),
                ..Default::default()
            }
            .encode_to_vec(),
        ));
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        request
            .metadata_mut()
            .insert("x-app-id", "forged".parse().unwrap());
        let result = grpc
            .unary(request, GET_RPC.parse().unwrap(), BytesCodec)
            .await;
        assert_eq!(
            result.map_or_else(|status| status.code(), |_| tonic::Code::Ok),
            expected
        );
    }
}

#[tokio::test]
async fn staff_passthrough_signature_is_bound_to_rewritten_http_target_and_registry() {
    let routes = routes();
    let (rpc_signer, verifier, _) = keys(71);
    let (_, _, issuer_key) = keys(72);
    let issuer = SignedContextSigner::from_private_key(
        &issuer_key.to_pkcs8_pem(Default::default()).unwrap(),
    )
    .unwrap()
    .with_kid("staff-edge")
    .unwrap()
    .with_scope("management-http", "http_context")
    .unwrap();
    let provider = SignedStaffProvider::new(
        [Issuer {
            kid: "staff-edge".into(),
            public_key: issuer_key
                .verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
            permission_prefixes: vec!["items:".into()],
            apps: ["app-a".into()].into_iter().collect(),
            deployment_scope: false,
        }],
        "management-http",
        "http_context",
    )
    .unwrap();
    let channel = serve(&routes, verifier).await;
    let router = Gateway::new(
        routes,
        HashMap::from([(Audience::Staff, audience(provider, rpc_signer, channel))]),
        vec![],
    )
    .unwrap()
    .router();
    let identity = SignedContextIdentity::new(SignedActorType::Staff, "staff", "app-a", "req")
        .with_staff_grant(None, Some("items:read".into()), 1);
    let path = "/admin/v1/apps/app-a/items/one";
    let signed = issuer.sign_http(&identity, "GET", path).unwrap();
    assert_eq!(
        http(&router, path, &[("x-flare-ctx", &signed)]).await.0,
        StatusCode::OK
    );
    assert_eq!(
        http(
            &router,
            "/admin/v1/apps/app-a/items/two",
            &[("x-flare-ctx", &signed)]
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
}

fn staff_fixture(key: &SigningKey, prefix: &str) -> (SignedContextSigner, SignedStaffProvider) {
    let signer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
            .with_kid("staff-fixture")
            .unwrap()
            .with_scope("management-http", "http_context")
            .unwrap();
    let provider = SignedStaffProvider::new(
        [Issuer {
            kid: "staff-fixture".into(),
            public_key: key
                .verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
            permission_prefixes: vec![prefix.to_owned()],
            apps: ["app-a".to_owned()].into_iter().collect(),
            deployment_scope: false,
        }],
        "management-http",
        "http_context",
    )
    .unwrap();
    (signer, provider)
}

#[test]
fn two_staff_issuer_grants_cannot_share_a_key() {
    let (_, _, key) = keys(93);
    let public_key = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    let issuer = |kid: &str, prefix: &str, deployment_scope| Issuer {
        kid: kid.into(),
        public_key: public_key.clone(),
        permission_prefixes: vec![prefix.into()],
        apps: ["app-a".into()].into(),
        deployment_scope,
    };
    assert!(
        SignedStaffProvider::new(
            [
                issuer("plugins", "plugin:", false),
                issuer("deployment", "core:", true)
            ],
            "management-http",
            "http_context",
        )
        .is_err()
    );
}

#[tokio::test]
async fn permission_template_matches_the_http_path_and_is_rechecked_in_the_rpc() {
    let routes = routes();
    let (signer, verifier, key) = keys(48);
    let (external, provider) = staff_fixture(&key, "resource:");
    let rpc_signer = signer.clone();
    let channel = serve(&routes, verifier).await;
    let router = Gateway::new(
        routes,
        HashMap::from([(Audience::Staff, audience(provider, signer, channel.clone()))]),
        vec![],
    )
    .unwrap()
    .router();
    let target = "/admin/v1/apps/app-a/resources/one";
    let grant = |permission: &str| {
        SignedContextIdentity::new(SignedActorType::Staff, "staff", "app-a", "req")
            .with_staff_grant(None, Some(permission.into()), 1)
    };
    let valid = external
        .sign_http(&grant("resource:one:read"), "GET", target)
        .unwrap();
    assert_eq!(
        http(&router, target, &[("x-flare-ctx", &valid)]).await.0,
        StatusCode::OK
    );
    let wrong = external
        .sign_http(&grant("resource:two:read"), "GET", target)
        .unwrap();
    assert_eq!(
        http(&router, target, &[("x-flare-ctx", &wrong)]).await.0,
        StatusCode::FORBIDDEN
    );

    let mut request = tonic::Request::new(Bytes::from(
        GetRequest {
            app_id: "app-a".into(),
            item_id: "two".into(),
            ..Default::default()
        }
        .encode_to_vec(),
    ));
    request.metadata_mut().insert(
        "x-flare-ctx",
        rpc_signer
            .sign(&grant("resource:one:read"))
            .unwrap()
            .parse()
            .unwrap(),
    );
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let error = client
        .unary(
            request,
            "/example.v1.FixtureService/GetDynamic".parse().unwrap(),
            BytesCodec,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn all_inspection_routes_require_a_staff_grant_and_configuration_is_redacted() {
    let descriptor = flare_im_core_protocol_grpc::FILE_DESCRIPTOR_SET;
    let routes = Routes::load(descriptor, descriptor_digest(descriptor))
        .unwrap()
        .for_services(&[INSPECT_SERVICE]);
    let (signer, verifier, key) = keys(49);
    let (external, provider) = staff_fixture(&key, "core:gateway:");
    let staff_bindings: Vec<_> = routes
        .bindings()
        .iter()
        .filter(|binding| binding.rpc.parent_service().full_name() == INSPECT_SERVICE)
        .map(|binding| binding.path.clone())
        .collect();
    assert_eq!(staff_bindings.len(), 6);
    let target = inspection_channel(
        &routes,
        InspectionConfig {
            service: "fixture",
            listen: "127.0.0.1:50051".parse().unwrap(),
            request_timeout_secs: 2,
            max_body_size: 1024,
            issuer_count: 1,
        },
        [GatewayUpstream {
            name: "fixture".into(),
            route: "example.v1".into(),
            static_fallback: Some("https://user:secret@fixture.invalid/?token=very-secret".into()),
            ..Default::default()
        }],
        verifier,
    );
    let mut staff = audience(provider, signer, target.clone());
    let budget = staff.budgets.remove("reads").unwrap();
    staff.budgets.insert("inspection".into(), budget);
    staff.upstreams = HashMap::from([(INSPECT_SERVICE.to_owned(), target)]);
    let router = Gateway::new(routes, HashMap::from([(Audience::Staff, staff)]), vec![])
        .unwrap()
        .router();
    for path in staff_bindings {
        assert_eq!(http(&router, &path, &[]).await.0, StatusCode::UNAUTHORIZED);
        let grant = |permission: &str| {
            SignedContextIdentity::new(SignedActorType::Staff, "staff", "app-a", "req")
                .with_staff_grant(None, Some(permission.into()), 1)
        };
        let denied = external
            .sign_http(&grant("core:gateway:write"), "GET", &path)
            .unwrap();
        assert_eq!(
            http(&router, &path, &[("x-flare-ctx", &denied)]).await.0,
            StatusCode::FORBIDDEN
        );
        let allowed = external
            .sign_http(&grant("core:gateway:read"), "GET", &path)
            .unwrap();
        let (code, _, body) = http(&router, &path, &[("x-flare-ctx", &allowed)]).await;
        assert_eq!(code, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let response: Value = serde_json::from_slice(&body).unwrap();
        assert!(response["data"].is_object());
        assert!(!String::from_utf8_lossy(&body).contains("secret"));
    }
}
