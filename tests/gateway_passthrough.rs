use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::StatusCode,
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_protocol_grpc::{FILE_DESCRIPTOR_SET, flare::gateway::v1::route::Audience};
use flare_im_server_runtime::gateway::{
    Gateway,
    admission::{Budget, BudgetConfig},
    errors::GatewayError,
    routes::{
        Routes, descriptor_digest,
        passthrough::{
            CredentialMode, Passthrough, PassthroughAuth, PassthroughConfig, PassthroughRequest,
        },
    },
};
use flare_im_server_runtime::infra::auth::{
    KeySet, SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

struct Staff;

#[async_trait]
impl PassthroughAuth for Staff {
    async fn authorize(
        &self,
        request: PassthroughRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        assert_eq!(request.audience, Audience::Staff);
        assert_eq!(request.canonical_path, "/managed/v1/resource");
        let app = if request.path_params.is_empty() {
            "literal"
        } else {
            assert_eq!(
                request.path_params,
                [("app_id".to_owned(), "app-a".to_owned())]
            );
            "app-a"
        };
        Ok(
            SignedContextIdentity::new(SignedActorType::Staff, "staff-a", app, "req")
                .with_staff_grant(None, Some("items:write".into()), 1)
                .with_reason("已授权"),
        )
    }
}

#[tokio::test]
async fn passthrough_only_forwards_configured_headers_and_signs_the_rewritten_target() {
    let key = SigningKey::from_bytes(&[83; 32]);
    let signing =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
            .with_kid("staff-edge")
            .unwrap()
            .with_scope("management-http", "http_context")
            .unwrap();
    let mut keys = KeySet::empty();
    keys.insert(
        "staff-edge",
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap();
    let verifier = SignedContextVerifier::from_key_set(keys)
        .with_scope("management-http", "http_context")
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = Router::new().fallback(move |request: Request| {
        let verifier = verifier.clone();
        async move {
            let (parts, body) = request.into_parts();
            assert_eq!(parts.uri.path(), "/managed/v1/resource");
            assert_eq!(parts.uri.query(), Some("q=one"));
            assert!(!parts.headers.contains_key("authorization"));
            assert!(!parts.headers.contains_key("cookie"));
            assert!(!parts.headers.contains_key("x-app-id"));
            assert_eq!(
                parts.headers["x-audit-reason"],
                "%E5%B7%B2%E6%8E%88%E6%9D%83"
            );
            let token = parts.headers["x-flare-ctx"].to_str().unwrap();
            let claims = verifier
                .verify_http(token, parts.method.as_str(), parts.uri.path())
                .unwrap();
            assert_eq!(claims.permission.as_deref(), Some("items:write"));
            assert!(matches!(claims.app_id.as_str(), "app-a" | "literal"));
            assert_eq!(claims.reason.as_deref(), Some("已授权"));
            assert!(
                verifier
                    .verify_http(token, "DELETE", parts.uri.path())
                    .is_err()
            );
            let data = to_bytes(body, 32).await.unwrap();
            (
                StatusCode::OK,
                [("x-retain", "allowed"), ("set-cookie", "untrusted=1")],
                data,
            )
        }
    });
    tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let budget = || {
        Budget::new(
            "test",
            BudgetConfig {
                max_in_flight: 2,
                requests_per_second: 20,
                burst: 20,
                failure_threshold: 5,
                open_for: Duration::from_secs(1),
            },
        )
        .unwrap()
    };
    let config = |private| PassthroughConfig {
        audience: Audience::Staff,
        namespace: "test".into(),
        prefix: "/edge".into(),
        upstream: format!("http://{address}").parse().unwrap(),
        upstream_prefix: "/managed/v1".into(),
        credential: CredentialMode::None,
        allow_private_upstream: private,
        request_headers: ["authorization", "cookie", "x-flare-ctx", "x-app-id"]
            .into_iter()
            .map(|name| name.parse().unwrap())
            .collect::<HashSet<_>>(),
        response_headers: ["x-retain"]
            .into_iter()
            .map(|name| name.parse().unwrap())
            .collect(),
        max_body_bytes: 32,
        timeout: Duration::from_secs(2),
    };
    assert!(
        Passthrough::new(
            config(false),
            Arc::new(Staff),
            None,
            Some(signing.clone()),
            budget()
        )
        .is_err()
    );
    let proxy = Passthrough::new(
        config(true),
        Arc::new(Staff),
        None,
        Some(signing.clone()),
        budget(),
    )
    .unwrap();
    let mut scoped = config(true);
    scoped.prefix = "/edge/apps/{app_id}/core".into();
    let scoped = Passthrough::new(scoped, Arc::new(Staff), None, Some(signing), budget()).unwrap();
    let routes = Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET)).unwrap();
    let gateway = Gateway::new(routes, HashMap::new(), vec![proxy, scoped])
        .unwrap()
        .router();
    for path in [
        "/edge/resource?q=one",
        "/edge/apps/app-a/core/resource?q=one",
    ] {
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("authorization", "Bearer original")
            .header("cookie", "session=original")
            .header("x-flare-ctx", "forged")
            .header("x-app-id", "app-b")
            .header("x-audit-reason", "forged")
            .body(Body::from("payload"))
            .unwrap();
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-retain"], "allowed");
        assert!(!response.headers().contains_key("set-cookie"));
        assert_eq!(to_bytes(response.into_body(), 32).await.unwrap(), "payload");
    }
    let invalid = Request::builder()
        .uri("/edge/%2e%2e/resource")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        gateway.oneshot(invalid).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
}
