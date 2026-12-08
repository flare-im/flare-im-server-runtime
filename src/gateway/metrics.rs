//! Private-network metrics with independent connection and request budgets.

use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::serve::Listener;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;

const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const CONNECTION_LIMIT: usize = 4;
const REQUEST_LIMIT: usize = 2;
const CONNECTION_DEADLINE: Duration = Duration::from_secs(2);
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Disabled unless `observability.metrics.listen` is set.
#[derive(Debug, Clone, Copy)]
pub struct ExporterConfig {
    address: SocketAddr,
}

#[cfg(test)]
#[path = "metrics_transport_tests.rs"]
mod transport_tests;

impl ExporterConfig {
    pub fn from_listen(listen: Option<SocketAddr>) -> anyhow::Result<Option<Self>> {
        listen.map(Self::new).transpose()
    }

    pub fn new(address: SocketAddr) -> anyhow::Result<Self> {
        anyhow::ensure!(
            address.port() != 0
                && (address.ip().is_unspecified() || private_network_ip(address.ip())),
            "observability.metrics.listen must be a private-network or wildcard address with a nonzero port"
        );
        Ok(Self { address })
    }

    /// Bind errors are deliberately static: no fallback and no echo of user input.
    pub async fn bind(self) -> anyhow::Result<MetricsListener> {
        let listener = self.bind_private().await?;
        Ok(MetricsListener::with_deadline(
            listener,
            CONNECTION_DEADLINE,
        ))
    }

    /// Bind the common transport admission for metrics servers with their own HTTP policy.
    pub async fn bind_private(self) -> anyhow::Result<PrivateMetricsListener> {
        let socket = TcpListener::bind(self.address)
            .await
            .map_err(|_| anyhow::anyhow!("metrics private-network bind failed"))?;
        Ok(PrivateMetricsListener(socket))
    }
}

fn private_network_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

/// Drops connections from outside the private network before handing them to HTTP.
pub struct PrivateMetricsListener(TcpListener);

impl Listener for PrivateMetricsListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((socket, peer)) if private_network_ip(peer.ip()) => return (socket, peer),
                Ok((socket, _)) => {
                    drop(socket);
                    tokio::task::yield_now().await;
                }
                Err(_) => {
                    tracing::warn!("metrics accept failed; retrying with bounded backoff");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// Transport budget belongs only to this metrics socket, never to business admission.
pub struct MetricsListener {
    socket: PrivateMetricsListener,
    connections: Arc<Semaphore>,
    deadline: Duration,
}

impl MetricsListener {
    #[cfg(test)]
    fn new(socket: TcpListener, deadline: Duration) -> Self {
        Self::with_deadline(PrivateMetricsListener(socket), deadline)
    }

    fn with_deadline(socket: PrivateMetricsListener, deadline: Duration) -> Self {
        Self {
            socket,
            connections: Arc::new(Semaphore::new(CONNECTION_LIMIT)),
            deadline,
        }
    }

    pub fn address(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

impl Listener for MetricsListener {
    type Io = MetricsIo;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (socket, peer) = self.socket.accept().await;
            let Ok(permit) = self.connections.clone().try_acquire_owned() else {
                // No wait queue or handler task for an excess connection.
                drop(socket);
                tokio::task::yield_now().await;
                continue;
            };
            return (
                MetricsIo {
                    socket,
                    deadline: Box::pin(tokio::time::sleep(self.deadline)),
                    _permit: permit,
                    prefix: [0; 4],
                    prefix_len: 0,
                    prefix_drained: 0,
                    prefix_checked: false,
                    prefix_rejected: false,
                },
                peer,
            );
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.address()
    }
}

/// Deadline covers every read/write/flush, including before Router receives headers.
pub struct MetricsIo {
    socket: TcpStream,
    deadline: Pin<Box<Sleep>>,
    _permit: OwnedSemaphorePermit,
    // Axum's auto server can inherit HTTP/2 through workspace feature unification.
    // Reject its mandatory prior-knowledge prefix BEFORE auto protocol detection.
    // This is a fixed four-byte gate, not an HTTP parser; other bytes are unchanged.
    prefix: [u8; 4],
    prefix_len: usize,
    prefix_drained: usize,
    prefix_checked: bool,
    prefix_rejected: bool,
}

impl MetricsIo {
    fn check_deadline(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "metrics connection deadline",
            ))
        } else {
            Ok(())
        }
    }
}

impl AsyncRead for MetricsIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.prefix_rejected {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "metrics requires HTTP/1",
            )));
        }
        if let Err(error) = this.check_deadline(cx) {
            return Poll::Ready(Err(error));
        }
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while !this.prefix_checked {
            let mut prefix = ReadBuf::new(&mut this.prefix[this.prefix_len..]);
            match Pin::new(&mut this.socket).poll_read(cx, &mut prefix) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    let read = prefix.filled().len();
                    this.prefix_len += read;
                    if this.prefix[..this.prefix_len] != b"PRI "[..this.prefix_len] || read == 0 {
                        this.prefix_checked = true;
                    } else if this.prefix_len == 4 {
                        this.prefix_rejected = true;
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "metrics requires HTTP/1",
                        )));
                    }
                }
            }
        }
        if this.prefix_drained < this.prefix_len {
            let count = (this.prefix_len - this.prefix_drained).min(buf.remaining());
            buf.put_slice(&this.prefix[this.prefix_drained..this.prefix_drained + count]);
            this.prefix_drained += count;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for MetricsIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Err(error) = this.check_deadline(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.socket).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(error) = this.check_deadline(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.socket).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(error) = this.check_deadline(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.socket).poll_shutdown(cx)
    }
}

/// Serve fixed metrics on the dedicated private listener.
pub fn metrics_router(
    bound: SocketAddr,
    render: impl Fn() -> Option<String> + Send + Sync + 'static,
) -> Router {
    let state = Arc::new(ExporterState {
        render: Box::new(render),
        bound,
    });
    Router::new()
        .route(crate::gateway::routes::METRICS, any(scrape))
        .fallback(|| async { plain(StatusCode::NOT_FOUND, "not found\n") })
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            Arc::new(Semaphore::new(REQUEST_LIMIT)),
            request_admit,
        ))
}

struct ExporterState {
    render: Box<dyn Fn() -> Option<String> + Send + Sync>,
    bound: SocketAddr,
}

fn plain(status: StatusCode, body: &'static str) -> Response {
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_TYPE, CONTENT_TYPE),
        ],
        body,
    )
        .into_response()
}

async fn request_admit(
    State(budget): State<Arc<Semaphore>>,
    request: Request,
    next: Next,
) -> Response {
    let Ok(_permit) = budget.try_acquire_owned() else {
        return plain(
            StatusCode::SERVICE_UNAVAILABLE,
            "metrics capacity unavailable\n",
        );
    };
    next.run(request).await
}

async fn scrape(State(state): State<Arc<ExporterState>>, request: Request) -> Response {
    if request.method() != Method::GET {
        return plain(StatusCode::METHOD_NOT_ALLOWED, "GET required\n");
    }
    if request.uri().path() != crate::gateway::routes::METRICS
        || request.uri().query().is_some()
        || request.uri().authority().is_some()
    {
        return plain(StatusCode::BAD_REQUEST, "exact metrics path required\n");
    }
    if request.headers().contains_key(header::UPGRADE) {
        return plain(
            StatusCode::BAD_REQUEST,
            "metrics protocol upgrade unavailable\n",
        );
    }
    if !valid_scrape_authority(request.headers(), state.bound) {
        return plain(
            StatusCode::FORBIDDEN,
            "private-network metrics authority required\n",
        );
    }
    let Some(body) = (state.render)().filter(|body| body.len() <= MAX_RESPONSE_BYTES) else {
        return plain(StatusCode::SERVICE_UNAVAILABLE, "metrics unavailable\n");
    };
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_TYPE, CONTENT_TYPE),
        ],
        body,
    )
        .into_response()
}

fn valid_scrape_authority(headers: &http::HeaderMap, bound: SocketAddr) -> bool {
    if headers.contains_key(header::ORIGIN) || headers.get_all(header::HOST).iter().count() != 1 {
        return false;
    }
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    if let Ok(address) = host.parse::<SocketAddr>() {
        return address.port() == bound.port()
            && (address.ip().to_canonical() == bound.ip().to_canonical()
                || (bound.ip().is_unspecified() && private_network_ip(address.ip())));
    }

    // Allow Prometheus to scrape an unqualified container name. A public DNS
    // name remains ineligible even when an HTTP client supplies the scrape header.
    let timeout = headers
        .get("x-prometheus-scrape-timeout-seconds")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<f64>().ok());
    timeout.is_some_and(|seconds| seconds.is_finite() && seconds > 0.0)
        && host.parse::<http::uri::Authority>().is_ok_and(|authority| {
            let name = authority.host();
            !authority.as_str().contains('@')
                && authority.port_u16() == Some(bound.port())
                && !name.is_empty()
                && name.len() <= 63
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tower::ServiceExt;

    fn request(method: Method, path: &str, host: &str) -> Request {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn metrics_accepts_only_private_network_or_wildcard_listeners() {
        assert!(ExporterConfig::from_listen(None).unwrap().is_none());
        for raw in [
            "8.8.8.8:9901",
            "[2001:4860::1]:9901",
            "[fe80::1]:9901",
            "127.0.0.1:0",
            "0.0.0.0:0",
        ] {
            let error = ExporterConfig::from_listen(Some(raw.parse().unwrap()))
                .unwrap_err()
                .to_string();
            assert_eq!(
                error,
                "observability.metrics.listen must be a private-network or wildcard address with a nonzero port"
            );
        }
        for raw in [
            "127.0.0.1:9901",
            "127.99.1.2:9901",
            "[::1]:9901",
            "10.1.2.3:9901",
            "172.16.1.2:9901",
            "192.168.1.1:9901",
            "[fc00::2]:9901",
            "[fd00::2]:9901",
            "0.0.0.0:9901",
            "[::]:9901",
        ] {
            assert!(
                ExporterConfig::from_listen(Some(raw.parse().unwrap()))
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn private_network_peer_policy_rejects_public_and_special_addresses() {
        for accepted in [
            "127.0.0.1",
            "::1",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.5.1",
            "fc00::1",
            "fd12::1",
            "::ffff:192.168.5.1",
        ] {
            assert!(private_network_ip(accepted.parse().unwrap()), "{accepted}");
        }
        for rejected in [
            "8.8.8.8",
            "172.15.255.255",
            "172.32.0.1",
            "100.64.0.1",
            "169.254.0.1",
            "0.0.0.0",
            "::",
            "2001:4860::1",
            "fe80::1",
            "::ffff:8.8.8.8",
        ] {
            assert!(!private_network_ip(rejected.parse().unwrap()), "{rejected}");
        }
    }

    #[tokio::test]
    async fn wildcard_listener_accepts_private_ip_and_prometheus_dns_authorities() {
        let router = metrics_router("0.0.0.0:9901".parse().unwrap(), || Some(String::new()));
        let ip_request = request(Method::GET, "/metrics", "192.168.1.1:9901");
        assert_eq!(
            router.clone().oneshot(ip_request).await.unwrap().status(),
            StatusCode::OK
        );

        let mut scrape = request(Method::GET, "/metrics", "flare-service:9901");
        scrape
            .headers_mut()
            .insert("x-prometheus-scrape-timeout-seconds", "10".parse().unwrap());
        assert_eq!(
            router.clone().oneshot(scrape).await.unwrap().status(),
            StatusCode::OK
        );

        let mut external_host = request(Method::GET, "/metrics", "external.invalid:9901");
        external_host
            .headers_mut()
            .insert("x-prometheus-scrape-timeout-seconds", "10".parse().unwrap());
        assert_eq!(
            router.oneshot(external_host).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn met03_bind_failure_has_no_fallback_or_raw_error() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ExporterConfig {
            address: socket.local_addr().unwrap(),
        };
        let error = config.bind().await.err().unwrap().to_string();
        assert_eq!(error, "metrics private-network bind failed");
    }

    #[tokio::test]
    async fn met04_exact_get_and_met06_all_responses_no_store() {
        let bound = "127.0.0.1:9901".parse().unwrap();
        let router = metrics_router(bound, || Some(String::new()));
        for (method, path, status) in [
            (Method::GET, "/metrics", StatusCode::OK),
            (Method::HEAD, "/metrics", StatusCode::METHOD_NOT_ALLOWED),
            (Method::POST, "/metrics", StatusCode::METHOD_NOT_ALLOWED),
            (
                Method::GET,
                "/metrics?secret=canary",
                StatusCode::BAD_REQUEST,
            ),
            (Method::GET, "/metrics/", StatusCode::NOT_FOUND),
            (Method::GET, "/%6Detrics", StatusCode::NOT_FOUND),
            (Method::GET, "/health", StatusCode::NOT_FOUND),
        ] {
            let response = router
                .clone()
                .oneshot(request(method, path, "127.0.0.1:9901"))
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()[header::CONTENT_TYPE], CONTENT_TYPE);
        }
        for host in ["evil.invalid:9901", "127.0.0.1:9902"] {
            assert_eq!(
                router
                    .clone()
                    .oneshot(request(Method::GET, "/metrics", host))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
        let mut req = request(Method::GET, "/metrics", "127.0.0.1:9901");
        req.headers_mut()
            .insert(header::ORIGIN, "https://evil.invalid".parse().unwrap());
        assert_eq!(
            router.oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn met09_request_budget_zero_queue_and_cancel_release() {
        let budget = Arc::new(Semaphore::new(1));
        let router = Router::new()
            .route(
                "/",
                axum::routing::get(|| async { std::future::pending::<Response>().await }),
            )
            .layer(middleware::from_fn_with_state(
                budget.clone(),
                request_admit,
            ));
        let first = tokio::spawn(router.clone().oneshot(Request::new(Body::empty())));
        tokio::time::timeout(Duration::from_secs(1), async {
            while budget.available_permits() != 0 {
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap();
        let response = router.oneshot(Request::new(Body::empty())).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        first.abort();
        let _ = first.await;
        assert_eq!(budget.available_permits(), 1);
    }

    #[tokio::test]
    async fn met10_accept_deadline_bounds_incomplete_headers_and_shutdown() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = MetricsListener::new(socket, Duration::from_millis(100));
        let bound = listener.address().unwrap();
        let permits = listener.connections.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, metrics_router(bound, || Some(String::new())))
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });
        let mut slow = TcpStream::connect(bound).await.unwrap();
        slow.write_all(b"GET /metrics HTTP/1.1\r\nHost:")
            .await
            .unwrap();
        let mut output = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), slow.read_to_end(&mut output))
            .await
            .unwrap()
            .unwrap();
        assert!(output.is_empty());
        tokio::time::timeout(Duration::from_secs(1), async {
            while permits.available_permits() != CONNECTION_LIMIT {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
        assert!(TcpStream::connect(bound).await.is_err());
    }

    #[tokio::test]
    async fn met10_connection_saturation_rejects_without_waiting_and_drop_releases() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = socket.local_addr().unwrap();
        let mut listener = MetricsListener::new(socket, Duration::from_secs(2));
        let mut clients = Vec::new();
        let mut leases = Vec::new();
        for _ in 0..CONNECTION_LIMIT {
            clients.push(TcpStream::connect(bound).await.unwrap());
            leases.push(listener.accept().await.0);
        }
        assert_eq!(listener.connections.available_permits(), 0);
        let mut excess = TcpStream::connect(bound).await.unwrap();
        let next = tokio::spawn(async move { listener.accept().await });
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), excess.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        drop(leases.pop());
        let _recovered = TcpStream::connect(bound).await.unwrap();
        let (io, _) = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        drop(io);
        drop(leases);
        drop(clients);
    }
}
