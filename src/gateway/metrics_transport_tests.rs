//! Transport-only tests. All sockets belong to the test and bind loopback port zero.
//! These do not exercise an installed service, a database, or the nine-container stack.

use super::*;
use std::future::poll_fn;
use std::task::Waker;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};

const TEST_BOUND: Duration = Duration::from_secs(2);
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

async fn pair(deadline: Duration, small_buffers: bool) -> (MetricsIo, TcpStream, Arc<Semaphore>) {
    let socket = TcpSocket::new_v4().unwrap();
    if small_buffers {
        socket.set_send_buffer_size(4096).unwrap();
    }
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(8).unwrap();
    let bound = listener.local_addr().unwrap();
    let mut listener = MetricsListener::new(listener, deadline);
    let permits = listener.connections.clone();
    let client = TcpSocket::new_v4().unwrap();
    if small_buffers {
        client.set_recv_buffer_size(4096).unwrap();
    }
    let peer = timeout(TEST_BOUND, client.connect(bound))
        .await
        .unwrap()
        .unwrap();
    peer.set_nodelay(true).unwrap();
    let (io, _) = timeout(TEST_BOUND, listener.accept()).await.unwrap();
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT - 1);
    (io, peer, permits)
}

/// A barrier proves the fragment is buffered, but no byte has reached the caller.
async fn prefix_pending(io: &mut MetricsIo, expected_length: usize) {
    let mut output = [0xcc; 8];
    timeout(
        TEST_BOUND,
        poll_fn(|cx| {
            let mut buffer = ReadBuf::new(&mut output);
            match Pin::new(&mut *io).poll_read(cx, &mut buffer) {
                Poll::Pending if io.prefix_len == expected_length => {
                    assert!(buffer.filled().is_empty());
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
                Poll::Ready(result) => {
                    panic!("partial H2 prefix must remain pending: {result:?}")
                }
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(output, [0xcc; 8]);
}

async fn expect_terminal_h2_error(io: &mut MetricsIo) {
    for _ in 0..3 {
        let mut output = [0xcc; 8];
        let error = timeout(TEST_BOUND, io.read(&mut output))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "metrics requires HTTP/1");
        assert_eq!(output, [0xcc; 8]);
    }
}

async fn wait_permits(permits: &Semaphore, expected: usize) {
    timeout(TEST_BOUND, async {
        while permits.available_permits() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

struct Server {
    bound: SocketAddr,
    permits: Arc<Semaphore>,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl Server {
    async fn start(deadline: Duration) -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = MetricsListener::new(socket, deadline);
        let bound = listener.address().unwrap();
        let permits = listener.connections.clone();
        let (shutdown, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                metrics_router(bound, || Some("fixture_metrics 1\n".into())),
            )
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        Self {
            bound,
            permits,
            shutdown: Some(shutdown),
            task: Some(task),
        }
    }

    async fn stop(&mut self) {
        self.shutdown.take().unwrap().send(()).unwrap();
        let mut task = self.task.take().unwrap();
        match timeout(CONNECTION_DEADLINE, &mut task).await {
            Ok(result) => result.unwrap(),
            Err(_) => {
                task.abort();
                let _ = task.await;
                panic!("private metrics did not shut down within the production 2s budget");
            }
        }
        assert_eq!(self.permits.available_permits(), CONNECTION_LIMIT);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(task) = self.task.take() {
            // Only this test's listener task; accepted IO also has its own deadline.
            task.abort();
        }
    }
}

fn get_request(bound: SocketAddr) -> Vec<u8> {
    format!("GET /metrics HTTP/1.1\r\nHost: {bound}\r\n\r\n").into_bytes()
}

/// Consume exactly one fixed-length response, leaving the connection open.
async fn read_response(peer: &mut TcpStream) -> Vec<u8> {
    timeout(TEST_BOUND, async {
        let mut response = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let read = peer.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "metrics response closed before its body completed");
            response.extend_from_slice(&chunk[..read]);
            assert!(response.len() <= MAX_RESPONSE_BYTES + 4096);
            let Some(headers_end) = response.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let headers = std::str::from_utf8(&response[..headers_end]).unwrap();
            assert!(headers.starts_with("HTTP/1.1 200"));
            let length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .expect("the metrics String body must have a known length")
                .1
                .trim()
                .parse::<usize>()
                .unwrap();
            assert!(length <= MAX_RESPONSE_BYTES);
            let complete = headers_end + 4 + length;
            assert!(
                response.len() <= complete,
                "unexpected additional response bytes"
            );
            if response.len() == complete {
                return response;
            }
        }
    })
    .await
    .unwrap()
}

async fn expect_closed(peer: &mut TcpStream) {
    let mut output = [0; 1];
    match timeout(TEST_BOUND, peer.read(&mut output)).await.unwrap() {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        result => panic!("test connection must close without protocol bytes: {result:?}"),
    }
}

#[tokio::test]
async fn met11_h2_preface_single_block_is_terminal_and_releases_connection() {
    let (mut io, mut peer, permits) = pair(Duration::from_secs(1), false).await;
    peer.write_all(H2_PREFACE).await.unwrap();
    expect_terminal_h2_error(&mut io).await;
    drop(io);
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT);
    expect_closed(&mut peer).await;
}

#[tokio::test]
async fn met12_fragmented_h2_prefix_never_exposes_bytes_and_stays_rejected() {
    let (mut io, mut peer, permits) = pair(Duration::from_secs(1), false).await;
    for (index, byte) in b"PRI".iter().enumerate() {
        peer.write_all(&[*byte]).await.unwrap();
        prefix_pending(&mut io, index + 1).await;
    }
    peer.write_all(b" ").await.unwrap();
    expect_terminal_h2_error(&mut io).await;
    drop(io);
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT);
    expect_closed(&mut peer).await;
}

#[tokio::test]
async fn met13_get_fragments_small_and_zero_read_buf_are_lossless() {
    let (mut io, mut peer, permits) = pair(Duration::from_secs(1), false).await;
    let request = b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1:9901\r\n\r\n";
    // Even with readable socket bytes, a zero-capacity read must not consume them.
    peer.write_all(&request[..3]).await.unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut empty = [];
    let mut empty_buffer = ReadBuf::new(&mut empty);
    assert!(matches!(
        Pin::new(&mut io).poll_read(&mut cx, &mut empty_buffer),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(io.prefix_len, 0);
    assert!(!io.prefix_checked);
    let mut received = Vec::new();
    for index in 0..request.len() {
        if index >= 3 {
            peer.write_all(&request[index..index + 1]).await.unwrap();
        }
        let mut byte = [0];
        timeout(TEST_BOUND, io.read_exact(&mut byte))
            .await
            .unwrap()
            .unwrap();
        received.push(byte[0]);
        let drained = io.prefix_drained;
        let mut empty_buffer = ReadBuf::new(&mut empty);
        assert!(matches!(
            Pin::new(&mut io).poll_read(&mut cx, &mut empty_buffer),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(io.prefix_drained, drained);
    }
    assert_eq!(received, request);
    drop(peer);
    let mut byte = [0];
    assert_eq!(
        timeout(TEST_BOUND, io.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    drop(io);
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT);
}

#[tokio::test]
async fn met14_half_h2_prefix_expires_without_exposing_buffered_bytes() {
    let (mut io, mut peer, permits) = pair(Duration::from_millis(80), false).await;
    peer.write_all(b"PR").await.unwrap();
    prefix_pending(&mut io, 2).await;
    let mut output = [0xcc; 8];
    let error = timeout(TEST_BOUND, io.read(&mut output))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(output, [0xcc; 8]);
    drop(io);
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT);
    expect_closed(&mut peer).await;
}

#[tokio::test]
async fn met15_actual_keepalive_requests_do_not_renew_accept_deadline() {
    let deadline = Duration::from_millis(300);
    let mut server = Server::start(deadline).await;
    let mut peer = TcpStream::connect(server.bound).await.unwrap();
    wait_permits(&server.permits, CONNECTION_LIMIT - 1).await;
    let observed_accept = Instant::now();
    let request = get_request(server.bound);
    peer.write_all(&request).await.unwrap();
    read_response(&mut peer).await;
    // This is a deliberate time-phase boundary, not an arbitrary readiness sleep.
    tokio::time::sleep_until(observed_accept + deadline * 2 / 3).await;
    assert_eq!(server.permits.available_permits(), CONNECTION_LIMIT - 1);
    peer.write_all(&request).await.unwrap();
    read_response(&mut peer).await;
    let mut output = [0; 1];
    let result = timeout_at(
        observed_accept + deadline + Duration::from_millis(50),
        peer.read(&mut output),
    )
    .await
    .expect("second request must not reset the accepted connection's deadline");
    assert!(matches!(result, Ok(0)));
    wait_permits(&server.permits, CONNECTION_LIMIT).await;
    server.stop().await;
}

#[tokio::test]
async fn met16_shutdown_with_four_active_slow_headers_releases_and_rebinds() {
    let mut server = Server::start(Duration::from_millis(100)).await;
    let mut peers = Vec::new();
    for _ in 0..CONNECTION_LIMIT {
        let mut peer = TcpStream::connect(server.bound).await.unwrap();
        peer.write_all(b"GET /metrics HTTP/1.1\r\nHost:")
            .await
            .unwrap();
        peers.push(peer);
    }
    wait_permits(&server.permits, 0).await;
    // Signal while all four connections are active, rather than after expiry.
    let shutdown_started = Instant::now();
    server.stop().await;
    assert!(shutdown_started.elapsed() <= CONNECTION_DEADLINE);
    for peer in &mut peers {
        expect_closed(peer).await;
    }
    let rebound = TcpListener::bind(server.bound).await.unwrap();
    assert_eq!(rebound.local_addr().unwrap(), server.bound);
}

#[tokio::test]
async fn met17_backpressured_write_flush_and_shutdown_obey_deadline() {
    let (mut io, _nonreading_peer, permits) = pair(Duration::from_millis(150), true).await;
    timeout(TEST_BOUND, io.socket.writable())
        .await
        .unwrap()
        .unwrap();
    let block = [0; 16 * 1024];
    // Observe actual socket backpressure, without an unbounded filler or fake IO.
    let mut written = 0usize;
    timeout(
        TEST_BOUND,
        poll_fn(|cx| {
            loop {
                match Pin::new(&mut io).poll_write(cx, &block) {
                    Poll::Pending => return Poll::Ready(()),
                    Poll::Ready(Ok(count)) => {
                        assert_ne!(count, 0);
                        written += count;
                        assert!(
                            written <= 16 * 1024 * 1024,
                            "test socket never backpressured"
                        );
                    }
                    Poll::Ready(Err(error)) => panic!("backpressure fixture failed: {error:?}"),
                }
            }
        }),
    )
    .await
    .unwrap();
    assert_ne!(written, 0, "the fixture must write before it blocks");
    let pending_payload = vec![0; 1024 * 1024];
    let error = timeout(TEST_BOUND, io.write_all(&pending_payload))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    // TcpStream flush normally completes immediately; the expired IO gate must
    // still reject it and shutdown rather than silently bypassing the deadline.
    assert_eq!(
        io.flush().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(
        io.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    drop(io);
    assert_eq!(permits.available_permits(), CONNECTION_LIMIT);
}

#[tokio::test]
async fn met18_actual_auto_server_rejects_h2_then_accepts_http1() {
    let mut server = Server::start(Duration::from_millis(300)).await;
    let mut h2 = TcpStream::connect(server.bound).await.unwrap();
    h2.write_all(H2_PREFACE).await.unwrap();
    expect_closed(&mut h2).await;
    wait_permits(&server.permits, CONNECTION_LIMIT).await;
    let mut http1 = TcpStream::connect(server.bound).await.unwrap();
    http1.write_all(&get_request(server.bound)).await.unwrap();
    let response = read_response(&mut http1).await;
    assert!(response.windows(8).any(|window| window == b"no-store"));
    drop(http1);
    wait_permits(&server.permits, CONNECTION_LIMIT).await;
    server.stop().await;
}
