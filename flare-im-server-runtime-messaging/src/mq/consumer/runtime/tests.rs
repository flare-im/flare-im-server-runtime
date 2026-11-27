use super::*;
use crate::mq::consumer::types::{ContentType, MessageAck, MessageContext};
use flare_im_server_runtime_base::context::Context;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{sync::Notify, time::timeout};

struct CountingAck {
    acked: Arc<AtomicUsize>,
    nacked: Arc<AtomicUsize>,
    termed: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MessageAck for CountingAck {
    async fn ack(&self) -> Result<(), ConsumerError> {
        self.acked.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn nack(&self) -> Result<(), ConsumerError> {
        self.nacked.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn term(&self) -> Result<(), ConsumerError> {
        self.termed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct BatchOnlyDispatcher {
    batch_calls: Arc<AtomicUsize>,
    fail: bool,
}

#[async_trait::async_trait]
impl Dispatcher for BatchOnlyDispatcher {
    async fn dispatch(&self, _message: Message) -> Result<MessageResult, ConsumerError> {
        Err(ConsumerError::Handler(
            "single dispatch should not be used".to_string(),
        ))
    }

    async fn dispatch_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(ConsumerError::Handler("batch failed".to_string()));
        }
        Ok(vec![MessageResult::Ack; messages.len()])
    }

    fn register(
        &mut self,
        _topic: String,
        _handler: Arc<dyn super::super::handler::MessageHandler>,
    ) -> Result<(), ConsumerError> {
        Ok(())
    }

    fn topics(&self) -> Vec<String> {
        vec!["test.topic".to_string()]
    }
}

struct RecordingBatchDispatcher {
    batches: Arc<Mutex<Vec<Vec<String>>>>,
}

#[async_trait::async_trait]
impl Dispatcher for RecordingBatchDispatcher {
    async fn dispatch(&self, _message: Message) -> Result<MessageResult, ConsumerError> {
        Err(ConsumerError::Handler(
            "single dispatch should not be used".to_string(),
        ))
    }

    async fn dispatch_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        let ids = messages
            .iter()
            .map(|message| message.context.message_id.clone())
            .collect::<Vec<_>>();
        self.batches.lock().await.push(ids);
        Ok(vec![MessageResult::Ack; messages.len()])
    }

    fn register(
        &mut self,
        _topic: String,
        _handler: Arc<dyn super::super::handler::MessageHandler>,
    ) -> Result<(), ConsumerError> {
        Ok(())
    }

    fn topics(&self) -> Vec<String> {
        vec!["test.topic".to_string()]
    }
}

struct ResultDispatcher {
    result: MessageResult,
}

#[async_trait::async_trait]
impl Dispatcher for ResultDispatcher {
    async fn dispatch(&self, _message: Message) -> Result<MessageResult, ConsumerError> {
        Ok(self.result.clone())
    }

    async fn dispatch_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        Ok(vec![self.result.clone(); messages.len()])
    }

    fn register(
        &mut self,
        _topic: String,
        _handler: Arc<dyn super::super::handler::MessageHandler>,
    ) -> Result<(), ConsumerError> {
        Ok(())
    }

    fn topics(&self) -> Vec<String> {
        vec!["test.topic".to_string()]
    }
}

struct CountingResultDispatcher {
    result: MessageResult,
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Dispatcher for CountingResultDispatcher {
    async fn dispatch(&self, _message: Message) -> Result<MessageResult, ConsumerError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.result.clone())
    }

    async fn dispatch_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![self.result.clone(); messages.len()])
    }

    fn register(
        &mut self,
        _topic: String,
        _handler: Arc<dyn super::super::handler::MessageHandler>,
    ) -> Result<(), ConsumerError> {
        Ok(())
    }

    fn topics(&self) -> Vec<String> {
        vec!["test.topic".to_string()]
    }
}

struct BlockingDispatcher {
    started: Arc<AtomicUsize>,
    release: Arc<Notify>,
}

#[async_trait::async_trait]
impl Dispatcher for BlockingDispatcher {
    async fn dispatch(&self, _message: Message) -> Result<MessageResult, ConsumerError> {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.release.notified().await;
        Ok(MessageResult::Ack)
    }

    async fn dispatch_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.release.notified().await;
        Ok(vec![MessageResult::Ack; messages.len()])
    }

    fn register(
        &mut self,
        _topic: String,
        _handler: Arc<dyn super::super::handler::MessageHandler>,
    ) -> Result<(), ConsumerError> {
        Ok(())
    }

    fn topics(&self) -> Vec<String> {
        vec!["test.topic".to_string()]
    }
}

struct VecFetcher {
    messages: VecDeque<Message>,
    fetches: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MessageFetcher for VecFetcher {
    async fn fetch(&mut self) -> Result<Option<Message>, ConsumerError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(self.messages.pop_front())
    }
}

struct CountingRetryPublisher {
    published: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RetryPublisher for CountingRetryPublisher {
    async fn publish_retry(
        &self,
        _message: &Message,
        _failure: FailureContext,
    ) -> Result<(), ConsumerError> {
        self.published.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct CountingDeadLetterPublisher {
    published: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl DeadLetterPublisher for CountingDeadLetterPublisher {
    async fn publish_dead_letter(
        &self,
        _message: &Message,
        _failure: FailureContext,
    ) -> Result<(), ConsumerError> {
        self.published.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn test_message(id: &str, ack_handle: Arc<dyn MessageAck>) -> Message {
    let ctx = Arc::new(Context::with_request_id(format!("req-{id}")));
    let mut context = MessageContext::new(ctx, "test.topic".to_string());
    context.message_id = id.to_string();
    Message::new(Vec::new(), ContentType::Raw, context).with_ack_handle(ack_handle)
}

fn keyed_test_message(id: &str, key: &str, ack_handle: Arc<dyn MessageAck>) -> Message {
    let mut message = test_message(id, ack_handle);
    message.context.key = Some(key.to_string());
    message
}

fn default_retry_policy() -> RetryPolicy {
    RetryPolicy::new(3, true)
}

#[tokio::test]
async fn run_with_shutdown_applies_backpressure_before_fetching_next_message() {
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: Arc::new(AtomicUsize::new(0)),
        nacked: Arc::new(AtomicUsize::new(0)),
        termed: Arc::new(AtomicUsize::new(0)),
    });
    let fetches = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    let mut fetcher = VecFetcher {
        messages: VecDeque::from(vec![
            test_message("m1", ack_handle.clone()),
            test_message("m2", ack_handle.clone()),
            test_message("m3", ack_handle),
        ]),
        fetches: fetches.clone(),
    };
    let runtime = ConsumerRuntime::new(
        ConsumerConfig::new().with_concurrency(1),
        Arc::new(BlockingDispatcher {
            started: started.clone(),
            release: release.clone(),
        }),
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    let handle =
        tokio::spawn(async move { runtime.run_with_shutdown(&mut fetcher, shutdown_rx).await });

    while started.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    shutdown_tx.send(()).unwrap();
    release.notify_waiters();

    timeout(Duration::from_secs(1), handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn process_batch_acks_all_messages_after_batch_success() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let dispatcher = Arc::new(BatchOnlyDispatcher {
        batch_calls: batch_calls.clone(),
        fail: false,
    });
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });

    let messages = vec![
        test_message("a", ack_handle.clone()),
        test_message("b", ack_handle.clone()),
        test_message("c", ack_handle),
    ];

    ConsumerRuntime::process_batch(
        dispatcher,
        messages,
        default_retry_policy(),
        None,
        None,
        None,
    )
    .await
    .expect("batch should succeed");

    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(acked.load(Ordering::SeqCst), 3);
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_batch_nacks_all_messages_after_batch_failure() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let dispatcher = Arc::new(BatchOnlyDispatcher {
        batch_calls: batch_calls.clone(),
        fail: true,
    });
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });

    let messages = vec![
        test_message("a", ack_handle.clone()),
        test_message("b", ack_handle.clone()),
        test_message("c", ack_handle),
    ];

    ConsumerRuntime::process_batch(
        dispatcher,
        messages,
        default_retry_policy(),
        None,
        None,
        None,
    )
    .await
    .expect("batch failure should be handled by native retry");

    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(acked.load(Ordering::SeqCst), 0);
    assert_eq!(nacked.load(Ordering::SeqCst), 3);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_ordered_batch_groups_by_key_and_preserves_key_order() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let dispatcher = Arc::new(RecordingBatchDispatcher {
        batches: batches.clone(),
    });
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });

    let messages = vec![
        keyed_test_message("a1", "user-a", ack_handle.clone()),
        keyed_test_message("b1", "user-b", ack_handle.clone()),
        keyed_test_message("a2", "user-a", ack_handle.clone()),
        keyed_test_message("b2", "user-b", ack_handle),
    ];

    ConsumerRuntime::process_ordered_batch(
        dispatcher,
        messages,
        default_retry_policy(),
        None,
        None,
        None,
        Arc::new(Mutex::new(HashMap::new())),
    )
    .await
    .expect("ordered batch should succeed");

    let mut actual = batches.lock().await.clone();
    actual.sort();
    assert_eq!(
        actual,
        vec![
            vec!["a1".to_string(), "a2".to_string()],
            vec!["b1".to_string(), "b2".to_string()],
        ]
    );
    assert_eq!(acked.load(Ordering::SeqCst), 4);
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_message_acks_duplicate_without_dispatch() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });
    let message = test_message("duplicate", ack_handle);
    let key = ConsumerRuntime::idempotency_key(&message);
    let store = Arc::new(InMemoryIdempotencyStore::default());
    store.record_consumed(&key).await.unwrap();

    ConsumerRuntime::process_message(
        Arc::new(CountingResultDispatcher {
            result: MessageResult::Ack,
            calls: calls.clone(),
        }),
        message,
        default_retry_policy(),
        None,
        None,
        Some(store),
    )
    .await
    .expect("duplicate should be acknowledged without dispatch");

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(acked.load(Ordering::SeqCst), 1);
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_message_records_consumed_after_ack() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });
    let message = test_message("fresh", ack_handle);
    let key = ConsumerRuntime::idempotency_key(&message);
    let store = Arc::new(InMemoryIdempotencyStore::default());

    ConsumerRuntime::process_message(
        Arc::new(CountingResultDispatcher {
            result: MessageResult::Ack,
            calls: calls.clone(),
        }),
        message,
        default_retry_policy(),
        None,
        None,
        Some(store.clone()),
    )
    .await
    .expect("fresh message should dispatch and record idempotency");

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(acked.load(Ordering::SeqCst), 1);
    assert!(store.is_consumed(&key).await.unwrap());
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_message_publishes_retry_then_acks_original() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let retry_published = Arc::new(AtomicUsize::new(0));
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });
    let retry_publisher: Arc<dyn RetryPublisher> = Arc::new(CountingRetryPublisher {
        published: retry_published.clone(),
    });

    ConsumerRuntime::process_message(
        Arc::new(ResultDispatcher {
            result: MessageResult::Nack,
        }),
        test_message("retry", ack_handle),
        default_retry_policy(),
        Some(retry_publisher),
        None,
        None,
    )
    .await
    .expect("retry handoff should succeed");

    assert_eq!(retry_published.load(Ordering::SeqCst), 1);
    assert_eq!(acked.load(Ordering::SeqCst), 1);
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn process_message_publishes_dlq_then_terms_original() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let dlq_published = Arc::new(AtomicUsize::new(0));
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });
    let dlq_publisher: Arc<dyn DeadLetterPublisher> = Arc::new(CountingDeadLetterPublisher {
        published: dlq_published.clone(),
    });

    ConsumerRuntime::process_message(
        Arc::new(ResultDispatcher {
            result: MessageResult::DeadLetter,
        }),
        test_message("dlq", ack_handle),
        default_retry_policy(),
        None,
        Some(dlq_publisher),
        None,
    )
    .await
    .expect("DLQ handoff should succeed");

    assert_eq!(dlq_published.load(Ordering::SeqCst), 1);
    assert_eq!(acked.load(Ordering::SeqCst), 0);
    assert_eq!(nacked.load(Ordering::SeqCst), 0);
    assert_eq!(termed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn process_message_without_dlq_publisher_does_not_term_original() {
    let acked = Arc::new(AtomicUsize::new(0));
    let nacked = Arc::new(AtomicUsize::new(0));
    let termed = Arc::new(AtomicUsize::new(0));
    let ack_handle: Arc<dyn MessageAck> = Arc::new(CountingAck {
        acked: acked.clone(),
        nacked: nacked.clone(),
        termed: termed.clone(),
    });

    ConsumerRuntime::process_message(
        Arc::new(ResultDispatcher {
            result: MessageResult::DeadLetter,
        }),
        test_message("dlq-missing", ack_handle),
        default_retry_policy(),
        None,
        None,
        None,
    )
    .await
    .expect_err("missing DLQ publisher must not silently term the message");

    assert_eq!(acked.load(Ordering::SeqCst), 0);
    assert_eq!(nacked.load(Ordering::SeqCst), 1);
    assert_eq!(termed.load(Ordering::SeqCst), 0);
}

/// 记录每次 NAK 请求的重投延迟（`None` 为立即重投）。
#[derive(Default)]
struct DelayRecordingAck {
    nacks: std::sync::Mutex<Vec<Option<Duration>>>,
    termed: AtomicUsize,
}

impl DelayRecordingAck {
    fn nacks(&self) -> Vec<Option<Duration>> {
        self.nacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[async_trait::async_trait]
impl MessageAck for DelayRecordingAck {
    async fn ack(&self) -> Result<(), ConsumerError> {
        Ok(())
    }

    async fn nack(&self) -> Result<(), ConsumerError> {
        self.nacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(None);
        Ok(())
    }

    async fn nack_with_delay(&self, delay: Duration) -> Result<(), ConsumerError> {
        self.nacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Some(delay));
        Ok(())
    }

    async fn term(&self) -> Result<(), ConsumerError> {
        self.termed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn redelivered(id: &str, retry_count: u32, ack: Arc<DelayRecordingAck>) -> Message {
    let mut message = test_message(id, ack);
    message.context.retry_count = retry_count;
    message
}

/// 配了退避的消费者：handler 的 Nack 与可重试错误都交给 broker 按 `retry_count`
/// 递增的延迟重投；没有配退避的保持立即 NAK。
#[tokio::test]
async fn native_retry_uses_the_configured_backoff_for_nack_and_retryable_errors() {
    let backoff = RetryBackoff::new(Duration::from_millis(500), Duration::from_secs(4));
    let config = ConsumerConfig::new()
        .with_max_retries(6)
        .with_retry_backoff(backoff);
    let policy = RetryPolicy::from(&config);
    assert_eq!(policy.max_retries, 6);

    let ack = Arc::new(DelayRecordingAck::default());
    for retry_count in 0..6 {
        ConsumerRuntime::process_message(
            Arc::new(ResultDispatcher {
                result: MessageResult::Nack,
            }),
            redelivered("nack", retry_count, ack.clone()),
            policy.clone(),
            None,
            None,
            None,
        )
        .await
        .expect("nack is handed back to the broker");
    }
    let millis = ack
        .nacks()
        .into_iter()
        .map(|delay| delay.map(|delay| delay.as_millis()))
        .collect::<Vec<_>>();
    assert_eq!(
        millis,
        vec![
            Some(500),
            Some(1_000),
            Some(2_000),
            Some(4_000),
            Some(4_000),
            Some(4_000)
        ]
    );
    assert_eq!(ack.termed.load(Ordering::SeqCst), 0);

    // 批量路径的整批错误同样带退避。
    let ack = Arc::new(DelayRecordingAck::default());
    let error_policy = policy.clone();
    ConsumerRuntime::process_batch(
        Arc::new(BatchOnlyDispatcher {
            batch_calls: Arc::new(AtomicUsize::new(0)),
            fail: true,
        }),
        vec![
            redelivered("batch-a", 0, ack.clone()),
            redelivered("batch-b", 3, ack.clone()),
        ],
        error_policy,
        None,
        None,
        None,
    )
    .await
    .expect("batch error is handed back to the broker");
    assert_eq!(
        ack.nacks(),
        vec![
            Some(Duration::from_millis(500)),
            Some(Duration::from_secs(4))
        ]
    );

    // 未配退避：立即 NAK，与原有行为一致。
    let ack = Arc::new(DelayRecordingAck::default());
    ConsumerRuntime::process_message(
        Arc::new(ResultDispatcher {
            result: MessageResult::Nack,
        }),
        redelivered("plain", 1, ack.clone()),
        RetryPolicy::from(&ConsumerConfig::new()),
        None,
        None,
        None,
    )
    .await
    .expect("nack is handed back to the broker");
    assert_eq!(ack.nacks(), vec![None]);
}

/// 退避只决定重投时机：用完 `max_retries` 次重试后仍按原规则进入 DLQ。
#[tokio::test]
async fn backoff_does_not_postpone_the_dead_letter_after_the_last_retry() {
    let producer = Arc::new(RecordingDeadLetters::default());
    let config = ConsumerConfig::new()
        .with_max_retries(2)
        .with_retry_backoff(RetryBackoff::new(
            Duration::from_secs(1),
            Duration::from_secs(1),
        ));
    let ack = Arc::new(DelayRecordingAck::default());
    let dead_letter: Arc<dyn DeadLetterPublisher> = producer.clone();
    ConsumerRuntime::process_message(
        Arc::new(ResultDispatcher {
            result: MessageResult::Nack,
        }),
        redelivered("last", 2, ack.clone()),
        RetryPolicy::from(&config),
        None,
        Some(dead_letter),
        None,
    )
    .await
    .expect("dead letter published");
    assert!(ack.nacks().is_empty());
    assert_eq!(ack.termed.load(Ordering::SeqCst), 1);
    assert_eq!(producer.published.load(Ordering::SeqCst), 1);
}

#[derive(Default)]
struct RecordingDeadLetters {
    published: AtomicUsize,
}

#[async_trait::async_trait]
impl DeadLetterPublisher for RecordingDeadLetters {
    async fn publish_dead_letter(
        &self,
        _message: &Message,
        _failure: FailureContext,
    ) -> Result<(), ConsumerError> {
        self.published.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
