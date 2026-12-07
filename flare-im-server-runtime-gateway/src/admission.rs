use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use flare_im_core_protocol_grpc::flare::gateway::v1::Route;
use flare_im_server_runtime_infra::auth::{
    circuit_breaker::{CircuitBreaker, Ticket},
    stated_reason::stated_reason,
};
use http::{HeaderMap, StatusCode};
use percent_encoding::percent_decode_str;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{auth::single_header, errors::GatewayError};

pub struct BudgetConfig {
    pub max_in_flight: usize,
    pub requests_per_second: u32,
    pub burst: u32,
    pub failure_threshold: u32,
    pub open_for: Duration,
}

pub struct Budget {
    permits: Arc<Semaphore>,
    bucket: Mutex<Bucket>,
    config: BudgetConfig,
    circuit: Arc<CircuitBreaker>,
}

struct Bucket {
    at: Instant,
    tokens: f64,
}

impl Budget {
    pub fn new(label: &'static str, config: BudgetConfig) -> Result<Self> {
        ensure!(
            config.max_in_flight > 0
                && config.max_in_flight <= Semaphore::MAX_PERMITS
                && config.requests_per_second > 0
                && config.burst > 0
                && config.failure_threshold > 0
                && !config.open_for.is_zero(),
            "invalid gateway budget"
        );
        Ok(Self {
            permits: Arc::new(Semaphore::new(config.max_in_flight)),
            bucket: Mutex::new(Bucket {
                at: Instant::now(),
                tokens: f64::from(config.burst),
            }),
            circuit: Arc::new(CircuitBreaker::new(
                label,
                config.failure_threshold,
                config.open_for,
                Duration::from_secs(1),
            )),
            config,
        })
    }

    /// Share this audience's breaker with other budgets and its private metrics.
    #[must_use]
    pub fn with_circuit(mut self, circuit: Arc<CircuitBreaker>) -> Self {
        self.circuit = circuit;
        self
    }

    pub(crate) fn enter(&self) -> Result<(OwnedSemaphorePermit, Ticket<'_>), GatewayError> {
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| limited())?;
        let ticket = self.circuit.try_admit().map_err(|_| {
            GatewayError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "UPSTREAM_CIRCUIT_OPEN",
                "upstream temporarily unavailable",
            )
        })?;
        let mut bucket = self.bucket.lock().map_err(|_| limited())?;
        let now = Instant::now();
        bucket.tokens = (bucket.tokens
            + now.duration_since(bucket.at).as_secs_f64()
                * f64::from(self.config.requests_per_second))
        .min(f64::from(self.config.burst));
        bucket.at = now;
        if bucket.tokens < 1.0 {
            return Err(limited());
        }
        bucket.tokens -= 1.0;
        Ok((permit, ticket))
    }
}

fn limited() -> GatewayError {
    GatewayError::new(
        StatusCode::TOO_MANY_REQUESTS,
        "REQUEST_BUDGET_EXHAUSTED",
        "request budget exhausted",
    )
}

pub struct Evidence {
    pub idempotency_key: Option<String>,
    pub audit_reason: Option<String>,
}

impl Evidence {
    pub fn read(headers: &HeaderMap, policy: &Route) -> Result<Self, GatewayError> {
        use flare_im_core_protocol_grpc::flare::gateway::v1::route::Requirement;
        let idempotency_key = single_header(headers, "idempotency-key")?
            .map(|key| {
                if key.is_empty()
                    || key.len() > 128
                    || !key.bytes().all(|byte| byte.is_ascii_graphic())
                {
                    return Err(GatewayError::invalid("INVALID_IDEMPOTENCY_KEY"));
                }
                Ok(key.to_owned())
            })
            .transpose()?;
        if policy.idempotency() == Requirement::Required && idempotency_key.is_none() {
            return Err(GatewayError::invalid("IDEMPOTENCY_KEY_REQUIRED"));
        }
        let audit_reason = single_header(headers, "x-audit-reason")?
            .map(|reason| {
                if reason.len() > 1536
                    || reason.as_bytes().iter().enumerate().any(|(index, byte)| {
                        *byte == b'%'
                            && !reason
                                .as_bytes()
                                .get(index + 1..index + 3)
                                .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
                    })
                {
                    return Err(GatewayError::invalid("INVALID_AUDIT_REASON"));
                }
                let decoded = percent_decode_str(reason)
                    .decode_utf8()
                    .map_err(|_| GatewayError::invalid("INVALID_AUDIT_REASON"))?;
                Ok::<_, GatewayError>(
                    stated_reason(&decoded)
                        .map_err(|_| GatewayError::invalid("INVALID_AUDIT_REASON"))?
                        .to_owned(),
                )
            })
            .transpose()?;
        Ok(Self {
            idempotency_key,
            audit_reason,
        })
    }
}
