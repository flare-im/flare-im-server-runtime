use std::{future::Future, sync::Arc, time::Duration};

use http::StatusCode;
use tokio::{
    sync::watch,
    time::{Instant, sleep, timeout},
};

use crate::gateway::errors::GatewayError;

const WATCH_CONFIRM_INTERVAL: Duration = Duration::from_secs(20);
const STALE_AFTER: Duration = Duration::from_secs(60);

pub struct Versioned<T> {
    pub version: u64,
    pub value: T,
}

struct Confirmed<T> {
    snapshot: Arc<Versioned<T>>,
    at: Instant,
}

pub trait SnapshotSource<T>: Send + Sync {
    fn snapshot(&self) -> impl Future<Output = Result<Versioned<T>, tonic::Status>> + Send;
    /// Return the current version even without a change, at least every 20 seconds.
    fn watch_version(
        &self,
        current: u64,
    ) -> impl Future<Output = Result<u64, tonic::Status>> + Send;
}

pub struct Snapshot<T> {
    value: watch::Receiver<Option<Arc<Confirmed<T>>>>,
}

impl<T> Clone for Snapshot<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
        }
    }
}

impl<T: Send + Sync + 'static> Snapshot<T> {
    /// Publish current age at scrape time, including during a disconnected Watch.
    /// A negative value means the first snapshot has not been confirmed.
    pub fn register_age_metric(
        &self,
        registry: &prometheus::Registry,
        material: &str,
    ) -> Result<(), prometheus::Error> {
        let options = prometheus::Opts::new(
            "gateway_auth_material_age_seconds",
            "Time since the last successful authentication material confirmation",
        )
        .const_label("material", material);
        registry.register(Box::new(SnapshotAge {
            gauge: prometheus::Gauge::with_opts(options)?,
            snapshot: self.clone(),
        }))
    }
}

struct SnapshotAge<T> {
    gauge: prometheus::Gauge,
    snapshot: Snapshot<T>,
}

impl<T: Send + Sync + 'static> prometheus::core::Collector for SnapshotAge<T> {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.gauge.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.gauge
            .set(self.snapshot.age().map_or(-1.0, |age| age.as_secs_f64()));
        self.gauge.collect()
    }
}

impl<T> Snapshot<T> {
    pub fn channel() -> (Self, SnapshotUpdater<T>) {
        let (sender, value) = watch::channel(None);
        (Self { value }, SnapshotUpdater { sender })
    }

    pub fn age(&self) -> Option<Duration> {
        self.value.borrow().as_ref().map(|value| value.at.elapsed())
    }

    /// Wait for the existing subscription to publish material that covers a
    /// verified credential. This never fetches material on the request path.
    pub async fn wait_for_fresh(
        &self,
        budget: Duration,
        covers: impl Fn(&T) -> bool,
    ) -> Result<Arc<Versioned<T>>, GatewayError> {
        let mut updates = self.value.clone();
        let wait = async {
            loop {
                let current = self.require_fresh()?;
                if covers(&current.value) {
                    return Ok(current);
                }
                updates.changed().await.map_err(|_| pending())?;
            }
        };
        timeout(budget, wait).await.map_err(|_| pending())?
    }

    pub fn require_fresh(&self) -> Result<Arc<Versioned<T>>, GatewayError> {
        let value = self.value.borrow();
        match value.as_ref() {
            None => Err(GatewayError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "AUTH_MATERIAL_NOT_READY",
                "authentication material is loading",
            )),
            Some(value) if value.at.elapsed() > STALE_AFTER => Err(GatewayError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "AUTH_MATERIAL_STALE",
                "authentication material is stale",
            )),
            Some(value) => Ok(value.snapshot.clone()),
        }
    }
}

fn pending() -> GatewayError {
    GatewayError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "AUTH_MATERIAL_PENDING",
        "authentication material is awaiting confirmation",
    )
}

pub struct SnapshotUpdater<T> {
    sender: watch::Sender<Option<Arc<Confirmed<T>>>>,
}

impl<T> SnapshotUpdater<T> {
    /// An older snapshot never refreshes or rolls back the current version.
    pub fn publish(&self, snapshot: Versioned<T>) -> bool {
        self.sender.send_if_modified(|current| {
            if let Some(current) = current {
                if current.snapshot.version > snapshot.version {
                    return false;
                }
                if current.snapshot.version == snapshot.version {
                    *current = Arc::new(Confirmed {
                        snapshot: current.snapshot.clone(),
                        at: Instant::now(),
                    });
                    return true;
                }
            }
            *current = Some(Arc::new(Confirmed {
                snapshot: Arc::new(snapshot),
                at: Instant::now(),
            }));
            true
        })
    }

    pub fn confirm(&self, version: u64) -> bool {
        self.sender.send_if_modified(|current| {
            let Some(current) = current
                .as_mut()
                .filter(|current| current.snapshot.version == version)
            else {
                return false;
            };
            *current = Arc::new(Confirmed {
                snapshot: current.snapshot.clone(),
                at: Instant::now(),
            });
            true
        })
    }

    /// Own the single writer loop; drop or cancel the returned future to stop it.
    pub async fn run(self, source: impl SnapshotSource<T>) {
        while !self.sender.is_closed() {
            let version = self
                .sender
                .borrow()
                .as_ref()
                .map(|value| value.snapshot.version);
            if let Some(version) = version {
                let started = Instant::now();
                match timeout(
                    WATCH_CONFIRM_INTERVAL + Duration::from_secs(5),
                    source.watch_version(version),
                )
                .await
                {
                    Ok(Ok(confirmed)) if confirmed == version => {
                        self.confirm(version);
                        tokio::time::sleep_until(started + Duration::from_secs(1)).await;
                        continue;
                    }
                    Ok(Ok(observed)) if observed > version => {
                        if let Ok(Ok(snapshot)) =
                            timeout(WATCH_CONFIRM_INTERVAL, source.snapshot()).await
                            && snapshot.version >= observed
                        {
                            self.publish(snapshot);
                            continue;
                        }
                    }
                    _ => {}
                }
            } else if let Ok(Ok(snapshot)) =
                timeout(WATCH_CONFIRM_INTERVAL, source.snapshot()).await
            {
                self.publish(snapshot);
                continue;
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}
