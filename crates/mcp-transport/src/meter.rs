//! All transports for a tenant share one budget and one blocking writer.
//! A dropped future never implies that dispatch was definitely prevented.
use std::{fmt, sync::Arc};
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::Instant,
};

pub trait Admission: Send + Sync + 'static {
    /// False only for a failed dependency, never for a normal policy denial.
    fn is_available(&self) -> bool {
        true
    }

    /// Read-only metadata check. Only called on a bounded blocking worker.
    fn storage_available(&self) -> bool {
        true
    }

    /// Check a policy that does not require compensation on a pre-send veto.
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool;

    /// Durable meters override this method to issue a single-use reversal
    /// for the exact entry written. Stateless policies need only implement admit.
    fn prepare(
        self: Arc<Self>,
        market: &'static str,
        account: Box<str>,
        endpoint: &'static str,
    ) -> Option<Reservation> {
        self.admit(market, &account, endpoint)
            .then(Reservation::unmetered)
    }
}

/// A caller may reverse only a confirmed pre-dispatch refusal. Dropping this
/// value (including on timeout or cancellation) retains the durable charge.
#[must_use]
pub struct Reservation {
    reverse: Option<Box<dyn FnOnce() -> bool + Send>>,
    writer: Option<Writer>,
}

impl Reservation {
    pub(crate) const fn unmetered() -> Self {
        Self {
            reverse: None,
            writer: None,
        }
    }

    pub fn reversible(reverse: impl FnOnce() -> bool + Send + 'static) -> Self {
        Self {
            reverse: Some(Box::new(reverse)),
            writer: None,
        }
    }

    /// Consumes the only reversal capability. The writer stays occupied even
    /// if the caller is cancelled during the compensating fsync.
    pub async fn cancel_before_send(self) -> bool {
        let Some(reverse) = self.reverse else {
            return true;
        };
        let writer = self.writer;
        tokio::task::spawn_blocking(move || {
            let _writer = writer;
            reverse()
        })
        .await
        .unwrap_or(false)
    }
}

struct Lane {
    policy: Arc<dyn Admission>,
    writer: Arc<Mutex<()>>,
    // A slow metadata probe must neither hold nor wait for the writer.
    probe: Arc<Mutex<()>>,
    // This lock protects a single timestamp and never spans I/O or an await.
    started: std::sync::Mutex<Option<Instant>>,
}

impl Lane {
    fn is_available(&self) -> bool {
        let timely = self.started.lock().is_ok_and(|start| {
            start.is_none_or(|at| at.elapsed() < crate::marketplace_quota::OPERATION_TIMEOUT)
        });
        timely && self.policy.is_available()
    }
}

struct Writer {
    lane: Arc<Lane>,
    _permit: OwnedMutexGuard<()>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Clear the timestamp before releasing the permit to the next writer.
        if let Ok(mut start) = self.lane.started.lock() {
            *start = None;
        }
    }
}

/// Owner-operated processes may run without a meter. Commercial workers attach
/// their policy to each transport during construction, before accepting calls.
#[derive(Clone, Default)]
pub struct Budget(Option<Arc<Lane>>);

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget")
            .field("configured", &self.0.is_some())
            .finish()
    }
}

/// A borrowed, single-use charge. Constructing it performs no I/O.
pub struct Charge<'a> {
    budget: &'a Budget,
    market: &'static str,
    account: &'a str,
    endpoint: &'static str,
}

impl Charge<'_> {
    pub(crate) const fn is_metered(&self) -> bool {
        self.budget.0.is_some()
    }

    pub async fn reserve(self) -> bool {
        self.prepare().await.is_some()
    }

    pub async fn prepare(self) -> Option<Reservation> {
        let Some(job) = self.writer().await else {
            return Some(Reservation::unmetered());
        };
        job.persist().await
    }

    // Wait asynchronously before acquiring a quota lease or allocating an
    // owned account. Cancelling a waiter never queues a blocking task.
    pub(crate) async fn writer(self) -> Option<WriteJob> {
        let lane = self.budget.0.as_ref()?;
        let writer = Arc::clone(&lane.writer).lock_owned().await;
        Some(WriteJob {
            writer: Writer {
                lane: Arc::clone(lane),
                _permit: writer,
            },
            market: self.market,
            account: self.account.into(),
            endpoint: self.endpoint,
        })
    }
}

pub(crate) struct WriteJob {
    writer: Writer,
    market: &'static str,
    account: Box<str>,
    endpoint: &'static str,
}

impl WriteJob {
    pub(crate) async fn persist(self) -> Option<Reservation> {
        *self.writer.lane.started.lock().ok()? = Some(Instant::now());
        tokio::task::spawn_blocking(move || {
            let mut receipt = Arc::clone(&self.writer.lane.policy).prepare(
                self.market,
                self.account,
                self.endpoint,
            )?;
            receipt.writer = Some(self.writer);
            Some(receipt)
        })
        .await
        .ok()
        .flatten()
    }
}

impl Budget {
    #[must_use]
    pub const fn charge<'a>(
        &'a self,
        market: &'static str,
        account: &'a str,
        endpoint: &'static str,
    ) -> Charge<'a> {
        Charge {
            budget: self,
            market,
            account,
            endpoint,
        }
    }

    #[must_use]
    pub fn new(policy: Arc<dyn Admission>) -> Self {
        Self(Some(Arc::new(Lane {
            policy,
            writer: Arc::new(Mutex::new(())),
            probe: Arc::new(Mutex::new(())),
            started: std::sync::Mutex::new(None),
        })))
    }

    #[must_use]
    pub fn is_available(&self) -> bool {
        self.0.as_deref().is_none_or(Lane::is_available)
    }

    /// Check the snapshot without reading or rewriting the ledger. A timed-out
    /// caller leaves the permit with the worker until the filesystem returns.
    pub async fn preflight(&self) -> bool {
        let Some(lane) = &self.0 else {
            return true;
        };
        if !lane.is_available() {
            return false;
        }
        let permit = Arc::clone(&lane.probe).lock_owned().await;
        let policy = Arc::clone(&lane.policy);
        let available = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            policy.storage_available()
        })
        .await
        .unwrap_or(false);
        available && lane.is_available()
    }

    pub async fn reserve(
        &self,
        market: &'static str,
        account: &str,
        endpoint: &'static str,
    ) -> bool {
        self.charge(market, account, endpoint).reserve().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };
    use tokio::{sync::Notify, time::timeout};

    struct Slow {
        entered: Notify,
        resume: Mutex<mpsc::Receiver<()>>,
        calls: AtomicUsize,
    }

    impl Slow {
        fn wait_first(&self) {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.entered.notify_one();
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        }
    }

    impl Admission for Slow {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            self.wait_first();
            true
        }
    }

    #[tokio::test]
    async fn cancelled_storage_probe_stays_bounded_without_holding_the_writer() {
        struct SlowProbe(Slow);
        impl Admission for SlowProbe {
            fn storage_available(&self) -> bool {
                self.0.wait_first();
                true
            }
            fn admit(&self, _: &str, _: &str, _: &str) -> bool {
                true
            }
        }

        let (send, receive) = mpsc::channel();
        let probe = Arc::new(SlowProbe(Slow {
            entered: Notify::new(),
            resume: Mutex::new(receive),
            calls: AtomicUsize::new(0),
        }));
        let budget = Budget::new(Arc::clone(&probe) as Arc<dyn Admission>);
        tokio::select! {
            () = probe.0.entered.notified() => {}
            value = budget.preflight() => panic!("probe ended before release: {value}"),
        }
        for _ in 0..32 {
            tokio::select! {
                biased;
                value = budget.preflight() => panic!("unexpected probe result: {value}"),
                () = std::future::ready(()) => {}
            }
        }
        assert!(budget.reserve("wb", "one", "/test").await);
        send.send(()).unwrap();
        assert!(budget.preflight().await);
        assert_eq!(probe.0.calls.load(Ordering::SeqCst), 2);
    }

    async fn cancelled_writer() -> (Budget, Arc<Slow>, mpsc::Sender<()>) {
        let (send, receive) = mpsc::channel();
        let slow = Arc::new(Slow {
            entered: Notify::new(),
            resume: Mutex::new(receive),
            calls: AtomicUsize::new(0),
        });
        let budget = Budget::new(Arc::clone(&slow) as Arc<dyn Admission>);
        let mut active = Box::pin(budget.reserve("wb", "one", "/test"));
        tokio::select! {
            () = slow.entered.notified() => {}
            value = &mut active => panic!("worker ended before release: {value}"),
        }
        drop(active);
        (budget, slow, send)
    }

    #[tokio::test]
    async fn a_stalled_writer_withdraws_readiness_even_after_caller_cancellation() {
        let (budget, _slow, send) = cancelled_writer().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        let normal = budget.is_available();
        tokio::time::advance(Duration::from_secs(4)).await;
        let stalled = budget.is_available();
        tokio::time::resume();
        send.send(()).unwrap();
        assert!(normal);
        assert!(!stalled);
        assert!(
            timeout(Duration::from_secs(5), budget.reserve("wb", "one", "/test"))
                .await
                .unwrap()
        );
        assert!(budget.is_available());
    }

    #[tokio::test]
    async fn cancelled_waiters_do_not_enqueue_or_persist_more_charges() {
        let (budget, slow, send) = cancelled_writer().await;
        let sibling = budget.clone();
        // Poll every waiter once and cancel it while the first write is blocked.
        for _ in 0..32 {
            tokio::select! {
                biased;
                result = sibling.reserve("wb", "one", "/test") => panic!("unexpected admission: {result}"),
                () = std::future::ready(()) => {}
            }
        }
        send.send(()).unwrap();
        assert!(
            timeout(Duration::from_secs(5), budget.reserve("wb", "one", "/test"))
                .await
                .unwrap()
        );
        assert_eq!(slow.calls.load(Ordering::SeqCst), 2);
    }
}
