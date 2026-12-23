use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use futures_util::future::BoxFuture;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_postgres::AsyncMessage;

use crate::scaling::FOREVER;
use crate::*;

/// How long workers find nothing before they sleep.
pub(crate) const QUIET: Duration = Duration::from_millis(250);

pub(crate) type Connect =
    Arc<dyn Fn(Arc<Signal>) -> BoxFuture<'static, Result<Client>> + Send + Sync>;

/// Wakes one run's sleeper.
#[derive(Default)]
pub(crate) struct Signal {
    pub requested: Notify,
    /// Whether PostgreSQL ended the sleep, or the session that would have told.
    pub signalled: AtomicBool,
    roused: AtomicBool,
    woken: Notify,
}

impl Signal {
    /// Asks for a sleep.
    pub fn request(&self) {
        self.signalled.store(false, Relaxed);
        self.roused.store(false, Relaxed);
        self.requested.notify_one();
    }

    pub fn rouse(&self) {
        self.roused.store(true, Relaxed);
        self.woken.notify_one();
    }

    fn notify(&self) {
        self.signalled.store(true, Relaxed);
        self.rouse();
    }

    async fn rest(&self, until: Instant, stop: &CancellationToken) {
        while !self.roused.load(Relaxed) {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = self.woken.notified() => {}
                _ = tokio::time::sleep_until(until) => return,
            }
        }
    }
}

pub(crate) fn connect<T>(mut config: postgres::Config, tls: T) -> Connect
where
    T: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send,
    T::TlsConnect: Send,
    <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // Without frequent probes, a silently dropped session would go unnoticed.
    config
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);
    Arc::new(move |signal| {
        let (config, tls) = (config.clone(), tls.clone());
        Box::pin(async move {
            let (client, mut connection) = config.connect(tls).await?;
            tokio::spawn(async move {
                while let Some(Ok(message)) = poll_fn(|cx| connection.poll_message(cx)).await {
                    if let AsyncMessage::Notification(_) = message {
                        signal.notify();
                    }
                }
                // Notifications may be lost, so look for work and then sleep on a new session.
                signal.notify();
            });
            Ok(client)
        })
    })
}

/// The listening session of one worker run.
pub(crate) struct Sleeper<'a> {
    connect: &'a Connect,
    group: &'a str,
    scheduled: bool,
    signal: &'a Arc<Signal>,
    client: Option<Client>,
}

impl<'a> Sleeper<'a> {
    pub fn new(
        connect: &'a Connect,
        group: &'a str,
        scheduled: bool,
        signal: &'a Arc<Signal>,
    ) -> Self {
        Self {
            connect,
            group,
            scheduled,
            signal,
            client: None,
        }
    }

    /// Returns once there may be work or `stop` is cancelled: false if there was work already.
    /// `rise` runs first, before the session has settled.
    pub async fn sleep(&mut self, stop: &CancellationToken, rise: impl Fn(bool)) -> Result<bool> {
        let client = match self.client.take().filter(|client| !client.is_closed()) {
            Some(client) => client,
            None => {
                let client = tokio::select! {
                    _ = stop.cancelled() => return Ok(false),
                    client = (self.connect)(self.signal.clone()) => client?,
                };
                client
                    .execute(
                        "SELECT tammarpg.listen_events($1,$2)",
                        &[&self.group, &self.scheduled],
                    )
                    .await?;
                client
            }
        };
        let slept = self.lie_down(&client, stop, rise).await;
        if client.is_closed() {
            self.signal.notify();
            return Ok(true);
        }
        self.client = Some(client);
        slept
    }

    async fn lie_down(
        &self,
        client: &Client,
        stop: &CancellationToken,
        rise: impl Fn(bool),
    ) -> Result<bool> {
        let row = client
            .query_one(
                "SELECT * FROM tammarpg.arm_event_sleep($1,$2)",
                &[&self.group, &self.scheduled],
            )
            .await?;
        let Some(id) = row.try_get::<_, Option<i32>>(0)? else {
            return Ok(false);
        };
        let result = self.rest(client, row.try_get(1)?, stop).await;
        if let Ok(slept) = result {
            rise(slept);
        }
        client
            .execute(
                "SELECT tammarpg.disarm_event_sleep($1,$2,$3)",
                &[&self.group, &self.scheduled, &id],
            )
            .await?;
        result
    }

    async fn rest(
        &self,
        client: &Client,
        wait: Option<i32>,
        stop: &CancellationToken,
    ) -> Result<bool> {
        let after = |wait: Option<i32>| {
            Instant::now() + wait.map_or(FOREVER, |ms| Duration::from_millis(ms.max(0) as u64))
        };
        let mut until = after(wait);
        let mut holders: Option<Vec<String>> = None;
        let mut pause = Duration::from_millis(1);
        loop {
            // Transactions that were open before the sleeper became visible may still commit work
            // without a signal.
            let row = client
                .query_one(
                    "SELECT * FROM tammarpg.check_event_sleep($1,$2,$3)",
                    &[&self.group, &self.scheduled, &holders],
                )
                .await?;
            until = until.min(after(row.try_get(1)?));
            let now = Instant::now();
            if self.signal.roused.load(Relaxed) || stop.is_cancelled() || until <= now {
                return Ok(false);
            }
            let left: Vec<String> = row.try_get(0)?;
            if left.is_empty() {
                self.signal.rest(until, stop).await;
                return Ok(true);
            }
            holders = Some(left);
            self.signal.rest(until.min(now + pause), stop).await;
            pause = QUIET.min(pause * 2);
        }
    }
}
