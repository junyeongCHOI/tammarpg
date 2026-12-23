//! Database tests for cancelling, unlimited retries and sleeping workers.
//! Set TAMMARPG_TOPICS_DATABASE and the usual PG* variables to run them; otherwise they skip.

use std::convert::Infallible;
use std::env;
use std::time::Duration;

use tammarpg::postgres::{Client, Config, NoTls};
use tammarpg::{
    CancelResult, CancellationToken, ConsumeOptions, ConsumerGroupOptions, Event, LaneId,
    ProcessOptions, Queue, UNLIMITED_RETRIES, Uuid, WorkerOptions, WorkerPoolOptions, uuid7,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Instant, sleep, timeout};

fn config() -> Option<Config> {
    let Ok(database) = env::var("TAMMARPG_TOPICS_DATABASE") else {
        eprintln!("skipped: set TAMMARPG_TOPICS_DATABASE to run database tests");
        return None;
    };
    let mut config = Config::new();
    let host = env::var("PGHOST").unwrap_or_else(|_| "127.0.0.1".into());
    if host.starts_with('/') {
        config.host_path(host);
    } else {
        config.host(host);
    }
    let port = env::var("PGPORT").ok().and_then(|port| port.parse().ok());
    config
        .port(port.unwrap_or(5432))
        .user(env::var("PGUSER").unwrap_or_else(|_| "postgres".into()))
        .dbname(database);
    if let Ok(password) = env::var("PGPASSWORD") {
        config.password(password);
    }
    Some(config)
}

async fn connect(config: &Config) -> Client {
    let (client, connection) = config.connect(NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
}

struct Fixture {
    config: Config,
    db: Client,
    queue: Queue,
    lane: LaneId,
    group: String,
}

async fn fixture(options: ConsumerGroupOptions<'_>) -> Option<Fixture> {
    let config = config()?;
    let queue = Queue::new(connect(&config).await);
    let id = Uuid::new_v4();
    let lane = (id.as_u128() & 0xff_ffff_ffff) as i64 + 1;
    let group = format!("sleep-{}", &id.simple().to_string()[..8]);
    queue.create_lane(lane).await.unwrap();
    queue
        .create_consumer_group(lane, &group, options)
        .await
        .unwrap();
    Some(Fixture {
        db: connect(&config).await,
        config,
        queue,
        lane,
        group,
    })
}

impl Fixture {
    async fn publish(&self) -> Uuid {
        let event = Event::new(uuid7(), "t.x", b"x");
        let id = event.id;
        assert_eq!(
            self.queue
                .publish_events(self.lane, &[event], None)
                .await
                .unwrap(),
            1
        );
        id
    }

    async fn sessions(&self) -> Vec<String> {
        let rows = self
            .db
            .query(
                "SELECT pid||' '||state_change FROM pg_stat_activity WHERE application_name=$1 ORDER BY pid",
                &[&self.group],
            )
            .await
            .unwrap();
        assert!(!rows.is_empty());
        rows.iter().map(|row| row.get(0)).collect()
    }

    async fn sleepers(&self) -> i64 {
        self.db
            .query_one(
                "SELECT count(*) FROM tammarpg.event_sleeper WHERE group_name=$1",
                &[&self.group],
            )
            .await
            .unwrap()
            .get(0)
    }

    async fn asleep(&self) {
        let settle = async {
            let mut last = Vec::new();
            loop {
                if self.sleepers().await > 0 {
                    let now = self.sessions().await;
                    if now == last {
                        return;
                    }
                    last = now;
                }
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(Duration::from_secs(5), settle)
            .await
            .expect("never slept");
    }

    async fn silent(&self, ms: u64) {
        let before = self.sessions().await;
        sleep(Duration::from_millis(ms)).await;
        assert_eq!(self.sessions().await, before);
    }

    async fn handled(&self, seen: &mut UnboundedReceiver<Uuid>, wanted: Uuid) {
        let got = timeout(Duration::from_secs(1), seen.recv()).await;
        assert_eq!(got.expect("missed event"), Some(wanted));
    }

    /// Polls with a client of its own, so that its sessions can be watched.
    async fn worker(&self) -> Queue {
        let mut config = self.config.clone();
        config.application_name(&self.group);
        Queue::new(connect(&config).await).with_sleep(config, NoTls)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cancels_waiting_events_and_retries_without_limit() {
    let options = ConsumerGroupOptions {
        max_retries: UNLIMITED_RETRIES,
        retry_delay: Duration::ZERO,
        retry_max: Duration::ZERO,
        ..Default::default()
    };
    let Some(f) = fixture(options).await else {
        return;
    };
    let (q, lane, group) = (&f.queue, f.lane, f.group.as_str());
    q.create_consumer_group(lane, group, options).await.unwrap();
    let cancel = async |id, group| q.cancel_event(lane, group, id).await.unwrap();
    let id = f.publish().await;
    assert_eq!(cancel(id, Some(group)).await, CancelResult::Cancelled);
    assert_eq!(cancel(id, None).await, CancelResult::NotWaiting);
    let id = f.publish().await;
    for attempt in 1..=105 {
        let events = q
            .consume_events(lane, group, 1, ConsumeOptions::default())
            .await
            .unwrap();
        assert_eq!(events[0].attempt, attempt);
        assert_eq!(cancel(id, None).await, CancelResult::Processing);
        let receipts = [events[0].receipt];
        let failed = q.fail_events(lane, group, &receipts, "again").await;
        assert_eq!(failed.unwrap(), 1);
    }
    assert_eq!(cancel(id, None).await, CancelResult::Cancelled);
}

#[tokio::test(flavor = "multi_thread")]
async fn sleeping_workers_are_silent() {
    for adaptive in [false, true] {
        let Some(f) = fixture(ConsumerGroupOptions::default()).await else {
            return;
        };
        let (send, mut seen) = unbounded_channel();
        let stop = CancellationToken::new();
        let (worker, group, halt) = (f.worker().await, f.group.clone(), stop.clone());
        let task = tokio::spawn(async move {
            let handle = |event: tammarpg::Delivery, _| {
                send.send(event.id).unwrap();
                async { Ok::<_, Infallible>(()) }
            };
            let options = WorkerOptions {
                max_lanes: 4,
                idle: Duration::from_millis(10),
                ..Default::default()
            };
            if adaptive {
                let mut pool = WorkerPoolOptions::default();
                pool.scaling.max = 4;
                worker
                    .run_adaptive_event_workers(&group, handle, options, pool, halt)
                    .await
            } else {
                worker
                    .run_event_workers(&group, handle, options, halt)
                    .await
            }
        });
        for _ in 0..2 {
            f.asleep().await;
            f.silent(700).await;
            f.handled(&mut seen, f.publish().await).await;
        }
        // Around the moment the worker lies down.
        for i in 0..12 {
            sleep(Duration::from_millis(235 + 5 * i)).await;
            f.handled(&mut seen, f.publish().await).await;
        }
        f.asleep().await;
        let lost: i64 = f
            .db
            .query_one(
                "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name=$1 AND query LIKE '%event_sleep%'",
                &[&f.group],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(lost, 1);
        sleep(Duration::from_millis(400)).await;
        f.asleep().await;
        f.handled(&mut seen, f.publish().await).await;
        f.asleep().await;
        stop.cancel();
        let ended = timeout(Duration::from_secs(1), task).await;
        ended.expect("never stopped").unwrap().unwrap();
        assert_eq!(f.sleepers().await, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sleeping_workers_wake_on_time() {
    let Some(f) = fixture(ConsumerGroupOptions::default()).await else {
        return;
    };
    let lane = f.lane;
    let sql = "SELECT tammarpg.publish_event($1,$2,'t.x','x',p_at=>now()+interval '1500 ms')";
    f.db.execute(sql, &[&lane, &uuid7()]).await.unwrap();
    let published = Instant::now();
    let stop = CancellationToken::new();
    let process = ProcessOptions {
        consume: ConsumeOptions {
            scheduled: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let options = WorkerOptions {
        process,
        ..Default::default()
    };
    let worker = f.worker().await;
    let handle = |_: tammarpg::Delivery, _| {
        stop.cancel();
        async { Ok::<_, Infallible>(()) }
    };
    let run = worker.run_event_workers(&f.group, handle, options, stop.clone());
    timeout(Duration::from_secs(4), run).await.unwrap().unwrap();
    let took = published.elapsed();
    assert!(
        took >= Duration::from_millis(1450) && took < Duration::from_secs(2),
        "{took:?}"
    );
}
