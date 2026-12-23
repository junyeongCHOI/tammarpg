//! Database tests for stored payloads that no reader accepts.
//! Set TAMMARPG_TOPICS_DATABASE and the usual PG* variables to run them; otherwise they skip.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::env;
use std::sync::Mutex;
use std::time::Duration;

use tammarpg::postgres::{Client, Config, NoTls};
use tammarpg::{
    CancellationToken, ConsumerGroupOptions, Event, LaneId, ProcessOptions, Queue, Uuid,
    WorkerOptions, uuid7,
};
use tokio::time::timeout;

const MARKED: &[u8] = b"\x89TPG\r\n\x1a\nnot an envelope";

struct Fixture {
    db: Client,
    queue: Queue,
    lane: LaneId,
    group: String,
}

async fn fixture() -> Option<Fixture> {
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
    let mut clients = Vec::new();
    for _ in 0..2 {
        let (client, connection) = config.connect(NoTls).await.expect("connect");
        tokio::spawn(connection);
        clients.push(client);
    }
    let queue = Queue::new(clients.pop().unwrap());
    let id = Uuid::new_v4();
    let lane = (id.as_u128() & 0xff_ffff_ffff) as i64 + 1;
    let group = format!("bad-{}", id.simple());
    queue.create_lane(lane).await.unwrap();
    queue
        .create_consumer_group(lane, &group, ConsumerGroupOptions::default())
        .await
        .unwrap();
    Some(Fixture {
        db: clients.pop().unwrap(),
        queue,
        lane,
        group,
    })
}

impl Fixture {
    async fn publish(&self, body: &[u8]) {
        let event = Event::new(uuid7(), "test.event", body);
        assert!(
            self.queue
                .publish_event(self.lane, event, None)
                .await
                .unwrap()
        );
    }

    /// SQL producers and clients without the codec can store such bodies.
    async fn store(&self) -> Uuid {
        let id = uuid7();
        self.db
            .execute(
                "SELECT tammarpg.publish_event($1,$2,'test.event',$3)",
                &[&self.lane, &id, &MARKED],
            )
            .await
            .unwrap();
        id
    }
}

#[tokio::test]
async fn one_undecodable_event_fails_alone() {
    let Some(f) = fixture().await else { return };
    f.publish(b"one").await;
    let bad = f.store().await;
    f.publish(b"two").await;
    let seen = Mutex::new(Vec::new());
    let count = f
        .queue
        .process_events(
            f.lane,
            &f.group,
            |event| {
                seen.lock().unwrap().push(event.payload);
                async { Ok::<_, Infallible>(()) }
            },
            ProcessOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(seen.into_inner().unwrap(), ["one", "two"]);
    let letters = f.queue.dead_letters(f.lane, &f.group, 10).await.unwrap();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].id, bad);
    assert!(letters[0].payload.is_empty());
    assert_eq!(letters[0].payload_error.as_ref(), Some(&letters[0].reason));
    assert!(letters[0].reason.contains("cannot be decoded"));
    assert!(f.queue.discard_event(f.lane, &f.group, bad).await.unwrap());
}

#[tokio::test]
async fn a_broken_frame_costs_only_its_own_events() {
    for limit in [1000, 5] {
        let Some(f) = fixture().await else { return };
        let mut ids = [BTreeSet::new(), BTreeSet::new()];
        for (n, ids) in ids.iter_mut().enumerate() {
            let bodies: Vec<_> = (0..64)
                .map(|i| (uuid7(), format!("{n} {i} ").repeat(40)))
                .collect();
            let events: Vec<_> = bodies
                .iter()
                .map(|(id, body)| Event::new(*id, "test.event", body.as_bytes()))
                .collect();
            f.queue.publish_events(f.lane, &events, None).await.unwrap();
            ids.extend(bodies.iter().map(|(id, _)| *id));
        }
        let broken = f
            .db
            .execute(
                "UPDATE tammarpg.shared_frame SET data=set_byte(data,20,get_byte(data,20)#255) WHERE frame_id=\
                 (SELECT min(pack_id) FROM tammarpg.shared_event WHERE lane_id=$1)",
                &[&f.lane],
            )
            .await
            .unwrap();
        assert_eq!(broken, 1);
        let seen = Mutex::new(BTreeSet::new());
        let options = ProcessOptions {
            limit,
            ..Default::default()
        };
        while f
            .queue
            .process_events(
                f.lane,
                &f.group,
                |event| {
                    seen.lock().unwrap().insert(event.id);
                    async { Ok::<_, Infallible>(()) }
                },
                options,
            )
            .await
            .unwrap()
            > 0
        {}
        assert_eq!(seen.into_inner().unwrap(), ids[1]);
        let letters = f.queue.dead_letters(f.lane, &f.group, 1000).await.unwrap();
        assert!(letters.iter().all(|x| x.payload_error.is_some()));
        assert_eq!(
            letters.iter().map(|x| x.id).collect::<BTreeSet<_>>(),
            ids[0]
        );
    }
}

#[tokio::test]
async fn workers_keep_running() {
    let Some(f) = fixture().await else { return };
    for _ in 0..20 {
        f.store().await;
    }
    f.publish(b"last").await;
    let stop = CancellationToken::new();
    let seen = Mutex::new(Vec::new());
    let options = WorkerOptions {
        process: ProcessOptions {
            limit: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    timeout(
        Duration::from_secs(10),
        f.queue.run_event_workers(
            &f.group,
            |event, _| {
                seen.lock().unwrap().push(event.payload);
                stop.cancel();
                async { Ok::<_, Infallible>(()) }
            },
            options,
            stop.clone(),
        ),
    )
    .await
    .expect("workers stopped in time")
    .unwrap();
    assert_eq!(seen.into_inner().unwrap(), ["last"]);
    let letters = f.queue.dead_letters(f.lane, &f.group, 100).await.unwrap();
    assert_eq!(letters.len(), 20);
}
