//! Database tests for required consumers, topics and weighted turns.
//! Set TAMMARPG_TOPICS_DATABASE and the usual PG* variables to run them; otherwise they skip.

use std::collections::HashMap;
use std::convert::Infallible;
use std::env;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::future::join_all;
use tammarpg::postgres::{Client, Config, NoTls};
use tammarpg::{
    AutoBatchOptions, Bytes, CancellationToken, Compression, ConsumeOptions, ConsumerGroupOptions,
    DropEventsOptions, Error, Event, LaneId, ProcessOptions, Queue, RequiredConsumers, TopicPage,
    Uuid, WorkerOptions, uuid7,
};

fn config() -> Option<Config> {
    let Some(database) = env::var("TAMMARPG_TOPICS_DATABASE")
        .ok()
        .filter(|name| !name.is_empty())
    else {
        eprintln!("skipped: set TAMMARPG_TOPICS_DATABASE to run database tests");
        return None;
    };
    let mut config = Config::new();
    let host = env::var("PGHOST").unwrap_or_else(|_| "127.0.0.1".into());
    if host.starts_with('/') {
        config.host_path(host);
    } else {
        config.host(&host);
    }
    config
        .port(
            env::var("PGPORT")
                .ok()
                .and_then(|port| port.parse().ok())
                .unwrap_or(5432),
        )
        .user(env::var("PGUSER").unwrap_or_else(|_| "postgres".into()))
        .dbname(&database);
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

fn tag() -> String {
    Uuid::new_v4().simple().to_string()[..8].to_owned()
}

fn random_lane() -> LaneId {
    // Below the topic lane range.
    (Uuid::new_v4().as_u128() & 0xff_ffff_ffff) as i64 + 1
}

// Maintenance takes a database-wide lock and skips its turn while another
// session holds it, so tests that count released payloads run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn message(error: &Error) -> String {
    match error {
        Error::Postgres(error) => error
            .as_db_error()
            .map_or_else(|| error.to_string(), |db| db.message().to_owned()),
        other => other.to_string(),
    }
}

fn sql_code(error: &Error) -> Option<&str> {
    match error {
        Error::Postgres(error) => error.code().map(|code| code.code()),
        _ => None,
    }
}

async fn drain(queue: &Queue, lane: LaneId, group: &str) -> HashMap<Uuid, Bytes> {
    let mut seen = HashMap::new();
    loop {
        let batch = queue
            .consume_events(lane, group, 1000, ConsumeOptions::default())
            .await
            .unwrap();
        if batch.is_empty() {
            return seen;
        }
        let receipts: Vec<_> = batch.iter().map(|event| event.receipt).collect();
        for event in batch {
            seen.insert(event.id, event.payload);
        }
        queue.ack_events(lane, group, &receipts).await.unwrap();
    }
}

async fn maintain(queue: &Queue) {
    for _ in 0..50 {
        if queue.maintain_consumer_events(10_000).await.unwrap() == 0 {
            break;
        }
    }
}

async fn required_consumers_keep_events(compression: Compression) {
    let Some(config) = config() else { return };
    let _serial = SERIAL.lock().await;
    let db = connect(&config).await;
    let queue = Queue::new(connect(&config).await).with_compression(compression);
    let auto = queue
        .clone()
        .with_auto_batch(AutoBatchOptions {
            max_wait: Duration::from_millis(20),
            ..Default::default()
        })
        .unwrap();
    let lane = random_lane();
    let (b, c) = (format!("b{}", tag()), format!("c{}", tag()));
    assert!(queue.create_lane(lane).await.unwrap());
    queue
        .create_consumer_group(
            lane,
            &b,
            ConsumerGroupOptions {
                filters: &["job.*"],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let required = RequiredConsumers::new([&b, &c]).unwrap();

    // A plain single statement, then one that the codec may rewrite.
    let single = Event::new(uuid7(), "job.a", b"single").with_required(&required);
    assert!(queue.publish_event(lane, single, None).await.unwrap());
    let large_body = vec![b'x'; 4096];
    let large = Event::new(uuid7(), "job.a", &large_body).with_required(&required);
    assert!(queue.publish_event(lane, large, None).await.unwrap());

    // Mixed types route by filter and by name in one statement.
    let bodies: Vec<_> = (0..100).map(|i| format!("p{i}").into_bytes()).collect();
    let mixed: Vec<_> = bodies
        .iter()
        .enumerate()
        .map(|(i, body)| {
            let kind = if i % 3 == 0 { "other.x" } else { "job.a" };
            Event::new(uuid7(), kind, body).with_required(&required)
        })
        .collect();
    assert_eq!(queue.publish_events(lane, &mixed, None).await.unwrap(), 100);

    // Uniform compressible batches: one shared frame, then several.
    let frame_bodies: Vec<_> = (0..194u8).map(|i| vec![i; 512]).collect();
    let uniform: Vec<_> = frame_bodies
        .iter()
        .map(|body| Event::new(uuid7(), "job.a", body).with_required(&required))
        .collect();
    let (one_frame, frames) = uniform.split_at(64);
    assert_eq!(
        queue.publish_events(lane, one_frame, None).await.unwrap(),
        64
    );
    assert_eq!(queue.publish_events(lane, frames, None).await.unwrap(), 130);

    // Concurrent singles go through the batcher. An equal set built separately
    // shares batches, and plain events never join them.
    let reordered = RequiredConsumers::new([&c, &b]).unwrap();
    let burst_bodies: Vec<_> = (0..128u8).map(|i| vec![i; 512]).collect();
    let burst: Vec<_> = burst_bodies
        .iter()
        .map(|body| Event::new(uuid7(), "job.a", body).with_required(&reordered))
        .collect();
    let plain_body = [1u8; 16];
    let plain: Vec<_> = (0..10)
        .map(|_| Event::new(uuid7(), "job.a", &plain_body))
        .collect();
    let mut sends = Vec::new();
    for (i, event) in burst.iter().enumerate() {
        sends.push(auto.publish_event(lane, *event, None));
        if i % 13 == 0 && i / 13 < plain.len() {
            sends.push(auto.publish_event(lane, plain[i / 13], None));
        }
    }
    assert_eq!(sends.len(), 138);
    for sent in join_all(sends).await {
        assert!(sent.unwrap());
    }

    let only_b = RequiredConsumers::new([&b]).unwrap();
    let error = queue
        .publish_events(
            lane,
            &[
                Event::new(uuid7(), "job.a", b"x").with_required(&only_b),
                Event::new(uuid7(), "job.a", b"y"),
            ],
            None,
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("same required consumers"),
        "{error}"
    );

    // The named consumer is provisional: held and unclaimable until it registers.
    assert!(
        queue
            .consume_events(lane, &c, 10, ConsumeOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    let error = queue.resume_consumer_group(lane, &c).await.unwrap_err();
    assert_eq!(sql_code(&error), Some("55000"), "{error}");
    let provisional = |group: String| {
        let db = &db;
        async move {
            db.query_one(
                "SELECT provisional FROM tammarpg.consumer_group WHERE lane_id=$1 AND group_name=$2",
                &[&lane, &group],
            )
            .await
            .unwrap()
            .get::<_, bool>(0)
        }
    };
    assert!(provisional(c.clone()).await);

    let required_total = 1 + 1 + 100 + 64 + 130 + 128;
    assert_eq!(drain(&queue, lane, &b).await.len(), required_total + 10);
    maintain(&queue).await;

    queue
        .create_consumer_group(
            lane,
            &c,
            ConsumerGroupOptions {
                filters: &[],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!provisional(c.clone()).await);
    let late = drain(&queue, lane, &c).await;
    assert_eq!(late.len(), required_total);
    assert_eq!(late[&single.id], &b"single"[..]);
    assert_eq!(late[&large.id], &large_body[..]);
    assert_eq!(late[&mixed[42].id], &bodies[42][..]);
    assert_eq!(late[&frames[100].id], &frame_bodies[164][..]);
    assert_eq!(late[&burst[7].id], &burst_bodies[7][..]);
    assert!(plain.iter().all(|event| !late.contains_key(&event.id)));

    let framed: i64 = db
        .query_one(
            "SELECT count(DISTINCT pack_id) FROM tammarpg.shared_event WHERE lane_id=$1 AND frame_index IS NOT NULL",
            &[&lane],
        )
        .await
        .unwrap()
        .get(0);
    // Shared frames: one, then three for 130 events, then two from the burst.
    let frames_expected = if compression == Compression::Shared {
        6
    } else {
        0
    };
    assert_eq!(framed, frames_expected);
    maintain(&queue).await;
    let open: i64 = db
        .query_one(
            "SELECT (SELECT count(*) FROM tammarpg.shared_event WHERE lane_id=$1 AND payload IS NOT NULL) \
             + (SELECT count(*) FROM tammarpg.shared_frame WHERE frame_id IN \
                (SELECT pack_id FROM tammarpg.shared_event WHERE lane_id=$1 AND frame_index IS NOT NULL))",
            &[&lane],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(open, 0);
    queue.close().await.unwrap();
}

#[tokio::test]
async fn required_sets_bind_as_text_arrays() {
    let Some(config) = config() else { return };
    let db = connect(&config).await;
    let long = "가".repeat(42) + "xy";
    let many: Vec<String> = (0..64).map(|i| format!("n{i:02}")).collect();
    let sets: [Vec<&str>; 4] = [
        vec![],
        vec!["b", "a", "b"],
        vec![&long, "é", "Z"],
        many.iter().map(String::as_str).collect(),
    ];
    for names in sets {
        let set = RequiredConsumers::new(&names).unwrap();
        let row = db
            .query_one(
                "SELECT $1::text[],cardinality($1::text[]),array_ndims($1::text[])",
                &[&set],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, Vec<String>>(0), set.names());
        assert_eq!(row.get::<_, i32>(1) as usize, set.len());
        let dims: Option<i32> = row.get(2);
        assert_eq!(dims, (!set.is_empty()).then_some(1));
    }
}

#[tokio::test]
async fn required_consumers_keep_events_until_they_register_off() {
    required_consumers_keep_events(Compression::Off).await;
}

#[tokio::test]
async fn required_consumers_keep_events_until_they_register_individual() {
    required_consumers_keep_events(Compression::Individual).await;
}

#[tokio::test]
async fn required_consumers_keep_events_until_they_register_shared() {
    required_consumers_keep_events(Compression::Shared).await;
}

#[tokio::test]
async fn subscriptions_limits_holds_weights_and_drops_follow_topic_prefixes() {
    let Some(config) = config() else { return };
    let queue = Queue::new(connect(&config).await);
    let root = format!("t{}", tag());
    let (sink, paid) = (format!("sink{}", tag()), format!("paid{}", tag()));
    let path = |suffix: &str| format!("{root}:{suffix}");
    let none = ConsumeOptions::default();

    let kr = queue.topic(&path("kr:paid")).await.unwrap();
    assert!(kr >= 4_503_599_627_370_496);
    assert_eq!(queue.topic(&path("kr:paid")).await.unwrap(), kr);
    let (us_path, refund_path) = (path("us:paid"), path("kr:refund"));
    let (us, refund) = tokio::join!(queue.topic(&us_path), queue.topic(&refund_path));
    let (us, refund) = (us.unwrap(), refund.unwrap());
    let jp_path = path("jp:paid");
    let lanes = join_all((0..8).map(|_| queue.topic(&jp_path))).await;
    let jp_early = *lanes[0].as_ref().unwrap();
    assert!(lanes.iter().all(|lane| *lane.as_ref().unwrap() == jp_early));
    assert!(matches!(
        queue.topic("a::b").await,
        Err(Error::InvalidInput(_))
    ));

    let everything = path("**");
    assert_eq!(
        queue
            .create_subscription(&sink, &[&everything], ConsumerGroupOptions::default())
            .await
            .unwrap(),
        4
    );
    let paid_pattern = path("*:paid");
    let retries = ConsumerGroupOptions {
        max_retries: 2,
        ..Default::default()
    };
    assert_eq!(
        queue
            .create_subscription(&paid, &[&paid_pattern], retries)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        queue
            .create_subscription(&paid, &[&paid_pattern], retries)
            .await
            .unwrap(),
        0
    );
    let error = queue
        .create_subscription(&paid, &[&everything], ConsumerGroupOptions::default())
        .await
        .unwrap_err();
    assert!(message(&error).contains("another definition"), "{error}");
    let jp = queue.topic(&jp_path).await.unwrap();
    assert_eq!(jp, jp_early);
    let listed = queue
        .topic_lanes(&root, TopicPage::default())
        .await
        .unwrap();
    assert_eq!(
        listed.iter().map(|t| t.path.as_str()).collect::<Vec<_>>(),
        ["jp:paid", "kr:paid", "kr:refund", "us:paid"].map(path)
    );
    assert_eq!(listed[1].lane, kr);
    let kr_path = path("kr:paid");
    let page = queue
        .topic_lanes(
            &root,
            TopicPage {
                after: Some(&kr_path),
                limit: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.iter().map(|t| t.lane).collect::<Vec<_>>(), [refund]);

    queue.set_topic_limit(&root, 5, 60, None).await.unwrap();
    queue
        .set_topic_limit(&path("kr"), 2, 60, None)
        .await
        .unwrap();
    let publish = |lane: LaneId| {
        let queue = &queue;
        async move {
            let events: Vec<_> = (0..10).map(|_| Event::new(uuid7(), "e", b"x")).collect();
            queue.publish_events(lane, &events, None).await.unwrap()
        }
    };
    let consume = |lane: LaneId, group: &str, limit: i32| {
        let queue = &queue;
        let group = group.to_owned();
        async move {
            queue
                .consume_events(lane, &group, limit, none)
                .await
                .unwrap()
                .len()
        }
    };
    for lane in [kr, us, jp] {
        assert_eq!(publish(lane).await, 10);
    }
    assert_eq!(consume(kr, &sink, 10).await, 2);
    assert_eq!(consume(us, &sink, 10).await, 3);
    assert_eq!(consume(jp, &sink, 10).await, 0);
    queue.clear_topic_limit(&root).await.unwrap();
    queue.clear_topic_limit(&path("kr")).await.unwrap();

    queue.pause_consumer_group(us, &paid).await.unwrap();
    queue.pause_topic(&root, Some(&paid)).await.unwrap();
    let later = queue.topic(&path("cn:paid")).await.unwrap();
    assert_eq!(publish(later).await, 10);
    assert_eq!(consume(later, &paid, 10).await, 0);
    assert_eq!(consume(later, &sink, 10).await, 10);
    queue.resume_topic(&root, Some(&paid)).await.unwrap();
    assert_eq!(consume(later, &paid, 10).await, 10);
    assert_eq!(consume(us, &paid, 10).await, 0);
    queue.resume_consumer_group(us, &paid).await.unwrap();
    assert_eq!(consume(us, &paid, 1).await, 1);

    queue.set_topic_weight(&path("kr"), Some(4)).await.unwrap();
    let page = queue
        .ready_event_lanes(&sink, false, 0, 1000)
        .await
        .unwrap();
    let at = page.lanes.iter().position(|lane| *lane == kr).unwrap();
    assert_eq!(page.weights.as_ref().map(|weights| weights[at]), Some(4));
    queue.set_topic_weight(&path("kr"), None).await.unwrap();
    assert!(matches!(
        queue.set_topic_weight(&path("kr"), Some(1001)).await,
        Err(Error::InvalidInput(_))
    ));

    let sink_only = DropEventsOptions {
        group: Some(&sink),
        batch_size: 3,
        ..Default::default()
    };
    assert_eq!(
        queue.drop_topic_events(&root, sink_only).await.unwrap(),
        8 + 7 + 10
    );
    let by_type = DropEventsOptions {
        types: Some(&["e"]),
        ..Default::default()
    };
    assert_eq!(
        queue.drop_topic_events(&root, by_type).await.unwrap(),
        10 + 9 + 10
    );
    assert_eq!(
        queue
            .drop_events(kr, DropEventsOptions::default())
            .await
            .unwrap(),
        0
    );
    queue.drop_consumer_group(kr, &sink, None).await.unwrap();
    // The group is gone. Claims report an unknown group, as for any lane.
    let error = queue.consume_events(kr, &sink, 10, none).await.unwrap_err();
    assert_eq!(sql_code(&error), Some("P0002"), "{error}");
    assert!(queue.drop_subscription(&sink).await.unwrap());
    assert!(!queue.drop_subscription(&sink).await.unwrap());
    queue.close().await.unwrap();
}

#[tokio::test]
async fn drop_events_loops_until_a_short_statement() {
    let Some(config) = config() else { return };
    let queue = Queue::new(connect(&config).await);
    let lane = random_lane();
    let group = format!("d{}", tag());
    queue.create_lane(lane).await.unwrap();
    queue
        .create_consumer_group(lane, &group, ConsumerGroupOptions::default())
        .await
        .unwrap();
    for kind in ["a.one", "b.two"] {
        let events: Vec<_> = (0..7).map(|_| Event::new(uuid7(), kind, b"z")).collect();
        // Separate statements keep each event in its own delivery row.
        for event in events {
            queue.publish_event(lane, event, None).await.unwrap();
        }
    }
    let only_a = DropEventsOptions {
        group: Some(&group),
        types: Some(&["a.*"]),
        batch_size: 2,
    };
    assert_eq!(queue.drop_events(lane, only_a).await.unwrap(), 7);
    let rest = DropEventsOptions {
        batch_size: 3,
        ..Default::default()
    };
    assert_eq!(queue.drop_events(lane, rest).await.unwrap(), 7);
    assert!(matches!(
        queue
            .drop_events(
                lane,
                DropEventsOptions {
                    types: Some(&["bad type"]),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidInput(_))
    ));
    queue
        .drop_consumer_group(lane, &group, Some(1))
        .await
        .unwrap();
    queue.close().await.unwrap();
}

#[tokio::test]
async fn ready_lanes_report_weights_or_fall_back_once() {
    let Some(config) = config() else { return };
    let db = connect(&config).await;
    let queue = Queue::new(connect(&config).await);
    let group = format!("r{}", tag());
    let (plain, weighted) = (random_lane(), random_lane());
    for lane in [plain, weighted] {
        queue.create_lane(lane).await.unwrap();
        queue
            .create_consumer_group(lane, &group, ConsumerGroupOptions::default())
            .await
            .unwrap();
        let event = Event::new(uuid7(), "e", b"w");
        assert!(queue.publish_event(lane, event, None).await.unwrap());
    }
    // Run once with ready_event_turns dropped to check the fallback.
    let turns: bool = db
        .query_one(
            "SELECT to_regprocedure('tammarpg.ready_event_turns(text,boolean,bigint,integer)') IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let page = queue.ready_event_lanes(&group, false, 0, 10).await.unwrap();
    assert_eq!(page.lanes.len(), 2);
    assert_eq!(page.weights, None);
    if turns {
        queue.set_lane_weight(weighted, 7).await.unwrap();
    }
    for _ in 0..2 {
        let page = queue.ready_event_lanes(&group, false, 0, 10).await.unwrap();
        let expected: Vec<i16> = page
            .lanes
            .iter()
            .map(|&lane| if lane == weighted { 7 } else { 1 })
            .collect();
        assert_eq!(page.weights, turns.then_some(expected));
    }
    assert!(matches!(
        queue.set_lane_weight(plain, 0).await,
        Err(Error::InvalidInput(_))
    ));
    queue.close().await.unwrap();
}

#[tokio::test]
async fn weighted_lanes_take_proportionally_longer_worker_turns() {
    let Some(config) = config() else { return };
    let queue = Queue::new(connect(&config).await);
    let group = format!("w{}", tag());
    let (heavy, light) = (random_lane(), random_lane());
    for lane in [heavy, light] {
        queue.create_lane(lane).await.unwrap();
        queue
            .create_consumer_group(lane, &group, ConsumerGroupOptions::default())
            .await
            .unwrap();
        let events: Vec<_> = (0..400)
            .map(|_| Event::new(uuid7(), "e", &[0; 8]))
            .collect();
        assert_eq!(
            queue.publish_events(lane, &events, None).await.unwrap(),
            400
        );
    }
    queue.set_lane_weight(heavy, 3).await.unwrap();
    let order = Mutex::new(Vec::new());
    let stop = CancellationToken::new();
    let run = queue.run_event_workers(
        &group,
        |_, lane| {
            let mut order = order.lock().unwrap();
            order.push(lane);
            if order.len() == 320 {
                stop.cancel();
            }
            std::future::ready(Ok::<_, Infallible>(()))
        },
        WorkerOptions {
            max_lanes: 1,
            burst: 1,
            process: ProcessOptions {
                limit: 20,
                ..Default::default()
            },
            ..Default::default()
        },
        stop.clone(),
    );
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("workers stopped")
        .unwrap();
    let order = order.into_inner().unwrap();
    let count = |lane| order.iter().filter(|&&seen| seen == lane).count();
    assert!(
        count(heavy) as f64 >= 2.5 * count(light) as f64,
        "{} vs {}",
        count(heavy),
        count(light)
    );
    queue.close().await.unwrap();
}

#[tokio::test]
async fn a_backlog_uses_every_worker_and_event_wait_names_the_next_one() {
    let Some(config) = config() else { return };
    let queue = Queue::new(connect(&config).await).with_max_idle(Duration::from_millis(200));
    let (lane, group) = (random_lane(), format!("b{}", tag()));
    queue.create_lane(lane).await.unwrap();
    queue
        .create_consumer_group(lane, &group, ConsumerGroupOptions::default())
        .await
        .unwrap();
    assert_eq!(queue.event_wait(lane, &group, false).await.unwrap(), None);
    for _ in 0..64 {
        let event = Event::new(uuid7(), "e", b"x");
        queue.publish_event(lane, event, None).await.unwrap();
    }
    assert_eq!(
        queue.event_wait(lane, &group, false).await.unwrap(),
        Some(Duration::ZERO)
    );
    // Running, peak and handled.
    let counts = Mutex::new((0, 0, 0));
    let stop = CancellationToken::new();
    let options = WorkerOptions {
        max_lanes: 8,
        process: ProcessOptions {
            limit: 2,
            ..Default::default()
        },
        ..Default::default()
    };
    let handler = |_, _| async {
        {
            let mut n = counts.lock().unwrap();
            n.0 += 1;
            n.1 = n.1.max(n.0);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut n = counts.lock().unwrap();
        n.0 -= 1;
        n.2 += 1;
        if n.2 == 64 {
            stop.cancel();
        }
        Ok::<_, Infallible>(())
    };
    queue
        .run_event_workers(&group, handler, options, stop.clone())
        .await
        .unwrap();
    assert_eq!(*counts.lock().unwrap(), (0, 8, 64));
}
