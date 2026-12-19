use std::{env, error::Error, time::Duration};
use tammarpg::postgres::{Config, NoTls};
use tammarpg::{AutoBatchOptions, Event, Queue, RequiredConsumers, Uuid};
use tokio::task::JoinSet;

const COUNT: usize = 128;
const BATCH: usize = 64;
const EVENT_TYPE: &str = "interop.binary";
const RETAINED_INDEX: usize = 47;

fn event_id(lane: i64, index: usize) -> Uuid {
    let suffix = (lane as u128 & 0xffff) * 256 + index as u128;
    Uuid::from_u128(0x12345678_90ab_4cde_8123_000000000000 | suffix)
}

fn payload(index: usize) -> [u8; 256] {
    let mut body = [0xa5; 256];
    body[..4].copy_from_slice(&(index as u32).to_be_bytes());
    body
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    tokio::time::timeout(Duration::from_secs(30), run()).await?
}

async fn run() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let mode = args
        .next()
        .ok_or("expected bulk|auto|read|compact-and-recover")?;
    let lane = args.next().ok_or("expected lane")?.parse()?;
    let mut config = Config::new();
    let host = env::var("PGHOST")?;
    if host.starts_with('/') {
        config.host_path(host);
    } else {
        config.host(&host);
    }
    config
        .port(env::var("PGPORT")?.parse()?)
        .user(env::var("PGUSER")?)
        .dbname(env::var("PGDATABASE")?);
    if let Ok(password) = env::var("PGPASSWORD") {
        config.password(password);
    }
    let (client, connection) = config.connect(NoTls).await?;
    let driver = tokio::spawn(connection);
    let mut queue = Queue::new(client);
    // Consumers that register only after this publish still receive every event.
    let required = env::var("TAMMARPG_INTEROP_REQUIRED")
        .ok()
        .filter(|names| !names.is_empty())
        .map(|names| RequiredConsumers::new(names.split(',')))
        .transpose()?;
    match mode.as_str() {
        "read" => read(&queue, lane, &args.next().ok_or("expected group")?).await?,
        "compact-and-recover" => {
            compact_and_recover(&queue, lane, &args.next().ok_or("expected group")?).await?
        }
        "bulk" => {
            let bodies: Vec<_> = (0..COUNT).map(payload).collect();
            let items: Vec<_> = bodies
                .iter()
                .enumerate()
                .map(|(i, body)| Event {
                    required: required.as_ref(),
                    ..Event::new(event_id(lane, i), EVENT_TYPE, body)
                })
                .collect();
            assert_eq!(
                queue.publish_events(lane, &items, None).await?,
                COUNT as i32
            );
            assert_eq!(queue.publish_events(lane, &items, None).await?, 0);
        }
        "auto" => {
            queue = queue.with_auto_batch(AutoBatchOptions {
                max_items: BATCH,
                max_wait: Duration::from_secs(1),
                ..Default::default()
            })?;
            for expected in [true, false] {
                for start in (0..COUNT).step_by(BATCH) {
                    let mut pending = JoinSet::new();
                    for i in start..start + BATCH {
                        let queue = queue.clone();
                        let required = required.clone();
                        pending.spawn(async move {
                            let body = payload(i);
                            let event = Event {
                                required: required.as_ref(),
                                ..Event::new(event_id(lane, i), EVENT_TYPE, &body)
                            };
                            queue.publish_event(lane, event, None).await
                        });
                    }
                    while let Some(added) = pending.join_next().await {
                        assert_eq!(added??, expected);
                    }
                }
            }
        }
        _ => return Err("unexpected mode".into()),
    }
    queue.close().await?;
    drop(queue);
    driver.await??;
    Ok(())
}

async fn compact_and_recover(queue: &Queue, lane: i64, group: &str) -> tammarpg::Result<()> {
    assert_eq!(queue.maintain_consumer_events(5000).await?, 1);
    let id = event_id(lane, RETAINED_INDEX);
    assert_eq!(queue.redrive_events(lane, group, &[id]).await?, 1);
    let item = queue
        .consume_event(lane, group, Default::default())
        .await?
        .expect("redriven event");
    assert_eq!(item.id, id);
    assert_eq!(item.event_type, EVENT_TYPE);
    assert_eq!(item.attempt, 1);
    assert_eq!(item.payload.as_ref(), &payload(RETAINED_INDEX));
    assert_eq!(queue.ack_events(lane, group, &[item.receipt]).await?, 1);
    Ok(())
}

async fn read(queue: &Queue, lane: i64, group: &str) -> tammarpg::Result<()> {
    let mut seen = [false; COUNT];
    let mut total = 0;
    while total < COUNT {
        let limit = if total == 0 { 1 } else { BATCH as i32 };
        let items = queue
            .consume_events(lane, group, limit, Default::default())
            .await?;
        assert!(!items.is_empty() && total + items.len() <= COUNT);
        let mut receipts = Vec::with_capacity(items.len());
        for item in items {
            assert_eq!(item.payload.len(), 256);
            let index = u32::from_be_bytes(item.payload[..4].try_into().unwrap()) as usize;
            assert!(
                index < COUNT && !seen[index],
                "unexpected event index {index}"
            );
            assert_eq!(item.id, event_id(lane, index));
            assert_eq!(item.event_type, EVENT_TYPE);
            assert_eq!(item.attempt, 1);
            assert_eq!(item.payload.as_ref(), &payload(index));
            seen[index] = true;
            receipts.push(item.receipt);
        }
        assert_eq!(
            queue.ack_events(lane, group, &receipts).await?,
            receipts.len() as i32
        );
        total += receipts.len();
    }
    assert!(
        queue
            .consume_event(lane, group, Default::default())
            .await?
            .is_none()
    );
    assert_eq!(queue.ack_events(lane, group, &[Uuid::nil()]).await?, 0);
    Ok(())
}
