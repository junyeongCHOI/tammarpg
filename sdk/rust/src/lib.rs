#![doc = include_str!("../README.md")]

mod admin;
mod batching;
mod buffered;
mod pipeline;
mod ranges;
mod receive;
mod scaling;
mod single;
mod text;
mod wire;
mod workers;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

pub use batching::AutoBatchOptions;
pub use buffered::{BufferedLane, BufferedOptions};
pub use bytes::Bytes;
pub use chrono::{DateTime, Utc};
pub use ranges::*;
pub use scaling::*;
use sha2::{Digest, Sha256};
pub use text::*;
use tokio::sync::OnceCell;
pub use tokio_postgres as postgres;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSqlOwned, ToSql};
use tokio_postgres::{Client, Row, Statement};
pub use tokio_util::sync::CancellationToken;
pub use uuid::Uuid;
pub use wire::{CompressionOptions, PayloadCodec};
pub use workers::{HandlerFailure, ProcessOptions, WorkerOptions};

pub type LaneId = i64;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Postgres(#[from] postgres::Error),
    #[error("{0}")]
    InvalidInput(&'static str),
    #[error("queue writer is closed")]
    Closed,
    #[error("queue writer capacity exceeded")]
    Full,
    #[error("batch publication: {0}")]
    Batch(#[source] Arc<Error>),
    #[error("invalid tammarpg wire data: {0}")]
    Wire(&'static str),
    #[error("Zstandard: {0}")]
    Compression(#[from] std::io::Error),
    #[error("{operation} accepted {accepted} of {expected} receipts")]
    Settlement {
        operation: &'static str,
        accepted: i32,
        expected: i32,
    },
    #[error("consumer processing failed ({} handlers, {} settlements)", handlers.len(), settlements.len())]
    Processing {
        handlers: Vec<HandlerFailure>,
        settlements: Vec<Error>,
    },
}

/// Returns a time-ordered UUIDv7: 48 bits of Unix milliseconds, then 74 random bits.
/// Use it for event and job IDs. New keys land near the end of PostgreSQL's
/// B-tree indexes instead of on a random page, so each write logs far fewer
/// full-page images to WAL than with `Uuid::new_v4()`.
pub fn uuid7() -> Uuid {
    let mut b = *Uuid::new_v4().as_bytes();
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6] = b[6] & 0x0f | 0x70;
    Uuid::from_bytes(b)
}

#[cfg(test)]
#[test]
fn uuid7_is_time_ordered() {
    let a = uuid7();
    std::thread::sleep(Duration::from_millis(2));
    let b = uuid7();
    assert_eq!(a.get_version_num(), 7);
    assert_eq!(a.as_bytes()[8] >> 6, 2);
    assert!(a.as_bytes()[..6] < b.as_bytes()[..6]);
}

/// A stable UUID identifies a publication across retries and consumer groups.
#[derive(Clone, Copy, Debug)]
pub struct Event<'a> {
    pub id: Uuid,
    pub event_type: &'a str,
    pub payload: &'a [u8],
    pub scheduled_at: Option<DateTime<Utc>>,
}

impl<'a> Event<'a> {
    pub fn new(id: Uuid, event_type: &'a str, payload: &'a [u8]) -> Self {
        Self {
            id,
            event_type,
            payload,
            scheduled_at: None,
        }
    }
}

/// Selects whether to encode and decode the shared wire format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compression {
    /// Decode existing frames and escape reserved prefixes without compressing writes.
    Disabled,
    /// Transfer payloads without compression, escaping or decoding.
    Off,
    Individual,
    #[default]
    Shared,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ConsumeOptions<'a> {
    pub scheduled: bool,
    pub worker: Option<&'a str>,
}

#[derive(Debug)]
pub struct Delivery {
    pub id: Uuid,
    pub event_type: String,
    pub payload: Bytes,
    pub receipt: Uuid,
    pub attempt: i32,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub ack_due_at: DateTime<Utc>,
}

#[derive(Debug)]
pub struct DeadLetter {
    pub id: Uuid,
    pub event_type: String,
    pub payload: Bytes,
    pub attempt: i32,
    pub reason: String,
    pub failed_at: DateTime<Utc>,
    pub worker: Option<String>,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub struct ReadyLanes {
    pub lanes: Vec<LaneId>,
    /// Pass this subscription ID as the next cursor. An empty page can have a cursor.
    pub next: Option<i64>,
}

pub use admin::{
    ConsumerGroupOptions, GroupHibernation, GroupInfo, GroupMaintenance, GroupPhase, GroupState,
    LanePage, LanePhase,
};
pub use single::{DEFAULT_ACK_TIMEOUT, OneDelivery, OneTicket, OneTurn, shard_for};

/// A cloneable handle to one PostgreSQL connection. Concurrent calls are pipelined.
#[derive(Clone)]
pub struct Queue {
    inner: Arc<Connection>,
    compression: Compression,
    codec_options: CompressionOptions,
    fast_single: bool,
    batch: Option<batching::Batcher>,
    scope: Arc<buffered::Scope>,
    producers: Option<Arc<pipeline::Producers>>,
    single_calls: Arc<pipeline::SingleCalls>,
    internal_writer: bool,
}

struct Connection {
    client: Client,
    statements: Mutex<HashMap<&'static str, Arc<OnceCell<Statement>>>>,
    row_reader: AtomicBool,
    row_acker: AtomicBool,
}

impl Connection {
    fn new(client: Client) -> Self {
        Self {
            client,
            statements: Mutex::new(HashMap::new()),
            row_reader: AtomicBool::new(false),
            row_acker: AtomicBool::new(false),
        }
    }

    async fn statement(&self, sql: &'static str) -> Result<Statement> {
        let cached = self
            .statements
            .lock()
            .expect("statement cache poisoned")
            .entry(sql)
            .or_default()
            .clone();
        Ok(cached
            .get_or_try_init(|| self.client.prepare(sql))
            .await?
            .clone())
    }
}

impl Queue {
    pub fn new(client: Client) -> Self {
        Self {
            inner: Arc::new(Connection::new(client)),
            compression: Compression::default(),
            codec_options: CompressionOptions::default(),
            fast_single: false,
            batch: None,
            scope: Arc::new(buffered::Scope::default()),
            producers: None,
            single_calls: Arc::new(pipeline::SingleCalls::new(2)),
            internal_writer: false,
        }
    }

    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    pub fn with_compression_options(mut self, options: CompressionOptions) -> Result<Self> {
        options.check()?;
        self.codec_options = options;
        Ok(self)
    }

    pub fn with_fast_single(mut self, enabled: bool) -> Self {
        self.fast_single = enabled;
        self
    }

    fn encoder(&self) -> wire::Encoder {
        wire::Encoder::new(self.compression, self.codec_options)
    }

    fn decoder(&self) -> wire::Decoder {
        wire::Decoder::new(self.compression, self.codec_options)
    }

    /// Enables bounded microbatching for single producer calls.
    pub fn with_auto_batch(mut self, options: AutoBatchOptions) -> Result<Self> {
        let batch = batching::Batcher::start(&self, options)?;
        self.scope.register(&batch)?;
        self.batch = Some(batch);
        Ok(self)
    }

    /// Flushes accepted automatic and buffered sends on this queue and its clones.
    pub async fn flush(&self) -> Result<()> {
        self.scope.flush().await
    }

    /// Stops background pollers and drains accepted publications and handlers.
    /// The driver's connection task exits after the last queue handle is dropped.
    pub async fn close(&self) -> Result<()> {
        self.scope.stop.cancel();
        let (writes, (), ()) = tokio::join!(
            self.scope.close(),
            async { drop(self.scope.handlers.write().await) },
            async { drop(self.scope.writes.write().await) },
        );
        writes
    }

    /// Caps in-flight producer statements per connection.
    pub fn with_pipeline_depth(mut self, depth: usize) -> Result<Self> {
        check_count(depth, 64)?;
        let connections = self.producers.as_ref().map_or_else(
            || vec![self.inner.clone()],
            |producers| producers.connections.clone(),
        );
        self.producers = Some(Arc::new(pipeline::Producers::new(connections, depth)));
        Ok(self)
    }

    /// Installs dedicated PostgreSQL clients for producer requests. Drive every
    /// client connection future, just as for the primary client.
    pub fn with_producer_connections(mut self, clients: Vec<Client>, depth: usize) -> Result<Self> {
        check_count(clients.len(), 32)?;
        check_count(depth, 64)?;
        let connections = clients
            .into_iter()
            .map(|client| Arc::new(Connection::new(client)))
            .collect();
        self.producers = Some(Arc::new(pipeline::Producers::new(connections, depth)));
        Ok(self)
    }

    /// Caps direct single publishes per lane and single claims/ACKs per subscription.
    /// Batched operations and explicitly pipelined producer connections have their own limits.
    pub fn with_single_concurrency(mut self, limit: usize) -> Result<Self> {
        check_count(limit, 1000)?;
        self.single_calls = Arc::new(pipeline::SingleCalls::new(limit));
        Ok(self)
    }

    async fn single_publish(&self, lane: LaneId) -> Result<Option<pipeline::SingleSlot<'_>>> {
        if self.producers.is_none() {
            return Ok(Some(
                self.single_calls
                    .acquire(pipeline::Key::Publish(lane))
                    .await?,
            ));
        }
        Ok(None)
    }

    async fn start_write(&self) -> Result<Option<tokio::sync::RwLockReadGuard<'_, ()>>> {
        if self.internal_writer {
            return Ok(None);
        }
        if self.scope.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let write = self.scope.writes.read().await;
        if self.scope.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        Ok(Some(write))
    }

    async fn producer_scalar<T: FromSqlOwned>(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<T> {
        if let Some(producers) = &self.producers {
            let slot = producers.acquire().await?;
            let connection = slot.connection();
            let statement = connection.statement(sql).await?;
            return Ok(connection
                .client
                .query_one(&statement, params)
                .await?
                .try_get(0)?);
        }
        self.scalar(sql, params).await
    }

    async fn rows(&self, sql: &'static str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>> {
        Ok(self
            .inner
            .client
            .query(&self.inner.statement(sql).await?, params)
            .await?)
    }

    async fn row(&self, sql: &'static str, params: &[&(dyn ToSql + Sync)]) -> Result<Row> {
        Ok(self
            .inner
            .client
            .query_one(&self.inner.statement(sql).await?, params)
            .await?)
    }

    async fn optional_row(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>> {
        Ok(self
            .inner
            .client
            .query_opt(&self.inner.statement(sql).await?, params)
            .await?)
    }

    async fn scalar<T: FromSqlOwned>(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<T> {
        Ok(self.row(sql, params).await?.try_get(0)?)
    }

    /// Returns false for a replay of an identical event.
    pub async fn publish_event(
        &self,
        lane: LaneId,
        event: Event<'_>,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        check_event(&event, self.codec_options)?;
        if let Some(batch) = &self.batch {
            return batch
                .submit(self, lane, event.id, batching::Input::Event(event), ttl)
                .await;
        }
        let _write = self.start_write().await?;
        let _slot = self.single_publish(lane).await?;
        let ttl = ttl.map(wire::Interval::positive).transpose()?;
        let encoded = self.encoder().encode(event.payload)?;
        if matches!(encoded, Cow::Owned(_)) {
            return Ok(self
                .send_batch(lane, &[event.id], &[event], &[encoded], &ttl, false)
                .await?
                .inserted()
                == 1);
        }
        self.producer_scalar(
            "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)",
            &[
                &lane,
                &event.id,
                &event.event_type,
                &event.payload,
                &event.scheduled_at,
                &ttl,
            ],
        )
        .await
    }

    /// Publishes 1..=1000 events in one commit and returns the number of new IDs.
    /// The combined uncompressed payload must fit within PostgreSQL's bind message limit.
    pub async fn publish_events(
        &self,
        lane: LaneId,
        events: &[Event<'_>],
        ttl: Option<Duration>,
    ) -> Result<i32> {
        let _write = self.start_write().await?;
        let _slot = if events.len() == 1 && self.compression != Compression::Off {
            self.single_publish(lane).await?
        } else {
            None
        };
        Ok(self
            .publish_event_batch(lane, events, ttl, false)
            .await?
            .inserted())
    }

    pub(crate) async fn publish_event_batch(
        &self,
        lane: LaneId,
        events: &[Event<'_>],
        ttl: Option<Duration>,
        want_mask: bool,
    ) -> Result<Publication> {
        check_count(events.len(), 1000)?;
        let ttl = ttl.map(wire::Interval::positive).transpose()?;
        let mut raw_size = 0usize;
        for event in events {
            check_event(event, self.codec_options)?;
            raw_size = raw_size.saturating_add(event.payload.len());
        }
        wire::check_batch_size(raw_size)?;
        let ids: Vec<_> = events.iter().map(|event| event.id).collect();
        let first = &events[0];
        if self.compression == Compression::Shared
            && events.len() > 1
            && events
                .iter()
                .all(|e| e.event_type == first.event_type && e.scheduled_at == first.scheduled_at)
            && ids.iter().collect::<HashSet<_>>().len() == ids.len()
            && let Some(result) = self.publish_shared_frames(lane, events, &ids, &ttl).await?
        {
            return Ok(result);
        }
        let mut encoder = self.encoder();
        let encoded = events
            .iter()
            .map(|event| encoder.encode(event.payload))
            .collect::<Result<Vec<_>>>()?;
        self.send_batch(lane, &ids, events, &encoded, &ttl, want_mask)
            .await
    }

    async fn publish_shared_frames(
        &self,
        lane: LaneId,
        events: &[Event<'_>],
        ids: &[Uuid],
        ttl: &Option<wire::Interval>,
    ) -> Result<Option<Publication>> {
        let Some(frames) = wire::pack(events, self.codec_options)? else {
            return Ok(None);
        };
        let first = &events[0];
        let signed = signatures(events);
        let hashes: Vec<&[u8]> = signed.iter().map(|digest| digest.as_slice()).collect();
        let sql = if frames.len() == 1 {
            "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]"
        } else {
            "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7))[1]"
        };
        let frame: &(dyn ToSql + Sync) = if frames.len() == 1 {
            &frames[0]
        } else {
            &frames
        };
        let result = self
            .producer_scalar::<bool>(
                sql,
                &[
                    &lane,
                    &ids,
                    &first.event_type,
                    &hashes,
                    frame,
                    &first.scheduled_at,
                    ttl,
                ],
            )
            .await;
        match result {
            Ok(inserted) => Ok(Some(Publication::Uniform {
                inserted,
                count: events.len(),
            })),
            // TP001 guarantees the frame write rolled back and needs per-event checks.
            Err(Error::Postgres(error))
                if error.code().is_some_and(|code| code.code() == "TP001") =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn send_batch(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        events: &[Event<'_>],
        encoded: &[Cow<'_, [u8]>],
        ttl: &Option<wire::Interval>,
        want_mask: bool,
    ) -> Result<Publication> {
        let bodies: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        let changed = encoded.iter().any(|body| matches!(body, Cow::Owned(_)));
        let names: Vec<_> = events.iter().map(|event| event.event_type).collect();
        let dates = events
            .iter()
            .any(|event| event.scheduled_at.is_some())
            .then(|| {
                events
                    .iter()
                    .map(|event| event.scheduled_at)
                    .collect::<Vec<_>>()
            });
        if !changed {
            let args: [&(dyn ToSql + Sync); 6] = [&lane, &ids, &names, &bodies, &dates, ttl];
            return if want_mask {
                Ok(Publication::Mask(
                    self.producer_scalar(
                        "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6)",
                        &args,
                    )
                    .await?,
                ))
            } else {
                Ok(Publication::Count(
                    self.producer_scalar(
                        "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)",
                        &args,
                    )
                    .await?,
                ))
            };
        }
        let digests = signatures(events);
        let hashes: Vec<_> = digests.iter().map(|hash| hash.as_slice()).collect();
        let flags: Vec<bool> = self
            .producer_scalar(
                "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)",
                &[&lane, &ids, &names, &bodies, &dates, ttl, &hashes],
            )
            .await?;
        Ok(Publication::Mask(flags))
    }

    pub async fn ready_event_lanes(
        &self,
        group: &str,
        scheduled: bool,
        after: i64,
        limit: i32,
    ) -> Result<ReadyLanes> {
        check_name(group, 128)?;
        check_limit(limit, 1000)?;
        if after < 0 {
            return Err(Error::InvalidInput(
                "expected a nonnegative subscription cursor",
            ));
        }
        let row = self
            .row(
                "SELECT lanes,next_group FROM tammarpg.ready_event_lanes($1,$2,$3,$4)",
                &[&group, &scheduled, &after, &limit],
            )
            .await?;
        Ok(ReadyLanes {
            lanes: row.try_get(0)?,
            next: row.try_get(1)?,
        })
    }
}

pub(crate) enum Publication {
    Count(i32),
    Mask(Vec<bool>),
    Uniform { inserted: bool, count: usize },
}

impl Publication {
    fn inserted(self) -> i32 {
        match self {
            Self::Count(count) => count,
            Self::Mask(flags) => flags.into_iter().filter(|&inserted| inserted).count() as i32,
            Self::Uniform { inserted, count } => {
                if inserted {
                    count as i32
                } else {
                    0
                }
            }
        }
    }

    pub(crate) fn mask(self) -> Result<Vec<bool>> {
        match self {
            Self::Mask(flags) => Ok(flags),
            Self::Uniform { inserted, count } => Ok(vec![inserted; count]),
            Self::Count(_) => Err(Error::Wire("missing event insert positions")),
        }
    }
}

fn check_event(event: &Event<'_>, options: CompressionOptions) -> Result<()> {
    let kind = event.event_type;
    if kind.len() > 128
        || kind.split('.').any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
    {
        return Err(Error::InvalidInput(
            "expected a dotted event type of 1..=128 ASCII characters",
        ));
    }
    options.payload(event.payload.len())
}

fn signatures(events: &[Event<'_>]) -> Vec<[u8; 32]> {
    events
        .iter()
        .map(|event| Sha256::digest(event.payload).into())
        .collect()
}

fn check_name(name: &str, max: usize) -> Result<()> {
    if name.is_empty()
        || name.len() > max
        || name.trim() != name
        || name.chars().any(char::is_control)
    {
        return Err(Error::InvalidInput(
            "expected a nonempty name without surrounding whitespace or controls",
        ));
    }
    Ok(())
}

fn check_limit(limit: i32, max: i32) -> Result<()> {
    check_count(limit as usize, max as usize)
}

fn check_count(count: usize, max: usize) -> Result<()> {
    if !(1..=max).contains(&count) {
        return Err(Error::InvalidInput("count outside the allowed range"));
    }
    Ok(())
}

fn missing_compact_function(error: &Error) -> bool {
    matches!(error, Error::Postgres(error) if matches!(error.code(),
        Some(&SqlState::UNDEFINED_FUNCTION | &SqlState::INSUFFICIENT_PRIVILEGE)))
}
