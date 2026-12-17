//! Async tammarpg consumer-group client. See the crate README for setup.
#![doc = include_str!("../README.md")]

mod admin;
mod receive;
mod single;
mod wire;
mod workers;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

pub use bytes::Bytes;
pub use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
pub use tokio_postgres as postgres;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSqlOwned, ToSql};
use tokio_postgres::{Client, Row, Statement};
pub use tokio_util::sync::CancellationToken;
pub use uuid::Uuid;
pub use workers::{HandlerFailure, ProcessOptions, WorkerOptions};

pub type LaneId = i64;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Postgres(#[from] postgres::Error),
    #[error("{0}")]
    InvalidInput(&'static str),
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

/// Writing mode. All modes read the same wire format and escape its reserved prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    Disabled,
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
}

struct Connection {
    client: Client,
    statements: Mutex<HashMap<&'static str, Arc<OnceCell<Statement>>>>,
    row_reader: AtomicBool,
    row_acker: AtomicBool,
}

impl Queue {
    pub fn new(client: Client) -> Self {
        Self {
            inner: Arc::new(Connection {
                client,
                statements: Mutex::new(HashMap::new()),
                row_reader: AtomicBool::new(false),
                row_acker: AtomicBool::new(false),
            }),
            compression: Compression::default(),
        }
    }

    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    async fn statement(&self, sql: &'static str) -> Result<Statement> {
        let cached = self
            .inner
            .statements
            .lock()
            .expect("statement cache poisoned")
            .entry(sql)
            .or_default()
            .clone();
        Ok(cached
            .get_or_try_init(|| self.inner.client.prepare(sql))
            .await?
            .clone())
    }

    async fn rows(&self, sql: &'static str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>> {
        Ok(self
            .inner
            .client
            .query(&self.statement(sql).await?, params)
            .await?)
    }

    async fn row(&self, sql: &'static str, params: &[&(dyn ToSql + Sync)]) -> Result<Row> {
        Ok(self
            .inner
            .client
            .query_one(&self.statement(sql).await?, params)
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
            .query_opt(&self.statement(sql).await?, params)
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
        check_event(&event)?;
        let ttl = ttl.map(wire::Interval::positive).transpose()?;
        let encoded =
            wire::Encoder::new(self.compression != Compression::Disabled).encode(event.payload)?;
        if matches!(encoded, Cow::Owned(_)) {
            return Ok(self
                .send_batch(lane, &[event.id], &[event], &[encoded.as_ref()], &ttl, true)
                .await?
                == 1);
        }
        self.scalar(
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
        check_count(events.len(), 1000)?;
        let ttl = ttl.map(wire::Interval::positive).transpose()?;
        let mut raw_size = 0u64;
        for event in events {
            check_event(event)?;
            raw_size += event.payload.len() as u64;
        }
        // Leave room for parameter metadata, array entries, and payload envelopes.
        const MAX_BATCH_PAYLOAD: u64 = (1 << 30) - (1 << 20);
        if raw_size > MAX_BATCH_PAYLOAD {
            return Err(Error::InvalidInput(
                "publication exceeds the PostgreSQL message size",
            ));
        }
        let ids: Vec<_> = events.iter().map(|event| event.id).collect();
        let first = &events[0];
        if self.compression == Compression::Shared
            && events.len() > 1
            && events
                .iter()
                .all(|e| e.event_type == first.event_type && e.scheduled_at == first.scheduled_at)
            && ids.iter().collect::<HashSet<_>>().len() == ids.len()
            && let Some(frames) = wire::pack(events)?
        {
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
                .scalar::<bool>(
                    sql,
                    &[
                        &lane,
                        &ids,
                        &first.event_type,
                        &hashes,
                        frame,
                        &first.scheduled_at,
                        &ttl,
                    ],
                )
                .await;
            match result {
                Ok(inserted) => return Ok(if inserted { events.len() as i32 } else { 0 }),
                // TP001 guarantees the frame write rolled back and needs per-event checks.
                Err(Error::Postgres(error))
                    if error.code().is_some_and(|code| code.code() == "TP001") => {}
                Err(error) => return Err(error),
            }
        }
        let mut encoder = wire::Encoder::new(self.compression != Compression::Disabled);
        let encoded = events
            .iter()
            .map(|event| encoder.encode(event.payload))
            .collect::<Result<Vec<_>>>()?;
        let bodies: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        let changed = encoded.iter().any(|body| matches!(body, Cow::Owned(_)));
        self.send_batch(lane, &ids, events, &bodies, &ttl, changed)
            .await
    }

    async fn send_batch(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        events: &[Event<'_>],
        bodies: &[&[u8]],
        ttl: &Option<wire::Interval>,
        changed: bool,
    ) -> Result<i32> {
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
            return self
                .scalar(
                    "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)",
                    &[&lane, &ids, &names, &bodies, &dates, ttl],
                )
                .await;
        }
        let digests = signatures(events);
        let hashes: Vec<_> = digests.iter().map(|hash| hash.as_slice()).collect();
        let flags: Vec<bool> = self
            .scalar(
                "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)",
                &[&lane, &ids, &names, &bodies, &dates, ttl, &hashes],
            )
            .await?;
        Ok(flags.into_iter().filter(|&inserted| inserted).count() as i32)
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

fn check_event(event: &Event<'_>) -> Result<()> {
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
    if event.payload.len() > wire::MAX_BYTES {
        return Err(Error::InvalidInput("payload exceeds 16 MiB"));
    }
    Ok(())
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
