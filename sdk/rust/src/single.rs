use std::error::Error as StdError;

use bytes::{BufMut, BytesMut};
use tokio_postgres::types::{FromSql, IsNull, Type, to_sql_checked};

use crate::wire::Interval;
use crate::*;

pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(900);

#[derive(Debug, Clone, Copy)]
pub struct OneTicket {
    pub id: Uuid,
    pub receipt: Uuid,
    pub(crate) hint: Option<TupleId>,
}

impl OneTicket {
    pub fn new(id: Uuid, receipt: Uuid) -> Self {
        Self {
            id,
            receipt,
            hint: None,
        }
    }
}

#[derive(Debug)]
pub struct OneDelivery {
    pub ticket: OneTicket,
    pub payload: Bytes,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub ack_due_at: DateTime<Utc>,
}

#[derive(Debug)]
pub struct OneTurn {
    pub acknowledged: bool,
    pub message: Option<OneDelivery>,
}

/// Computes the PostgreSQL single-message shard without a query.
pub fn shard_for(id: Uuid) -> i32 {
    i32::from(Sha256::digest(id.as_bytes())[0] & 15)
}

impl Queue {
    /// Sends a byte message on the independent single-message queue.
    pub async fn put_one(
        &self,
        lane: LaneId,
        id: Uuid,
        payload: &[u8],
        at: Option<DateTime<Utc>>,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        if let Some(batch) = &self.batch {
            self.codec_options.payload(payload.len())?;
            return batch
                .submit(self, lane, id, batching::Input::One(payload, at), ttl)
                .await;
        }
        let _write = self.start_write().await?;
        let _slot = self.single_publish(lane).await?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encoder().encode(payload)?;
        self.producer_scalar(
            "SELECT tammarpg.s1_put($1,$2,$3,$4,$5)",
            &[&lane, &id, &encoded.as_ref(), &at, &ttl],
        )
        .await
    }

    pub async fn put_one_batch(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        bodies: &[&[u8]],
        times: Option<&[Option<DateTime<Utc>>]>,
        ttl: Option<Duration>,
    ) -> Result<Vec<bool>> {
        let _write = self.start_write().await?;
        crate::text::pairs(ids.len(), bodies.len(), 1000)?;
        if let Some(times) = times {
            crate::text::pairs(ids.len(), times.len(), 1000)?;
        }
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encode_bodies(bodies)?;
        let wire: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.s1_put_batch($1,$2,$3,$4,$5)",
            &[&lane, &ids, &wire, &times, &ttl],
        )
        .await
    }

    /// Claims one message and can acknowledge the previous ticket in the same statement.
    pub async fn turn_one(
        &self,
        lane: LaneId,
        shard: i32,
        scheduled: bool,
        previous: Option<OneTicket>,
        timeout: Duration,
    ) -> Result<OneTurn> {
        if !(0..=15).contains(&shard) {
            return Err(Error::InvalidInput("shard outside 0..=15"));
        }
        let id = previous.map(|ticket| ticket.id);
        let receipt = previous.map(|ticket| ticket.receipt);
        let hint = previous.and_then(|ticket| ticket.hint);
        let timeout = Interval::positive(timeout)?;
        let row = self
            .row(
                "SELECT * FROM tammarpg.s1_turn($1,$2,$3,$4,$5,$6,$7)",
                &[&lane, &shard, &scheduled, &id, &receipt, &timeout, &hint],
            )
            .await?;
        let message = if let Some(id) = row.try_get::<_, Option<Uuid>>(1)? {
            Some(OneDelivery {
                ticket: OneTicket {
                    id,
                    receipt: row.try_get(2)?,
                    hint: row.try_get(7)?,
                },
                payload: self.decoder().payload(row.try_get(3)?)?,
                scheduled_at: row.try_get(4)?,
                expires_at: row.try_get(5)?,
                ack_due_at: row.try_get(6)?,
            })
        } else {
            None
        };
        Ok(OneTurn {
            acknowledged: row.try_get(0)?,
            message,
        })
    }

    pub async fn ack_one(&self, id: Uuid, receipt: Uuid) -> Result<bool> {
        self.scalar("SELECT tammarpg.s1_ack($1,$2)", &[&id, &receipt])
            .await
    }

    pub async fn fail_one(&self, id: Uuid, receipt: Uuid, reason: &str) -> Result<bool> {
        if reason.trim().is_empty() || reason.contains('\0') {
            return Err(Error::InvalidInput("expected a failure reason without NUL"));
        }
        self.scalar(
            "SELECT tammarpg.s1_fail($1,$2,$3)",
            &[&id, &receipt, &reason],
        )
        .await
    }
}

// PostgreSQL tuple IDs are optional location hints, guarded by UUID and receipt in SQL.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TupleId([u8; 6]);

impl<'a> FromSql<'a> for TupleId {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Send + Sync>> {
        Ok(Self(raw.try_into()?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TID
    }
}

impl ToSql for TupleId {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Send + Sync>> {
        out.put_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TID
    }

    to_sql_checked!();
}
