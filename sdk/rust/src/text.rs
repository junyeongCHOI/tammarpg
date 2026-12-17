use crate::wire::{Interval, check_batch_size};
use crate::*;

pub type Ticket = OneTicket;

#[derive(Debug)]
pub struct Message {
    pub ticket: Ticket,
    pub payload: String,
    pub expires_at: Option<DateTime<Utc>>,
    pub ack_due_at: DateTime<Utc>,
}

#[derive(Debug)]
pub struct Turn {
    pub acknowledged: bool,
    pub message: Option<Message>,
}

impl Queue {
    pub async fn enqueue(
        &self,
        lane: LaneId,
        id: Uuid,
        payload: &str,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        if let Some(batch) = &self.batch {
            self.codec_options.payload(payload.len())?;
            if payload.contains('\0') {
                return Err(Error::InvalidInput("expected text without NUL"));
            }
            return batch
                .submit(self, lane, id, batching::Input::Text(payload), ttl)
                .await;
        }
        let _write = self.start_write().await?;
        let _slot = self.single_publish(lane).await?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let payload = self.encoder().text(payload)?;
        let sql = if self.fast_single {
            "SELECT tammarpg.solo_put($1,$2,$3,$4)"
        } else {
            "SELECT tammarpg.enqueue_once($1,$2,$3,$4)"
        };
        self.producer_scalar(sql, &[&lane, &id, &payload.as_ref(), &ttl])
            .await
    }

    pub async fn enqueue_batch(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        payloads: &[&str],
        ttl: Option<Duration>,
    ) -> Result<i32> {
        let _write = self.start_write().await?;
        let (payloads, ttl) = self.text_batch(ids, payloads, ttl)?;
        let wire: Vec<_> = payloads.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.enqueue_once_batch($1,$2,$3,$4)",
            &[&lane, &ids, &wire, &ttl],
        )
        .await
    }

    pub(crate) async fn enqueue_text_mask(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        payloads: &[&str],
        ttl: Option<Duration>,
    ) -> Result<Vec<bool>> {
        let (payloads, ttl) = self.text_batch(ids, payloads, ttl)?;
        let wire: Vec<_> = payloads.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.enqueue_once_mask($1,$2,$3,$4)",
            &[&lane, &ids, &wire, &ttl],
        )
        .await
    }

    fn text_batch<'a>(
        &self,
        ids: &[Uuid],
        payloads: &[&'a str],
        ttl: Option<Duration>,
    ) -> Result<(Vec<Cow<'a, str>>, Option<Interval>)> {
        pairs(ids.len(), payloads.len(), 10_000)?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        check_batch_size(
            payloads
                .iter()
                .fold(0usize, |sum, body| sum.saturating_add(body.len())),
        )?;
        let mut encoder = self.encoder();
        let wire = payloads
            .iter()
            .map(|body| encoder.text(body))
            .collect::<Result<_>>()?;
        Ok((wire, ttl))
    }

    pub async fn consume(&self, lane: LaneId, timeout: Duration) -> Result<Option<Message>> {
        if self.fast_single {
            return Ok(self.turn(lane, None, timeout).await?.message);
        }
        Ok(self.consume_batch(lane, 1, timeout).await?.pop())
    }

    pub async fn consume_batch(
        &self,
        lane: LaneId,
        limit: i32,
        timeout: Duration,
    ) -> Result<Vec<Message>> {
        let timeout = Interval::positive(timeout)?;
        let rows = self
            .rows(
                "SELECT * FROM tammarpg.consume_once($1,$2,$3)",
                &[&lane, &timeout, &limit],
            )
            .await?;
        let mut decoder = self.decoder();
        rows.into_iter()
            .map(|row| text_message(&row, 0, false, &mut decoder))
            .collect()
    }

    pub async fn ack(&self, id: Uuid, receipt: Uuid) -> Result<bool> {
        self.scalar("SELECT tammarpg.ack_once($1,$2)", &[&id, &receipt])
            .await
    }

    pub async fn ack_batch(&self, ids: &[Uuid], receipts: &[Uuid]) -> Result<i32> {
        pairs(ids.len(), receipts.len(), 10_000)?;
        self.scalar("SELECT tammarpg.ack_once_batch($1,$2)", &[&ids, &receipts])
            .await
    }

    pub async fn fail(&self, id: Uuid, receipt: Uuid, reason: &str) -> Result<bool> {
        check_reason(reason)?;
        self.scalar(
            "SELECT tammarpg.fail_once($1,$2,$3)",
            &[&id, &receipt, &reason],
        )
        .await
    }

    pub async fn turn(
        &self,
        lane: LaneId,
        previous: Option<Ticket>,
        timeout: Duration,
    ) -> Result<Turn> {
        let sql = if self.fast_single {
            "SELECT * FROM tammarpg.solo_turn($1,$2,$3,$4)"
        } else {
            "SELECT * FROM tammarpg.ack_and_consume_once($1,$2,$3,$4)"
        };
        let timeout = Interval::positive(timeout)?;
        let id = previous.map(|ticket| ticket.id);
        let receipt = previous.map(|ticket| ticket.receipt);
        let row = self.row(sql, &[&lane, &id, &receipt, &timeout]).await?;
        self.text_turn(&row, false)
    }

    pub async fn turn_shard(
        &self,
        lane: LaneId,
        shard: i32,
        previous: Option<Ticket>,
        timeout: Duration,
    ) -> Result<Turn> {
        check_shard(Some(shard))?;
        let timeout = Interval::positive(timeout)?;
        let id = previous.map(|ticket| ticket.id);
        let receipt = previous.map(|ticket| ticket.receipt);
        let hint = previous.and_then(|ticket| ticket.hint);
        let row = self
            .row(
                "SELECT * FROM tammarpg.scale_turn($1,$2,$3,$4,$5,$6)",
                &[&lane, &shard, &id, &receipt, &timeout, &hint],
            )
            .await?;
        self.text_turn(&row, true)
    }

    fn text_turn(&self, row: &Row, hint: bool) -> Result<Turn> {
        let message = row
            .try_get::<_, Option<Uuid>>(1)?
            .map(|_| text_message(row, 1, hint, &mut self.decoder()))
            .transpose()?;
        Ok(Turn {
            acknowledged: row.try_get(0)?,
            message,
        })
    }
}

fn text_message(
    row: &Row,
    offset: usize,
    hint: bool,
    decoder: &mut wire::Decoder,
) -> Result<Message> {
    Ok(Message {
        ticket: Ticket {
            id: row.try_get(offset)?,
            receipt: row.try_get(offset + 1)?,
            hint: if hint { row.try_get(offset + 5)? } else { None },
        },
        payload: decoder.text(row.try_get(offset + 2)?)?,
        expires_at: row.try_get(offset + 3)?,
        ack_due_at: row.try_get(offset + 4)?,
    })
}

pub(crate) fn pairs(ids: usize, bodies: usize, max: usize) -> Result<()> {
    check_count(ids, max)?;
    if ids != bodies {
        return Err(Error::InvalidInput("expected one value for each ID"));
    }
    Ok(())
}

pub(crate) fn check_shard(shard: Option<i32>) -> Result<()> {
    if shard.is_some_and(|shard| !(0..=15).contains(&shard)) {
        return Err(Error::InvalidInput("shard outside 0..=15"));
    }
    Ok(())
}

pub(crate) fn check_reason(reason: &str) -> Result<()> {
    if reason.trim().is_empty() || reason.contains('\0') {
        return Err(Error::InvalidInput("expected a failure reason without NUL"));
    }
    Ok(())
}
