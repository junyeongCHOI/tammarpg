use std::collections::{BTreeMap, HashMap};

use tokio_postgres::Row;

use crate::wire::{Decoder, FRAME_COUNT, Frame, ticket};
use crate::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelResult {
    Cancelled,
    /// A worker holds the event, so nothing changed.
    Processing,
    /// Finished, expired, a dead letter or unknown.
    NotWaiting,
}

impl Queue {
    pub async fn consume_event(
        &self,
        lane: LaneId,
        group: &str,
        options: ConsumeOptions<'_>,
    ) -> Result<Option<Delivery>> {
        Ok(self.consume_events(lane, group, 1, options).await?.pop())
    }

    /// Fails each event whose payload cannot be decoded and returns the others, so none may be left.
    pub async fn consume_events(
        &self,
        lane: LaneId,
        group: &str,
        limit: i32,
        options: ConsumeOptions<'_>,
    ) -> Result<Vec<Delivery>> {
        Ok(self.claim(lane, group, limit, options).await?.events)
    }

    pub(crate) async fn claim(
        &self,
        lane: LaneId,
        group: &str,
        limit: i32,
        options: ConsumeOptions<'_>,
    ) -> Result<Claimed> {
        let claim = self.claim_rows(lane, group, limit, options).await?;
        for (reason, receipts) in &claim.rejected {
            if let Err(error) = self.fail_events(lane, group, receipts, reason).await
                && claim.events.is_empty()
            {
                return Err(error);
            } // Otherwise their leases end on their own; do not lose the events that can be handled.
        }
        Ok(claim)
    }

    async fn claim_rows(
        &self,
        lane: LaneId,
        group: &str,
        limit: i32,
        options: ConsumeOptions<'_>,
    ) -> Result<Claimed> {
        check_name(group, 128)?;
        check_limit(limit, 1000)?;
        let _slot = if limit == 1 {
            Some(
                self.single_calls
                    .acquire(pipeline::Key::Subscription(lane, group.to_owned()))
                    .await?,
            )
        } else {
            None
        };
        if let Some(worker) = options.worker {
            check_name(worker, 128)?;
        }
        let params: [&(dyn ToSql + Sync); 5] =
            [&lane, &group, &limit, &options.scheduled, &options.worker];
        if self.compression == Compression::Off {
            let rows = self.rows("SELECT w.*,NULL::bigint,NULL::integer,NULL::bytea FROM tammarpg.consume_events($1,$2,$3,$4,$5) w", &params).await?;
            return individual_rows(&rows, self.decoder());
        }
        if !self.inner.row_reader.load(Ordering::Relaxed) {
            match self
                .rows(
                    "SELECT * FROM tammarpg.consume_event_frames($1,$2,$3,$4,$5)",
                    &params,
                )
                .await
            {
                Ok(rows) => {
                    if let Some(row) = rows.first()
                        && row.try_get::<_, Option<Uuid>>(0)?.is_none()
                    {
                        return whole_frames(&rows, self.decoder());
                    }
                    return individual_rows(&rows, self.decoder());
                }
                Err(error) if missing_compact_function(&error) => {
                    self.inner.row_reader.store(true, Ordering::Relaxed)
                }
                Err(error) => return Err(error),
            }
        }
        let rows = self
            .rows(
                "SELECT * FROM tammarpg.consume_events_wire($1,$2,$3,$4,$5)",
                &params,
            )
            .await?;
        individual_rows(&rows, self.decoder())
    }

    pub async fn ack_event(&self, lane: LaneId, group: &str, receipt: Uuid) -> Result<bool> {
        Ok(self.ack_events(lane, group, &[receipt]).await? == 1)
    }

    /// Returns the number of valid receipts, including ACKs repeated during retention.
    pub async fn ack_events(&self, lane: LaneId, group: &str, receipts: &[Uuid]) -> Result<i32> {
        let _write = self.start_write().await?;
        self.settle_acks(lane, group, receipts).await
    }

    pub(crate) async fn settle_acks(
        &self,
        lane: LaneId,
        group: &str,
        receipts: &[Uuid],
    ) -> Result<i32> {
        check_name(group, 128)?;
        check_count(receipts.len(), 1000)?;
        let _slot = if receipts.len() == 1 {
            Some(
                self.single_calls
                    .acquire(pipeline::Key::Subscription(lane, group.to_owned()))
                    .await?,
            )
        } else {
            None
        };
        if !self.inner.row_acker.load(Ordering::Relaxed)
            && let Some(starts) = frame_starts(receipts)
        {
            match self
                .scalar::<Option<i32>>(
                    "SELECT tammarpg.ack_event_frames($1,$2,$3)",
                    &[&lane, &group, &starts],
                )
                .await
            {
                Ok(Some(acked)) => return Ok(acked),
                Ok(None) => {} // A concurrent operation may have split the frame.
                Err(error) if missing_compact_function(&error) => {
                    self.inner.row_acker.store(true, Ordering::Relaxed)
                }
                Err(error) => return Err(error),
            }
        }
        self.scalar(
            "SELECT tammarpg.ack_events($1,$2,$3)",
            &[&lane, &group, &receipts],
        )
        .await
    }

    pub async fn fail_event(
        &self,
        lane: LaneId,
        group: &str,
        receipt: Uuid,
        reason: &str,
    ) -> Result<bool> {
        Ok(self.fail_events(lane, group, &[receipt], reason).await? == 1)
    }

    pub async fn fail_events(
        &self,
        lane: LaneId,
        group: &str,
        receipts: &[Uuid],
        reason: &str,
    ) -> Result<i32> {
        check_name(group, 128)?;
        check_count(receipts.len(), 1000)?;
        if reason.is_empty() || reason.len() > 2048 || reason.contains('\0') {
            return Err(Error::InvalidInput(
                "expected a failure reason of 1..=2048 UTF-8 bytes without NUL",
            ));
        }
        self.scalar(
            "SELECT tammarpg.fail_events($1,$2,$3,$4)",
            &[&lane, &group, &receipts, &reason],
        )
        .await
    }

    pub async fn dead_letters(
        &self,
        lane: LaneId,
        group: &str,
        limit: i32,
    ) -> Result<Vec<DeadLetter>> {
        check_name(group, 128)?;
        check_limit(limit, 1000)?;
        let sql = if self.compression == Compression::Off {
            "SELECT w.*,NULL::bigint,NULL::integer,NULL::bytea FROM tammarpg.consumer_dead_letters($1,$2,$3) w"
        } else {
            "SELECT * FROM tammarpg.consumer_dead_letters_wire($1,$2,$3)"
        };
        let rows = self.rows(sql, &[&lane, &group, &limit]).await?;
        let payloads = payloads(&rows, 9, self.decoder())?;
        rows.iter()
            .zip(payloads)
            .map(|(row, payload)| {
                let (payload, payload_error) = match payload {
                    Ok(payload) => (payload, None),
                    Err(reason) => (Bytes::new(), Some(reason)),
                };
                Ok(DeadLetter {
                    id: row.try_get(0)?,
                    event_type: row.try_get(1)?,
                    payload,
                    attempt: row.try_get(3)?,
                    reason: row.try_get(4)?,
                    failed_at: row.try_get(5)?,
                    worker: row.try_get(6)?,
                    scheduled_at: row.try_get(7)?,
                    expires_at: row.try_get(8)?,
                    payload_error,
                })
            })
            .collect()
    }

    /// Cancels an event that waits for its first attempt, its scheduled time or a retry: in one group
    /// or, without a group, in every group that still waits for it. If a worker holds it in any of
    /// them, nothing changes. The ID stays published.
    pub async fn cancel_event(
        &self,
        lane: LaneId,
        group: Option<&str>,
        id: Uuid,
    ) -> Result<CancelResult> {
        if let Some(group) = group {
            check_name(group, 128)?;
        }
        let result: String = self
            .scalar(
                "SELECT tammarpg.cancel_event($1,$2,$3)",
                &[&lane, &id, &group],
            )
            .await?;
        match result.as_str() {
            "cancelled" => Ok(CancelResult::Cancelled),
            "processing" => Ok(CancelResult::Processing),
            "not_waiting" => Ok(CancelResult::NotWaiting),
            _ => Err(Error::Wire("unknown cancel result")),
        }
    }

    pub async fn redrive_event(&self, lane: LaneId, group: &str, id: Uuid) -> Result<bool> {
        Ok(self.redrive_events(lane, group, &[id]).await? == 1)
    }

    pub async fn redrive_events(&self, lane: LaneId, group: &str, ids: &[Uuid]) -> Result<i32> {
        check_name(group, 128)?;
        check_count(ids.len(), 1000)?;
        self.scalar(
            "SELECT tammarpg.redrive_events($1,$2,$3)",
            &[&lane, &group, &ids],
        )
        .await
    }

    pub async fn discard_event(&self, lane: LaneId, group: &str, id: Uuid) -> Result<bool> {
        Ok(self.discard_events(lane, group, &[id]).await? == 1)
    }

    pub async fn discard_events(&self, lane: LaneId, group: &str, ids: &[Uuid]) -> Result<i32> {
        check_name(group, 128)?;
        check_count(ids.len(), 1000)?;
        self.scalar(
            "SELECT tammarpg.discard_events($1,$2,$3)",
            &[&lane, &group, &ids],
        )
        .await
    }

    /// Runs one bounded database-wide maintenance step and returns the rows changed,
    /// or 0 when nothing is due or another session is running maintenance.
    pub async fn maintain_consumer_events(&self, limit: i32) -> Result<i32> {
        check_limit(limit, 50_000)?;
        let row = match self
            .row(
                "SELECT * FROM tammarpg.maintain_event_frames($1)",
                &[&limit],
            )
            .await
        {
            Err(e) if missing_compact_function(&e) => {
                return self
                    .scalar("SELECT tammarpg.maintain_consumer_events($1)", &[&limit])
                    .await;
            }
            other => other?,
        };
        let changed: i32 = row.try_get(0)?;
        let Some(id) = row.try_get::<_, Option<i64>>(1)? else {
            return Ok(changed);
        };
        let removed: i64 = row.try_get(2)?;
        let data = wire::compact_frame(row.try_get(3)?, removed)?;
        let saved: i32 = self
            .scalar(
                "SELECT tammarpg.compact_event_frame($1,$2,$3)",
                &[&id, &removed, &data],
            )
            .await?;
        Ok(changed.max(saved))
    }
}

pub(crate) struct Claimed {
    pub(crate) events: Vec<Delivery>,
    /// Events claimed, including the rejected ones.
    pub(crate) count: usize,
    /// The claim began with a pack.
    pub(crate) pack: bool,
    /// Receipts of the events whose payload cannot be decoded, by reason.
    rejected: BTreeMap<String, Vec<Uuid>>,
}

fn undecodable(error: impl std::fmt::Display) -> String {
    let reason: String = error.to_string().chars().take(512).collect();
    format!("Payload cannot be decoded: {}", reason.replace('\0', ""))
}

fn whole_frames(rows: &[Row], mut decoder: Decoder) -> Result<Claimed> {
    let mut delivered = Vec::with_capacity(rows.len() * FRAME_COUNT);
    let mut rejected = BTreeMap::<String, Vec<Uuid>>::new();
    let mut count = 0;
    for row in rows {
        let ids: Vec<Uuid> = row.try_get(11)?;
        let receipt: Uuid = row.try_get(3)?;
        if receipt.as_u128() & 0xfff != 1 || receipt.as_bytes()[6] >> 4 != 8 {
            return Err(Error::Wire("invalid whole frame receipt"));
        }
        count += ids.len();
        let frame = decoder.frame(row.try_get(10)?).and_then(|frame| {
            if ids.len() == frame.len() {
                Ok(frame)
            } else {
                Err(Error::Wire("whole frame membership mismatch"))
            }
        });
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                rejected
                    .entry(undecodable(error))
                    .or_default()
                    .extend((0..ids.len()).map(|index| ticket(receipt, index)));
                continue;
            }
        };
        let kind: &str = row.try_get(1)?;
        let attempt = row.try_get(4)?;
        let scheduled_at = row.try_get(5)?;
        let expires_at = row.try_get(6)?;
        let ack_due_at = row.try_get(7)?;
        for (index, id) in ids.into_iter().enumerate() {
            delivered.push(Delivery {
                id,
                event_type: kind.to_owned(),
                payload: frame.member(index, true),
                receipt: ticket(receipt, index),
                attempt,
                scheduled_at,
                expires_at,
                ack_due_at,
            });
        }
    }
    Ok(Claimed {
        events: delivered,
        count,
        pack: true,
        rejected,
    })
}

/// One bad body costs only its own event, or its own frame.
fn individual_rows(rows: &[Row], decoder: Decoder) -> Result<Claimed> {
    let mut claim = Claimed {
        events: Vec::with_capacity(rows.len()),
        count: rows.len(),
        pack: false,
        rejected: BTreeMap::new(),
    };
    for (i, (row, payload)) in rows.iter().zip(payloads(rows, 8, decoder)?).enumerate() {
        let receipt: Uuid = row.try_get(3)?;
        claim.pack |= i == 0 && receipt.get_version_num() == 8;
        match payload {
            Ok(payload) => claim.events.push(Delivery {
                id: row.try_get(0)?,
                event_type: row.try_get(1)?,
                payload,
                receipt,
                attempt: row.try_get(4)?,
                scheduled_at: row.try_get(5)?,
                expires_at: row.try_get(6)?,
                ack_due_at: row.try_get(7)?,
            }),
            Err(reason) => claim.rejected.entry(reason).or_default().push(receipt),
        }
    }
    Ok(claim)
}

#[derive(Default)]
struct Members<'a> {
    wire: Option<&'a [u8]>,
    rows: Vec<(usize, usize)>,
    seen: u64,
    invalid: Option<&'static str>,
}

impl Members<'_> {
    fn decode(&self, decoder: &mut Decoder) -> Result<Frame> {
        if let Some(reason) = self.invalid {
            return Err(Error::Wire(reason));
        }
        let frame = decoder.frame(self.wire.ok_or(Error::Wire("missing frame data"))?)?;
        if self.rows.iter().any(|&(_, index)| index >= frame.len()) {
            return Err(Error::Wire("frame member index out of bounds"));
        }
        Ok(frame)
    }
}

/// The payload of each row, or why it cannot be decoded.
fn payloads(
    rows: &[Row],
    offset: usize,
    mut decoder: Decoder,
) -> Result<Vec<std::result::Result<Bytes, String>>> {
    let mut frames = HashMap::<i64, Members<'_>>::new();
    let mut output = Vec::with_capacity(rows.len());
    for (i, row) in rows.iter().enumerate() {
        let Some(id) = row.try_get::<_, Option<i64>>(offset)? else {
            output.push(decoder.payload(row.try_get(2)?).map_err(undecodable));
            continue;
        };
        let index = row.try_get::<_, i32>(offset + 1)? as usize;
        let members = frames.entry(id).or_default();
        let bit = 1 << (index % FRAME_COUNT);
        if index >= FRAME_COUNT || members.seen & bit != 0 {
            members.invalid = Some("invalid or duplicate frame member index");
        }
        members.seen |= bit;
        members.rows.push((i, index));
        if let Some(wire) = row.try_get::<_, Option<&[u8]>>(offset + 2)?
            && members.wire.replace(wire).is_some()
        {
            members.invalid = Some("duplicate frame data");
        }
        output.push(Ok(Bytes::new()));
    }
    // Decode each frame once. Partial reads copy only claimed members.
    for members in frames.into_values() {
        match members.decode(&mut decoder) {
            Ok(frame) => {
                let complete = members.rows.len() == frame.len();
                for (i, index) in members.rows {
                    output[i] = Ok(frame.member(index, complete));
                }
            }
            Err(error) => {
                let reason = undecodable(error);
                for (i, _) in members.rows {
                    output[i] = Err(reason.clone());
                }
            }
        }
    }
    Ok(output)
}

fn frame_starts(receipts: &[Uuid]) -> Option<Vec<Uuid>> {
    let (frames, remainder) = receipts.as_chunks::<FRAME_COUNT>();
    if !remainder.is_empty() {
        return None;
    }
    let mut starts = Vec::with_capacity(frames.len());
    for frame in frames {
        let first = frame[0];
        if first.as_bytes()[6] >> 4 != 8
            || starts.contains(&first)
            || frame
                .iter()
                .enumerate()
                .any(|(i, &r)| r != ticket(first, i))
        {
            return None;
        }
        starts.push(first);
    }
    Some(starts)
}
