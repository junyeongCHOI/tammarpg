use std::ops::Range;

use crate::text::{check_reason, check_shard, pairs};
use crate::wire::{Interval, array_ranges, check_batch_size};
use crate::*;

/// A claimed range whose bodies decode on demand from one backing buffer.
#[derive(Debug)]
pub struct Block {
    pub id: Uuid,
    pub first: i32,
    pub receipt: Uuid,
    pub expires_at: Option<DateTime<Utc>>,
    pub ack_due_at: DateTime<Utc>,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub shard: Option<i32>,
    data: Bytes,
    ranges: Vec<Range<usize>>,
    prefix: usize,
    compression: Compression,
    codec: CompressionOptions,
}

pub type ScheduledBlock = Block;
pub type ShardBlock = Block;

impl Block {
    pub fn count(&self) -> usize {
        self.ranges.len()
    }

    pub fn body(&self, index: usize) -> Result<Bytes> {
        self.body_with(index, &mut wire::Decoder::new(self.compression, self.codec))
    }

    pub(crate) fn body_with(&self, index: usize, decoder: &mut wire::Decoder) -> Result<Bytes> {
        let span = self.range(index)?;
        let payload = span.start + self.prefix..span.end;
        if self.count() == 1 {
            return decoder.owned(self.data.slice(payload));
        }
        decoder.payload(&self.data[payload])
    }

    /// Fixed blocks have range-relative offsets instead of per-event UUIDs.
    pub fn event_id(&self, index: usize) -> Result<Option<Uuid>> {
        let span = self.range(index)?;
        Ok((self.prefix == 16)
            .then(|| Uuid::from_bytes(self.data[span.start..span.start + 16].try_into().unwrap())))
    }

    fn range(&self, index: usize) -> Result<&Range<usize>> {
        self.ranges
            .get(index)
            .ok_or(Error::InvalidInput("item index outside the claimed range"))
    }

    fn offset(&self, index: usize) -> Result<i32> {
        self.range(index)?;
        self.first
            .checked_add(index as i32)
            .ok_or(Error::InvalidInput("invalid item offset"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_body_has_independent_storage() {
        let block = Block {
            id: Uuid::new_v4(),
            first: 0,
            receipt: Uuid::new_v4(),
            expires_at: None,
            ack_due_at: DateTime::UNIX_EPOCH,
            scheduled_at: None,
            shard: None,
            data: Bytes::copy_from_slice(b"firstsecond"),
            ranges: vec![0..5, 5..11],
            prefix: 0,
            compression: Compression::Off,
            codec: CompressionOptions::default(),
        };
        let payload = block.body(0).unwrap();
        assert_eq!(payload.as_ref(), b"first");
        assert_ne!(payload.as_ptr(), block.data.as_ptr());
    }
}

#[derive(Debug)]
pub struct BlockTurn {
    pub acknowledged: bool,
    pub group: Option<Block>,
}

pub type ScheduledTurn = BlockTurn;

#[derive(Clone, Copy, Debug)]
pub struct ScheduleOptions {
    pub limit: Option<i32>,
    pub timeout: Duration,
    pub buffered: bool,
    pub shard: Option<i32>,
}

impl Default for ScheduleOptions {
    fn default() -> Self {
        Self {
            limit: None,
            timeout: DEFAULT_ACK_TIMEOUT,
            buffered: true,
            shard: None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ScheduledWaitOptions {
    pub schedule: ScheduleOptions,
    pub max_poll_ms: i32,
}

impl Default for ScheduledWaitOptions {
    fn default() -> Self {
        Self {
            schedule: ScheduleOptions::default(),
            max_poll_ms: 200,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ShardOptions {
    pub scheduled: bool,
    pub buffered: bool,
    pub limit: i32,
    pub timeout: Duration,
}

impl Default for ShardOptions {
    fn default() -> Self {
        Self {
            scheduled: false,
            buffered: true,
            limit: 1,
            timeout: DEFAULT_ACK_TIMEOUT,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ScheduleTimes<'a> {
    Shared(DateTime<Utc>),
    PerEvent(&'a [DateTime<Utc>]),
}

impl From<DateTime<Utc>> for ScheduleTimes<'_> {
    fn from(at: DateTime<Utc>) -> Self {
        Self::Shared(at)
    }
}

impl<'a> From<&'a [DateTime<Utc>]> for ScheduleTimes<'a> {
    fn from(times: &'a [DateTime<Utc>]) -> Self {
        Self::PerEvent(times)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Immediate,
    Sharded,
    Solo,
}

impl Queue {
    pub(crate) fn encode_bodies<'a>(&self, bodies: &[&'a [u8]]) -> Result<Vec<Cow<'a, [u8]>>> {
        check_count(bodies.len(), 1000)?;
        check_batch_size(
            bodies
                .iter()
                .fold(0usize, |sum, body| sum.saturating_add(body.len())),
        )?;
        let mut encoder = self.encoder();
        bodies.iter().map(|body| encoder.encode(body)).collect()
    }

    pub async fn enqueue_buffered(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        bodies: &[&[u8]],
        ttl: Option<Duration>,
    ) -> Result<i32> {
        let _write = self.start_write().await?;
        Ok(self.buffered_positions(lane, ids, bodies, ttl).await?.len() as i32)
    }

    pub(crate) async fn buffered_positions(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        bodies: &[&[u8]],
        ttl: Option<Duration>,
    ) -> Result<Vec<i32>> {
        pairs(ids.len(), bodies.len(), 1000)?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encode_bodies(bodies)?;
        let wire: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.enqueue_buffered($1,$2,$3,$4)",
            &[&lane, &ids, &wire, &ttl],
        )
        .await
    }

    pub async fn enqueue_block(
        &self,
        lane: LaneId,
        id: Uuid,
        bodies: &[&[u8]],
        ttl: Option<Duration>,
    ) -> Result<bool> {
        let _write = self.start_write().await?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encode_bodies(bodies)?;
        let wire: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.enqueue_block($1,$2,$3,$4)",
            &[&lane, &id, &wire, &ttl],
        )
        .await
    }

    pub async fn consume_block(
        &self,
        lane: LaneId,
        limit: i32,
        timeout: Duration,
    ) -> Result<Option<Block>> {
        self.claim_block(lane, limit, timeout, false).await
    }

    pub async fn consume_buffered(
        &self,
        lane: LaneId,
        limit: i32,
        timeout: Duration,
    ) -> Result<Option<Block>> {
        self.claim_block(lane, limit, timeout, true).await
    }

    async fn claim_block(
        &self,
        lane: LaneId,
        limit: i32,
        timeout: Duration,
        buffered: bool,
    ) -> Result<Option<Block>> {
        check_limit(limit, 1000)?;
        let timeout = Interval::positive(timeout)?;
        let sql = if buffered {
            "SELECT * FROM tammarpg.consume_buffered($1,$2,$3)"
        } else {
            "SELECT * FROM tammarpg.consume_block($1,$2,$3)"
        };
        self.optional_row(sql, &[&lane, &limit, &timeout])
            .await?
            .map(|row| self.read_block(&row, 0, buffered, Layout::Immediate))
            .transpose()
    }

    pub async fn send_at(
        &self,
        lane: LaneId,
        id: Uuid,
        body: &[u8],
        at: DateTime<Utc>,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        if let Some(batch) = &self.batch {
            self.codec_options.payload(body.len())?;
            return batch
                .submit(self, lane, id, batching::Input::Scheduled(body, at), ttl)
                .await;
        }
        let _write = self.start_write().await?;
        let _slot = self.single_publish(lane).await?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encoder().encode(body)?;
        let sql = if self.fast_single {
            "SELECT tammarpg.solo_send_at($1,$2,$3,$4,$5)"
        } else {
            "SELECT tammarpg.send_at($1,$2,$3,$4,$5)"
        };
        self.producer_scalar(sql, &[&lane, &id, &encoded.as_ref(), &at, &ttl])
            .await
    }

    pub async fn send_at_batch<'a>(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        bodies: &[&[u8]],
        at: impl Into<ScheduleTimes<'a>>,
        ttl: Option<Duration>,
    ) -> Result<i32> {
        let _write = self.start_write().await?;
        Ok(self
            .scheduled_positions(lane, ids, bodies, at.into(), ttl)
            .await?
            .len() as i32)
    }

    pub(crate) async fn scheduled_positions(
        &self,
        lane: LaneId,
        ids: &[Uuid],
        bodies: &[&[u8]],
        at: ScheduleTimes<'_>,
        ttl: Option<Duration>,
    ) -> Result<Vec<i32>> {
        pairs(ids.len(), bodies.len(), 1000)?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encode_bodies(bodies)?;
        let wire: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        match at {
            ScheduleTimes::Shared(at) => {
                self.producer_scalar(
                    "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz,$5)",
                    &[&lane, &ids, &wire, &at, &ttl],
                )
                .await
            }
            ScheduleTimes::PerEvent(times) => {
                pairs(ids.len(), times.len(), 1000)?;
                self.producer_scalar(
                    "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz[],$5)",
                    &[&lane, &ids, &wire, &times, &ttl],
                )
                .await
            }
        }
    }

    pub async fn send_at_block(
        &self,
        lane: LaneId,
        id: Uuid,
        bodies: &[&[u8]],
        at: DateTime<Utc>,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        let _write = self.start_write().await?;
        let ttl = ttl.map(Interval::positive).transpose()?;
        let encoded = self.encode_bodies(bodies)?;
        let wire: Vec<_> = encoded.iter().map(Cow::as_ref).collect();
        self.producer_scalar(
            "SELECT tammarpg.send_at_block($1,$2,$3,$4,$5)",
            &[&lane, &id, &wire, &at, &ttl],
        )
        .await
    }

    pub async fn consume_scheduled(
        &self,
        lane: LaneId,
        options: ScheduleOptions,
    ) -> Result<Option<ScheduledBlock>> {
        let limit = self.schedule_limit(options.limit);
        if self.solo_mode(options, limit) {
            return Ok(self.turn_scheduled(lane, None, options).await?.group);
        }
        check_limit(limit, 1000)?;
        check_shard(options.shard)?;
        let timeout = Interval::positive(options.timeout)?;
        self.optional_row(
            "SELECT * FROM tammarpg.consume_scheduled($1,$2,$3,$4,$5)",
            &[&lane, &limit, &timeout, &options.buffered, &options.shard],
        )
        .await?
        .map(|row| self.read_block(&row, 0, options.buffered, Layout::Sharded))
        .transpose()
    }

    pub async fn turn_scheduled(
        &self,
        lane: LaneId,
        previous: Option<&ScheduledBlock>,
        options: ScheduleOptions,
    ) -> Result<ScheduledTurn> {
        let limit = self.schedule_limit(options.limit);
        check_limit(limit, 1000)?;
        check_shard(options.shard)?;
        let timeout = Interval::positive(options.timeout)?;
        let id = previous.map(|block| block.id);
        let first = previous.map(|block| block.first);
        let receipt = previous.map(|block| block.receipt);
        let solo =
            self.solo_mode(options, limit) && previous.is_none_or(|block| block.count() == 1);
        let (row, layout) = if solo {
            (
                self.row(
                    "SELECT * FROM tammarpg.solo_scheduled($1,$2,$3,$4,$5)",
                    &[&lane, &id, &first, &receipt, &timeout],
                )
                .await?,
                Layout::Solo,
            )
        } else {
            (
                self.row(
                    "SELECT * FROM tammarpg.ack_and_consume_scheduled($1,$2,$3,$4,$5,$6,$7,$8)",
                    &[
                        &lane,
                        &id,
                        &first,
                        &receipt,
                        &limit,
                        &timeout,
                        &options.buffered,
                        &options.shard,
                    ],
                )
                .await?,
                Layout::Sharded,
            )
        };
        self.block_turn(&row, options.buffered, layout)
    }

    pub async fn turn_block_shard(
        &self,
        lane: LaneId,
        shard: i32,
        previous: Option<&Block>,
        options: ShardOptions,
    ) -> Result<BlockTurn> {
        check_shard(Some(shard))?;
        check_limit(options.limit, 1000)?;
        let timeout = Interval::positive(options.timeout)?;
        let id = previous.map(|block| block.id);
        let first = previous.map(|block| block.first);
        let receipt = previous.map(|block| block.receipt);
        let row = self
            .row(
                "SELECT * FROM tammarpg.scale_block_turn($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                &[
                    &lane,
                    &shard,
                    &id,
                    &first,
                    &receipt,
                    &options.limit,
                    &timeout,
                    &options.buffered,
                    &options.scheduled,
                ],
            )
            .await?;
        self.block_turn(&row, options.buffered, Layout::Sharded)
    }

    pub async fn schedule_wait_ms(
        &self,
        lane: LaneId,
        buffered: bool,
        shard: Option<i32>,
        max_poll_ms: i32,
    ) -> Result<i32> {
        let options = ScheduleOptions {
            buffered,
            shard,
            ..Default::default()
        };
        self.wait_hint(
            lane,
            options,
            max_poll_ms,
            self.solo_mode(options, self.schedule_limit(None)),
        )
        .await
    }

    /// Waits through empty claims. Cancellation still returns a claim already committed.
    pub async fn wait_scheduled(
        &self,
        lane: LaneId,
        options: ScheduledWaitOptions,
        stop: CancellationToken,
    ) -> Result<Option<ScheduledBlock>> {
        check_limit(options.max_poll_ms, 1000)?;
        let solo = self.solo_mode(
            options.schedule,
            self.schedule_limit(options.schedule.limit),
        );
        while !stop.is_cancelled() && !self.scope.stop.is_cancelled() {
            let block = self.consume_scheduled(lane, options.schedule).await?;
            if block.is_some() || stop.is_cancelled() || self.scope.stop.is_cancelled() {
                return Ok(block);
            }
            let delay = self
                .wait_hint(lane, options.schedule, options.max_poll_ms, solo)
                .await?;
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = self.scope.stop.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(delay.max(1) as u64)) => {}
            }
        }
        Ok(None)
    }

    async fn wait_hint(
        &self,
        lane: LaneId,
        options: ScheduleOptions,
        cap: i32,
        solo: bool,
    ) -> Result<i32> {
        check_limit(cap, 1000)?;
        check_shard(options.shard)?;
        let delay = if solo {
            self.scalar("SELECT tammarpg.solo_wait_ms($1,$2)", &[&lane, &cap])
                .await?
        } else {
            self.scalar(
                "SELECT tammarpg.schedule_wait_ms($1,$2,$3,$4)",
                &[&lane, &options.buffered, &options.shard, &cap],
            )
            .await?
        };
        if !(0..=cap).contains(&delay) {
            return Err(Error::Wire("invalid schedule wait from database"));
        }
        Ok(delay)
    }

    pub async fn ack_block(&self, block: &Block) -> Result<bool> {
        self.scalar(
            "SELECT tammarpg.ack_block($1,$2,$3)",
            &[&block.id, &block.first, &block.receipt],
        )
        .await
    }

    pub async fn ack_item(&self, block: &Block, index: usize) -> Result<bool> {
        let offset = block.offset(index)?;
        self.scalar(
            "SELECT tammarpg.ack_item($1,$2,$3,$4)",
            &[&block.id, &block.first, &block.receipt, &offset],
        )
        .await
    }

    pub async fn fail_item(&self, block: &Block, index: usize, reason: &str) -> Result<bool> {
        let offset = block.offset(index)?;
        check_reason(reason)?;
        self.scalar(
            "SELECT tammarpg.fail_item($1,$2,$3,$4,$5)",
            &[&block.id, &block.first, &block.receipt, &offset, &reason],
        )
        .await
    }

    fn schedule_limit(&self, limit: Option<i32>) -> i32 {
        limit.unwrap_or(if self.fast_single { 1 } else { 1000 })
    }

    fn solo_mode(&self, options: ScheduleOptions, limit: i32) -> bool {
        self.fast_single && limit == 1 && options.buffered && options.shard.is_none()
    }

    fn block_turn(&self, row: &Row, buffered: bool, layout: Layout) -> Result<BlockTurn> {
        let group = row
            .try_get::<_, Option<Uuid>>(1)?
            .map(|_| self.read_block(row, 1, buffered, layout))
            .transpose()?;
        Ok(BlockTurn {
            acknowledged: row.try_get(0)?,
            group,
        })
    }

    fn read_block(&self, row: &Row, at: usize, buffered: bool, layout: Layout) -> Result<Block> {
        let data = Bytes::from(row.try_get::<_, Vec<u8>>(at + 4)?);
        let count: i32 = row.try_get(at + 3)?;
        let prefix = if buffered { 16 } else { 0 };
        let ranges = if layout == Layout::Solo && data.len() >= prefix {
            std::iter::once(0..data.len()).collect()
        } else {
            array_ranges(&data, 1000, prefix)?
        };
        let first: i32 = row.try_get(at + 1)?;
        if ranges.len() != count as usize || first < 0 {
            return Err(Error::Wire("invalid issued block"));
        }
        Ok(Block {
            id: row.try_get(at)?,
            first,
            receipt: row.try_get(at + 2)?,
            expires_at: row.try_get(at + 5)?,
            ack_due_at: row.try_get(at + 6)?,
            scheduled_at: if layout == Layout::Immediate {
                None
            } else {
                row.try_get(at + 7)?
            },
            shard: if layout == Layout::Immediate {
                None
            } else {
                row.try_get(at + 8)?
            },
            data,
            ranges,
            prefix,
            compression: self.compression,
            codec: self.codec_options,
        })
    }
}
