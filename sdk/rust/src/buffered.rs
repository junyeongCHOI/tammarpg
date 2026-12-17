use std::fmt::Display;
use std::future::Future;
use std::sync::Weak;

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::sync::{Mutex as AsyncMutex, RwLock};

use crate::batching::{Batcher, Input, Writer};
use crate::wire::Interval;
use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct BufferedOptions {
    pub batch: AutoBatchOptions,
    pub ttl: Option<Duration>,
    pub timeout: Duration,
}

impl Default for BufferedOptions {
    fn default() -> Self {
        Self {
            batch: AutoBatchOptions {
                max_items: 256,
                max_bytes: wire::MAX_BATCH_PAYLOAD,
                max_pending: 1024,
                ..Default::default()
            },
            ttl: None,
            timeout: DEFAULT_ACK_TIMEOUT,
        }
    }
}

/// A bounded producer and a single active range handler for a lane.
#[derive(Clone)]
pub struct BufferedLane(Arc<Buffered>);

struct Buffered {
    queue: Queue,
    lane: LaneId,
    at: Option<DateTime<Utc>>,
    options: BufferedOptions,
    batch: OnceCell<Batcher>,
    closed: AtomicBool,
    processing: AsyncMutex<()>,
}

#[derive(Default)]
pub(crate) struct Scope {
    lanes: Mutex<Vec<Weak<Buffered>>>,
    batches: Mutex<Vec<Weak<Writer>>>,
    pub(crate) stop: CancellationToken,
    pub(crate) handlers: RwLock<()>,
    pub(crate) writes: RwLock<()>,
}

// Reclaim dropped handles when growing, without scanning all live lanes on every insert.
fn register<T>(entries: &mut Vec<Weak<T>>, value: &Arc<T>) {
    if entries.len() == entries.capacity() {
        entries.retain(|entry| entry.strong_count() != 0);
        entries.reserve(entries.len().max(4));
    }
    entries.push(Arc::downgrade(value));
}

impl Scope {
    pub(crate) fn register(&self, batch: &Batcher) -> Result<()> {
        let mut batches = self.batches.lock().expect("writer registry poisoned");
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        register(&mut batches, &batch.0);
        Ok(())
    }

    async fn drain(&self, closing: bool) -> Result<()> {
        enum Work {
            Buffer(BufferedLane),
            Batch(Batcher),
        }
        let mut active = {
            let mut lanes = self.lanes.lock().expect("buffered lanes poisoned");
            lanes.retain(|lane| lane.strong_count() != 0);
            lanes
                .iter()
                .filter_map(Weak::upgrade)
                .map(|lane| Work::Buffer(BufferedLane(lane)))
                .collect::<Vec<_>>()
        };
        {
            let mut batches = self.batches.lock().expect("writer registry poisoned");
            batches.retain(|batch| batch.strong_count() != 0);
            active.extend(
                batches
                    .iter()
                    .filter_map(Weak::upgrade)
                    .map(|batch| Work::Batch(Batcher(batch))),
            );
        }
        let mut pending: FuturesUnordered<_> = active
            .into_iter()
            .map(|work| async move {
                match (closing, work) {
                    (true, Work::Buffer(lane)) => lane.close().await,
                    (false, Work::Buffer(lane)) => lane.flush().await,
                    (true, Work::Batch(batch)) => batch.close().await,
                    (false, Work::Batch(batch)) => batch.flush().await,
                }
            })
            .collect();
        let mut first_error = None;
        while let Some(result) = pending.next().await {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub(crate) async fn flush(&self) -> Result<()> {
        self.drain(false).await
    }
    pub(crate) async fn close(&self) -> Result<()> {
        self.drain(true).await
    }
}

impl Queue {
    pub fn buffered(&self, lane: LaneId, options: BufferedOptions) -> Result<BufferedLane> {
        self.make_buffered(lane, None, options)
    }

    pub fn buffered_at(
        &self,
        lane: LaneId,
        at: DateTime<Utc>,
        options: BufferedOptions,
    ) -> Result<BufferedLane> {
        self.make_buffered(lane, Some(at), options)
    }

    fn make_buffered(
        &self,
        lane: LaneId,
        at: Option<DateTime<Utc>>,
        options: BufferedOptions,
    ) -> Result<BufferedLane> {
        options.batch.check()?;
        options.ttl.map(Interval::positive).transpose()?;
        Interval::positive(options.timeout)?;
        let mut lanes = self.scope.lanes.lock().expect("buffered lanes poisoned");
        if self.scope.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let buffered = Arc::new(Buffered {
            queue: self.clone(),
            lane,
            at,
            options,
            batch: OnceCell::new(),
            closed: AtomicBool::new(false),
            processing: AsyncMutex::new(()),
        });
        register(&mut lanes, &buffered);
        Ok(BufferedLane(buffered))
    }
}

impl BufferedLane {
    pub async fn enqueue(&self, id: Uuid, payload: &[u8]) -> Result<bool> {
        let lane = &self.0;
        if lane.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        lane.queue.codec_options.payload(payload.len())?;
        // Read-only lanes need no channel or background task.
        let batch = lane
            .batch
            .get_or_try_init(|| async { Batcher::buffered(&lane.queue, lane.options.batch) })
            .await?;
        if lane.closed.load(Ordering::Acquire) {
            batch.close().await?;
            return Err(Error::Closed);
        }
        let input = lane
            .at
            .map_or(Input::Buffered(payload), |at| Input::Scheduled(payload, at));
        batch
            .submit(&lane.queue, lane.lane, id, input, lane.options.ttl)
            .await
    }

    pub async fn flush(&self) -> Result<()> {
        if let Some(batch) = self.0.batch.get() {
            batch.flush().await?;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        let lane = &self.0;
        lane.closed.store(true, Ordering::Release);
        let drain = async {
            if let Some(batch) = lane.batch.get() {
                batch.close().await?;
            }
            Ok(())
        };
        let (writes, ()) = tokio::join!(drain, async { drop(lane.processing.lock().await) });
        writes
    }

    /// Handles one committed range and settles each item if any handler fails.
    pub async fn process<F, Fut, E>(&self, handler: F) -> Result<usize>
    where
        F: Fn(Uuid, Bytes) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        let lane = &self.0;
        let _processing = lane
            .processing
            .try_lock()
            .map_err(|_| Error::InvalidInput("a buffered receive is already in progress"))?;
        if lane.closed.load(Ordering::Acquire) || lane.queue.scope.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let limit = lane.options.batch.max_items as i32;
        let timeout = lane.options.timeout;
        let received = if lane.at.is_some() {
            lane.queue
                .consume_scheduled(
                    lane.lane,
                    ScheduleOptions {
                        limit: Some(limit),
                        timeout,
                        ..Default::default()
                    },
                )
                .await?
        } else {
            lane.queue
                .consume_buffered(lane.lane, limit, timeout)
                .await?
        };
        let Some(block) = received else { return Ok(0) };
        let count = block.count();
        let mut failures = Vec::new();
        let mut decoder = lane.queue.decoder();
        for index in 0..count {
            let id = block
                .event_id(index)?
                .ok_or(Error::Wire("buffered item lacks UUID"))?;
            let failure = match block.body_with(index, &mut decoder) {
                Ok(body) => handler(id, body).await.err().map(workers::reason),
                Err(error) => Some(workers::reason(error)),
            };
            if let Some(reason) = failure {
                failures.push((
                    index,
                    HandlerFailure {
                        event_id: id,
                        reason,
                    },
                ));
            }
        }
        if failures.is_empty() {
            if lane.queue.ack_block(&block).await? {
                return Ok(count);
            }
            return Err(Error::Settlement {
                operation: "block ACK",
                accepted: 0,
                expected: 1,
            });
        }

        let mut settlements = Vec::new();
        let mut failed = failures.iter().peekable();
        for index in 0..count {
            let result = if failed.peek().is_some_and(|(i, _)| *i == index) {
                let (_, failure) = failed.next().expect("failed item");
                lane.queue.fail_item(&block, index, &failure.reason).await
            } else {
                lane.queue.ack_item(&block, index).await
            };
            match result {
                Ok(true) => {}
                Ok(false) => settlements.push(Error::Settlement {
                    operation: "block item settlement",
                    accepted: 0,
                    expected: 1,
                }),
                Err(error) => settlements.push(error),
            }
        }
        Err(Error::Processing {
            handlers: failures.into_iter().map(|(_, failure)| failure).collect(),
            settlements,
        })
    }
}
