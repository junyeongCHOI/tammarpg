use std::collections::{BTreeMap, hash_map::Entry};
use std::fmt::Display;
use std::future::Future;

use futures_util::{StreamExt, stream};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct ProcessOptions<'a> {
    pub consume: ConsumeOptions<'a>,
    pub limit: i32,
    pub concurrency: usize,
}

impl Default for ProcessOptions<'_> {
    fn default() -> Self {
        Self {
            consume: ConsumeOptions::default(),
            limit: 64,
            concurrency: 1,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WorkerOptions<'a> {
    pub process: ProcessOptions<'a>,
    /// Maximum active batches. Workers may share lanes when the scan fits on one short page.
    pub max_lanes: usize,
    pub page_size: i32,
    /// Reuse a busy lane for this many batches, times its weight, before rotating.
    pub burst: usize,
    pub idle: Duration,
}

impl Default for WorkerOptions<'_> {
    fn default() -> Self {
        Self {
            process: ProcessOptions::default(),
            max_lanes: 16,
            page_size: 128,
            burst: 8,
            idle: Duration::from_millis(25),
        }
    }
}

#[derive(Debug)]
pub struct HandlerFailure {
    pub event_id: Uuid,
    pub reason: String,
}

impl Queue {
    /// Handles one batch and settles every receipt. A handler error applies the retry policy
    /// and is returned after settlement.
    pub async fn process_events<F, Fut, E>(
        &self,
        lane: LaneId,
        group: &str,
        handler: F,
        options: ProcessOptions<'_>,
    ) -> Result<usize>
    where
        F: Fn(Delivery) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        check_count(options.concurrency, 1000)?;
        let _processing = self.scope.handlers.read().await;
        if self.scope.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let events = self
            .consume_events(lane, group, options.limit, options.consume)
            .await?;
        let count = events.len();
        let mut successes = Vec::with_capacity(count);
        let mut failures = BTreeMap::<String, Vec<Uuid>>::new();
        let mut handlers = Vec::new();
        let mut record = |event_id, receipt, result: std::result::Result<(), E>| match result {
            Ok(()) => successes.push(receipt),
            Err(error) => {
                let reason = reason(error);
                failures.entry(reason.clone()).or_default().push(receipt);
                handlers.push(HandlerFailure { event_id, reason });
            }
        };
        if options.concurrency == 1 {
            for event in events {
                let (event_id, receipt) = (event.id, event.receipt);
                record(event_id, receipt, handler(event).await);
            }
        } else {
            let mut work = stream::iter(events)
                .map(|event| {
                    let (id, receipt) = (event.id, event.receipt);
                    let result = handler(event);
                    async move { (id, receipt, result.await) }
                })
                .buffered(options.concurrency);
            while let Some((event_id, receipt, result)) = work.next().await {
                record(event_id, receipt, result);
            }
        }
        let mut settlements = Vec::new();
        if !successes.is_empty() {
            settle(
                "ACK",
                &successes,
                self.settle_acks(lane, group, &successes).await,
                &mut settlements,
            );
        }
        for (reason, receipts) in failures {
            settle(
                "failure",
                &receipts,
                self.fail_events(lane, group, &receipts, &reason).await,
                &mut settlements,
            );
        }
        if handlers.is_empty() && settlements.is_empty() {
            return Ok(count);
        }
        Err(Error::Processing {
            handlers,
            settlements,
        })
    }

    /// Polls across lanes until cancelled or a batch errors, then finishes in-flight batches.
    pub async fn run_event_workers<F, Fut, E>(
        &self,
        group: &str,
        handler: F,
        options: WorkerOptions<'_>,
        stop: CancellationToken,
    ) -> Result<()>
    where
        F: Fn(Delivery, LaneId) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        check_worker_options(group, options)?;
        let stop = stop.child_token();
        let discovery = AsyncMutex::new(Discovery::new(options.max_lanes));
        let work = || async {
            while !stop.is_cancelled() && !self.scope.stop.is_cancelled() {
                if self
                    .poll_event_lane(group, &handler, options, &stop, &discovery)
                    .await?
                    == 0
                {
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = self.scope.stop.cancelled() => break,
                        _ = tokio::time::sleep(options.idle) => {}
                    }
                }
            }
            Ok(())
        };

        let mut workers = stream::iter(0..options.max_lanes)
            .map(|_| work())
            .buffer_unordered(options.max_lanes);
        let mut first_error = None;
        while let Some(result) = workers.next().await {
            if let Err(error) = result {
                stop.cancel();
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    /// Polls event lanes with the measured concurrency set by the adaptive pool.
    pub async fn run_adaptive_event_workers<F, Fut, E>(
        &self,
        group: &str,
        handler: F,
        worker: WorkerOptions<'_>,
        pool: WorkerPoolOptions,
        stop: CancellationToken,
    ) -> Result<()>
    where
        F: Fn(Delivery, LaneId) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        let options = WorkerOptions {
            max_lanes: pool.scaling.max,
            idle: pool.idle,
            ..worker
        };
        check_worker_options(group, options)?;
        let discovery = AsyncMutex::new(Discovery::new(options.max_lanes));
        let stop = stop.child_token();
        let run = scaling::run_pool(
            options.max_lanes,
            |_, control| {
                let handler = &handler;
                let discovery = &discovery;
                async move {
                    self.poll_event_lane(group, handler, options, &control, discovery)
                        .await
                }
            },
            stop.clone(),
            pool,
        );
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = self.scope.stop.cancelled() => { stop.cancel(); run.await }
        }
    }

    async fn poll_event_lane<F, Fut, E>(
        &self,
        group: &str,
        handler: &F,
        options: WorkerOptions<'_>,
        stop: &CancellationToken,
        discovery: &AsyncMutex<Discovery>,
    ) -> Result<usize>
    where
        F: Fn(Delivery, LaneId) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        let Some((lane, weight)) = discovery
            .lock()
            .await
            .next(self, group, options, stop)
            .await?
        else {
            return Ok(0);
        };
        let mut count = 0;
        let mut failure = None;
        for _ in 0..options.burst * weight {
            if stop.is_cancelled() || self.scope.stop.is_cancelled() {
                break;
            }
            match self
                .process_events(lane, group, |event| handler(event, lane), options.process)
                .await
            {
                Ok(n) => {
                    count += n;
                    if n < options.process.limit as usize {
                        break;
                    }
                }
                Err(Error::Closed) if self.scope.stop.is_cancelled() => break,
                Err(error) => {
                    stop.cancel();
                    failure = Some(error);
                    break;
                }
            }
        }
        let mut discovery = discovery.lock().await;
        discovery.release(lane);
        if count > 0 {
            discovery.progress = true;
            discovery.idle_until = Instant::now();
        }
        failure.map_or(Ok(count), Err)
    }
}

struct Discovery {
    next: Option<i64>,
    lanes: Vec<LaneId>,
    // None while every lane on the page has weight 1.
    weights: Option<Vec<i16>>,
    cursor: usize,
    assignments: usize,
    max_lanes: usize,
    active: HashMap<LaneId, usize>,
    progress: bool,
    idle_until: Instant,
}

impl Discovery {
    fn new(max_lanes: usize) -> Self {
        Self {
            next: Some(0),
            lanes: Vec::new(),
            weights: None,
            cursor: 0,
            assignments: 0,
            max_lanes,
            active: HashMap::with_capacity(max_lanes),
            progress: false,
            idle_until: Instant::now(),
        }
    }

    async fn next(
        &mut self,
        queue: &Queue,
        group: &str,
        options: WorkerOptions<'_>,
        stop: &CancellationToken,
    ) -> Result<Option<(LaneId, usize)>> {
        while !stop.is_cancelled()
            && !queue.scope.stop.is_cancelled()
            && Instant::now() >= self.idle_until
        {
            if let Some(lane) = self.assign() {
                return Ok(Some(lane));
            }
            let Some(after) = self.next else {
                self.next = Some(0);
                if std::mem::take(&mut self.progress) {
                    continue;
                }
                self.idle_until = Instant::now() + options.idle;
                return Ok(None);
            };

            // Fetch only after every lane in the page was assigned or skipped.
            // Active lanes remain reserved across subsequent scans.
            let page = tokio::select! {
                _ = stop.cancelled() => return Ok(None),
                _ = queue.scope.stop.cancelled() => return Ok(None),
                page = queue.ready_event_lanes(group, options.process.consume.scheduled, after, options.page_size) => page?,
            };
            self.next = page.next;
            self.lanes = page.lanes;
            self.weights = page
                .weights
                .filter(|weights| weights.len() == self.lanes.len());
            self.cursor = 0;
            self.assignments = if after == 0 && self.next.is_none() && !self.lanes.is_empty() {
                self.lanes.len().max(self.max_lanes)
            } else {
                self.lanes.len()
            };
        }
        Ok(None)
    }

    fn assign(&mut self) -> Option<(LaneId, usize)> {
        while self.cursor < self.lanes.len() {
            let index = self.cursor;
            let lane = self.lanes[index];
            self.cursor += 1;
            if let Entry::Vacant(slot) = self.active.entry(lane) {
                slot.insert(1);
                return Some((lane, self.weight(index)));
            }
        }
        // Only a short, complete scan has extra slots. Claims on those lanes
        // use SKIP LOCKED, so several workers can drain one busy lane.
        if self.cursor < self.assignments {
            let index = self.cursor % self.lanes.len();
            let lane = self.lanes[index];
            self.cursor += 1;
            *self.active.entry(lane).or_default() += 1;
            return Some((lane, self.weight(index)));
        }
        None
    }

    fn weight(&self, index: usize) -> usize {
        self.weights
            .as_ref()
            .map_or(1, |weights| weights[index].clamp(1, 1000) as usize)
    }

    fn release(&mut self, lane: LaneId) {
        if let Entry::Occupied(mut slot) = self.active.entry(lane) {
            if *slot.get() == 1 {
                slot.remove();
            } else {
                *slot.get_mut() -= 1;
            }
        }
    }
}

fn check_worker_options(group: &str, options: WorkerOptions<'_>) -> Result<()> {
    check_name(group, 128)?;
    check_limit(options.page_size, 1000)?;
    check_count(options.max_lanes, 1000)?;
    check_count(options.burst, 1024)?;
    check_limit(options.process.limit, 1000)?;
    check_count(options.process.concurrency, 1000)?;
    if options.idle.is_zero() || options.idle > Duration::from_millis(i32::MAX as u64) {
        return Err(Error::InvalidInput("invalid worker idle timer"));
    }
    if let Some(worker) = options.process.consume.worker {
        check_name(worker, 128)?;
    }
    Ok(())
}

pub(crate) fn reason(error: impl Display) -> String {
    let message = error.to_string().replace('\0', "");
    let mut end = message.len().min(2048);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    let reason = message[..end].trim();
    if reason.is_empty() {
        "Event handler failed".into()
    } else {
        reason.into()
    }
}

fn settle(
    operation: &'static str,
    receipts: &[Uuid],
    result: Result<i32>,
    errors: &mut Vec<Error>,
) {
    match result {
        Ok(accepted) if accepted == receipts.len() as i32 => {}
        Ok(accepted) => errors.push(Error::Settlement {
            operation,
            accepted,
            expected: receipts.len() as i32,
        }),
        Err(error) => errors.push(error),
    }
}
