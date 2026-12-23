use std::collections::{BTreeMap, HashSet};
use std::fmt::Display;
use std::future::Future;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use futures_util::{StreamExt, stream};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use crate::scaling::{FOREVER, Idle, Wake};
use crate::sleep::{QUIET, Signal, Sleeper};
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
        self.process_claim(lane, group, handler, options, |_, _| {})
            .await
    }

    /// `claimed` learns the size of the claim before any handler runs, and whether the lane may
    /// hold more. A pack is claimed whole, so a short one says nothing. Short single events usually
    /// drain it; if a pack was behind them, the next scan finds it.
    async fn process_claim<F, Fut, E>(
        &self,
        lane: LaneId,
        group: &str,
        handler: F,
        options: ProcessOptions<'_>,
        claimed: impl FnOnce(usize, bool),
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
        claimed(
            count,
            events.first().is_some_and(|event| {
                count == options.limit as usize || event.receipt.get_version_num() == 8
            }),
        );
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
        check_worker_options(group, options, self.max_idle)?;
        let stop = stop.child_token();
        let discovery = Discovery::new(options, self.max_idle, self.listener.is_some());
        let work = || async {
            while !stop.is_cancelled() && !self.scope.stop.is_cancelled() {
                // Registered before the poll, so a wake during it is not lost.
                let woken = discovery.wake.signal.notified();
                if self
                    .poll_event_lane(group, &handler, options, &stop, &discovery)
                    .await?
                    == 0
                {
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = self.scope.stop.cancelled() => break,
                        _ = woken => {}
                        _ = tokio::time::sleep(discovery.idle_wait()) => {}
                    }
                }
            }
            Ok(())
        };

        let mut workers = stream::iter(0..options.max_lanes)
            .map(|_| work())
            .buffer_unordered(options.max_lanes);
        let run = async {
            let mut first_error = None;
            while let Some(result) = workers.next().await {
                if let Err(error) = result {
                    stop.cancel();
                    first_error.get_or_insert(error);
                }
            }
            first_error.map_or(Ok(()), Err)
        };
        self.with_naps(group, &discovery, &stop, run).await
    }

    /// Runs the workers and, beside them, the session they sleep on.
    async fn with_naps(
        &self,
        group: &str,
        discovery: &Discovery,
        stop: &CancellationToken,
        run: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let Some(connect) = &self.listener else {
            return run.await;
        };
        let sleeper = Sleeper::new(connect, group, discovery.scheduled, &discovery.signal);
        let nap = discovery.nap(sleeper, stop);
        tokio::pin!(run, nap);
        tokio::select! {
            result = &mut run => { stop.cancel(); result.and(nap.await) }
            result = &mut nap => { stop.cancel(); run.await.and(result) }
        }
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
        check_worker_options(group, options, self.max_idle)?;
        let discovery = Discovery::new(options, self.max_idle, self.listener.is_some());
        let stop = stop.child_token();
        let idle_wait = || discovery.idle_wait();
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
            Idle::Shared(&discovery.wake, &idle_wait),
        );
        let run = async {
            tokio::pin!(run);
            tokio::select! {
                result = &mut run => result,
                _ = self.scope.stop.cancelled() => { stop.cancel(); run.await }
            }
        };
        self.with_naps(group, &discovery, &stop, run).await
    }

    async fn poll_event_lane<F, Fut, E>(
        &self,
        group: &str,
        handler: &F,
        options: WorkerOptions<'_>,
        stop: &CancellationToken,
        discovery: &Discovery,
    ) -> Result<usize>
    where
        F: Fn(Delivery, LaneId) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        E: Display,
    {
        let Some((lane, weight)) = discovery.take(self, group, stop).await? else {
            return Ok(0);
        };
        let mut count = 0;
        for _ in 0..options.burst * weight {
            if stop.is_cancelled() || self.scope.stop.is_cancelled() {
                break;
            }
            let claim = Claim::new(discovery, lane);
            let mut more = false;
            match self
                .process_claim(
                    lane,
                    group,
                    |event| handler(event, lane),
                    options.process,
                    |n, rest| {
                        more = rest;
                        claim.settle(n, rest);
                    },
                )
                .await
            {
                Ok(n) => count += n,
                Err(Error::Closed) if self.scope.stop.is_cancelled() => break,
                Err(error) => {
                    stop.cancel();
                    return Err(error);
                }
            }
            if !more {
                break;
            }
        }
        Ok(count)
    }
}

/// Claims on one lane. Workers join only as fast as claims keep finding events.
struct LaneLoad {
    claims: usize,
    width: usize,
    since: Instant,
}

/// A claim stuck longer than this no longer keeps other workers off its lane.
const STUCK: Duration = Duration::from_secs(1);

/// One claim in flight. Dropping it unsettled counts as an empty claim.
struct Claim<'a> {
    discovery: &'a Discovery,
    lane: LaneId,
    settled: bool,
}

impl<'a> Claim<'a> {
    fn new(discovery: &'a Discovery, lane: LaneId) -> Self {
        let now = Instant::now();
        let mut state = discovery.state.lock().unwrap();
        let load = state.loads.entry(lane).or_insert(LaneLoad {
            claims: 0,
            width: 1,
            since: now,
        });
        load.claims += 1;
        load.since = now;
        Self {
            discovery,
            lane,
            settled: false,
        }
    }

    fn settle(mut self, count: usize, more: bool) {
        self.finish(count, more);
    }

    fn finish(&mut self, count: usize, more: bool) {
        self.settled = true;
        let mut state = self.discovery.state.lock().unwrap();
        let State {
            loads,
            turns,
            open,
            single,
            progress,
            idle,
            idle_until,
            nap,
            ..
        } = &mut *state;
        if count > 0 {
            *progress = true;
            *idle = self.discovery.idle;
            if let Some(nap) = nap {
                (nap.quiet, nap.retry) = (None, Duration::ZERO);
            }
        }
        // A lane stays listed while it has a claim in flight.
        if let Some(load) = loads.get_mut(&self.lane) {
            load.claims -= 1;
            if count == 0 {
                load.width = 1;
                turns.truncate(*open);
            } else if *single && load.width < self.discovery.workers {
                load.width += 1;
            }
            if load.width == 1 && load.claims == 0 {
                loads.remove(&self.lane);
            }
        }
        if more {
            *idle_until = Instant::now();
            drop(state);
            self.discovery.wake.all();
        }
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.finish(0, false);
        }
    }
}

/// Shares one discovery page among the workers, so a slow lane never delays a finished worker.
struct Discovery {
    /// Position of the next page. Held across the discovery query, which `state` never is.
    after: AsyncMutex<i64>,
    scans: AtomicU64,
    state: Mutex<State>,
    wake: Wake,
    signal: Arc<Signal>,
    workers: usize,
    page_size: i32,
    scheduled: bool,
    idle: Duration,
    max_idle: Duration,
}

struct State {
    lanes: Vec<LaneId>,
    // None while every lane on the page has weight 1.
    weights: Option<Vec<i16>>,
    /// Indexes into lanes: each open lane once, then the workers that may share one.
    turns: Vec<usize>,
    cursor: usize,
    open: usize,
    single: bool,
    /// Whether a claim found events since the current pass over the pages began.
    progress: bool,
    scanned: Instant,
    idle: Duration,
    idle_until: Instant,
    loads: HashMap<LaneId, LaneLoad>,
    nap: Option<Nap>,
}

/// Decides when the workers of a run sleep.
struct Nap {
    asleep: bool,
    /// Lasts until the sleeper has settled, even if the scan has moved on.
    busy: bool,
    /// When claims stopped finding events.
    quiet: Option<Instant>,
    /// The delay after a refused sleep.
    retry: Duration,
    signal: Arc<Signal>,
}

impl Discovery {
    fn new(options: WorkerOptions<'_>, max_idle: Option<Duration>, sleeps: bool) -> Self {
        let now = Instant::now();
        let signal = Arc::<Signal>::default();
        Self {
            after: AsyncMutex::new(0),
            scans: AtomicU64::new(0),
            state: Mutex::new(State {
                lanes: Vec::new(),
                weights: None,
                turns: Vec::new(),
                cursor: 0,
                open: 0,
                single: false,
                progress: false,
                scanned: now,
                idle: options.idle,
                idle_until: now,
                loads: HashMap::new(),
                nap: sleeps.then(|| Nap {
                    asleep: false,
                    busy: false,
                    quiet: None,
                    retry: Duration::ZERO,
                    signal: signal.clone(),
                }),
            }),
            wake: Wake::default(),
            signal,
            workers: options.max_lanes,
            page_size: options.page_size,
            scheduled: options.process.consume.scheduled,
            idle: options.idle,
            max_idle: max_idle.unwrap_or(options.idle),
        }
    }

    async fn nap(&self, mut sleeper: Sleeper<'_>, stop: &CancellationToken) -> Result<()> {
        loop {
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = self.signal.requested.notified() => {}
            }
            let slept = sleeper.sleep(stop, |slept| self.rise(slept)).await?;
            self.rise(slept);
            if let Some(nap) = &mut self.state.lock().unwrap().nap {
                nap.busy = false;
            }
        }
    }

    fn rise(&self, slept: bool) {
        let mut state = self.state.lock().unwrap();
        let State {
            nap, idle_until, ..
        } = &mut *state;
        let Some(nap) = nap.as_mut().filter(|nap| nap.asleep) else {
            return;
        };
        nap.asleep = false;
        // Work it cannot claim, such as rows locked by others, must not make it spin.
        *idle_until = Instant::now() + nap.retry;
        nap.retry = if slept {
            Duration::ZERO
        } else {
            QUIET.min(self.idle.max(nap.retry * 2))
        };
        if self.signal.signalled.load(Relaxed) {
            nap.quiet = None;
        }
        drop(state);
        self.wake.all();
    }

    /// The time until the next scan may run.
    fn idle_wait(&self) -> Duration {
        let left = self
            .state
            .lock()
            .unwrap()
            .idle_until
            .saturating_duration_since(Instant::now());
        if left.is_zero() { self.idle } else { left }
    }

    async fn take(
        &self,
        queue: &Queue,
        group: &str,
        stop: &CancellationToken,
    ) -> Result<Option<(LaneId, usize)>> {
        let seen = self.scans.load(Relaxed);
        let mut after = self.after.lock().await;
        // A scan that ended while this worker waited also answers for it.
        let fresh = self.scans.load(Relaxed) != seen && *after == 0;
        while !stop.is_cancelled() && !queue.scope.stop.is_cancelled() {
            let first = *after == 0;
            let free = {
                let mut state = self.state.lock().unwrap();
                let now = Instant::now();
                if let Some(turn) = state.take(now, first, self.idle, self.max_idle) {
                    return Ok(Some(turn));
                }
                if fresh || now < state.idle_until {
                    return Ok(None);
                }
                state.free(now, first)
            };
            let page = tokio::select! {
                _ = stop.cancelled() => return Ok(None),
                _ = queue.scope.stop.cancelled() => return Ok(None),
                page = queue.ready_event_lanes(group, self.scheduled, *after, self.page_size) => page?,
            };
            self.scans.fetch_add(1, Relaxed);
            *after = page.next.unwrap_or(0);
            let last = page.next.is_none();
            if !self.fill(page, free, first, last) {
                return Ok(None);
            }
        }
        Ok(None)
    }

    /// False means that no turn is left and the next scan can wait.
    fn fill(
        &self,
        page: ReadyLanes,
        free: HashMap<LaneId, usize>,
        first: bool,
        last: bool,
    ) -> bool {
        let single = first && last;
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let loads = &mut state.loads;
        if single && !loads.is_empty() {
            let listed: HashSet<_> = page.lanes.iter().copied().collect();
            loads.retain(|lane, load| load.claims > 0 || listed.contains(lane));
        }
        let room: Vec<_> = page
            .lanes
            .iter()
            .map(|lane| {
                free.get(lane)
                    .copied()
                    .or_else(|| loads.get(lane).map(|load| load.width))
                    .unwrap_or(1)
            })
            .collect();
        state.turns.clear();
        for depth in 0.. {
            let before = state.turns.len();
            let open = room.iter().enumerate().filter(|&(_, &n)| n > depth);
            state.turns.extend(open.map(|(index, _)| index));
            if depth == 0 {
                state.open = state.turns.len();
            }
            if state.turns.len() == before || !single || state.turns.len() >= self.workers {
                break;
            }
        }
        state.weights = page
            .weights
            .filter(|weights| weights.len() == page.lanes.len());
        state.lanes = page.lanes;
        state.single = single;
        state.cursor = 0;
        state.scanned = Instant::now();
        if state.lanes.is_empty() && last {
            // An empty last page says nothing about the lanes passed earlier.
            if state.progress && !first {
                return true;
            }
            state.pause(self.max_idle);
        }
        !state.turns.is_empty() || !last
    }
}

impl State {
    fn take(
        &mut self,
        now: Instant,
        first: bool,
        idle: Duration,
        max_idle: Duration,
    ) -> Option<(LaneId, usize)> {
        if self.cursor >= self.turns.len() || self.cursor >= self.open && now - self.scanned >= idle
        {
            if first && self.fruitless(now) {
                self.lanes.clear();
                self.turns.clear();
                (self.cursor, self.open) = (0, 0);
                self.pause(max_idle);
            }
            return None;
        }
        let index = self.turns[self.cursor];
        self.cursor += 1;
        let weight = self
            .weights
            .as_ref()
            .map_or(1, |weights| weights[index].clamp(1, 1000) as usize);
        Some((self.lanes[index], weight))
    }

    /// Whether the last pass listed lanes, but no claim found an event there: all expired or locked
    /// by others.
    fn fruitless(&self, now: Instant) -> bool {
        !self.progress
            && !self.lanes.is_empty()
            && !self
                .loads
                .values()
                .any(|load| load.claims > 0 && now - load.since < STUCK)
    }

    fn pause(&mut self, max_idle: Duration) {
        self.idle_until = self.scanned + self.idle;
        self.idle = max_idle.min(self.idle * 2);
        if let Some(nap) = &mut self.nap {
            let quiet = *nap.quiet.get_or_insert(self.scanned);
            if !nap.busy && self.scanned - quiet >= QUIET {
                (nap.asleep, nap.busy) = (true, true);
                self.idle_until = self.scanned + FOREVER;
                nap.signal.request();
            }
        }
    }

    /// How many more claims each lane can take, read before the query: a claim in flight may be
    /// taking the very events that make its lane look ready.
    fn free(&mut self, now: Instant, first: bool) -> HashMap<LaneId, usize> {
        self.progress &= !first;
        if let Some(nap) = self.nap.as_mut().filter(|nap| nap.asleep) {
            nap.asleep = false;
            nap.signal.rouse();
        }
        self.loads
            .iter()
            .filter(|(_, load)| now - load.since < STUCK)
            .map(|(&lane, load)| (lane, load.width.saturating_sub(load.claims)))
            .collect()
    }
}

fn check_worker_options(
    group: &str,
    options: WorkerOptions<'_>,
    max_idle: Option<Duration>,
) -> Result<()> {
    check_name(group, 128)?;
    check_limit(options.page_size, 1000)?;
    check_count(options.max_lanes, 1000)?;
    check_count(options.burst, 1024)?;
    check_limit(options.process.limit, 1000)?;
    check_count(options.process.concurrency, 1000)?;
    if options.idle.is_zero() || options.idle > Duration::from_millis(i32::MAX as u64) {
        return Err(Error::InvalidInput("invalid worker idle timer"));
    }
    if max_idle
        .is_some_and(|max| max < options.idle || max > Duration::from_millis(i32::MAX as u64))
    {
        return Err(Error::InvalidInput(
            "expected a maximum idle of at least idle",
        ));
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    #[test]
    fn workers_join_a_lane_as_its_claims_find_events() {
        let hour = Duration::from_secs(3600);
        let options = WorkerOptions {
            max_lanes: 4,
            idle: hour,
            ..Default::default()
        };
        let discovery = Discovery::new(options, Some(hour * 4), false);
        let scan = |lanes: &[LaneId], first, last| {
            let free = discovery.state.lock().unwrap().free(Instant::now(), first);
            let page = ReadyLanes {
                lanes: lanes.to_vec(),
                next: None,
                weights: None,
            };
            discovery.fill(page, free, first, last)
        };
        let turns = |lanes: &[LaneId]| {
            scan(lanes, true, true);
            discovery.state.lock().unwrap().turns.len()
        };
        assert_eq!(turns(&[1]), 1);
        let first = Claim::new(&discovery, 1);
        assert_eq!(turns(&[1]), 0, "beside the first claim");
        assert_eq!(turns(&[1, 2]), 1, "lane 2 alone");
        first.settle(3, true);
        assert_eq!(turns(&[1]), 2, "after one hit");
        for _ in 0..5 {
            Claim::new(&discovery, 1).settle(1, true);
        }
        assert_eq!(turns(&[1]), 4, "every worker");
        drop(Claim::new(&discovery, 1));
        assert_eq!(turns(&[1]), 1, "after a failed claim");
        let stuck = Claim::new(&discovery, 1);
        let past = Instant::now() - STUCK * 2;
        let since = |state: &mut State| state.loads.get_mut(&1).unwrap().since = past;
        since(&mut discovery.state.lock().unwrap());
        assert_eq!(turns(&[1]), 1, "beside a stuck claim");
        drop(stuck);
        // An empty last page starts the next pass at once only after a hit in this one.
        scan(&[1], true, false);
        Claim::new(&discovery, 1).settle(1, false);
        assert!(scan(&[], false, true));
        scan(&[1], true, false);
        assert!(!scan(&[], false, true));
        // A lane that lists events nobody can claim backs off like an empty scan.
        let take = || {
            let mut state = discovery.state.lock().unwrap();
            state.take(Instant::now(), true, hour, hour * 4)
        };
        for lanes in [&[][..], &[1]] {
            Claim::new(&discovery, 1).settle(1, false);
            for want in [hour, hour * 2, hour * 4, hour * 4] {
                turns(lanes);
                while take().is_some() {
                    drop(Claim::new(&discovery, 1));
                }
                let wait = discovery.idle_wait();
                assert!(wait <= want && wait > want - Duration::from_secs(60));
            }
        }
        assert!(discovery.state.lock().unwrap().loads.is_empty());
    }

    #[tokio::test]
    async fn idle_shards_back_off_until_a_hit() {
        let ms = Duration::from_millis;
        let options = WorkerPoolOptions {
            scaling: ScalingOptions {
                min: 16,
                initial: 16,
                ..Default::default()
            },
            idle: ms(10),
            ..Default::default()
        };
        let (polls, hit) = (AtomicUsize::new(0), AtomicBool::new(false));
        let stop = CancellationToken::new();
        let poll = |_| async {
            polls.fetch_add(1, Relaxed);
            Ok(hit.swap(false, Relaxed) as usize)
        };
        let run = run_workers_with_max_idle(poll, stop.clone(), options.clone(), ms(160));
        let watch = async {
            tokio::time::sleep(ms(800)).await;
            assert!(polls.load(Relaxed) <= 9 * 16, "{polls:?} while idle");
            hit.store(true, Relaxed);
            while hit.load(Relaxed) {
                tokio::time::sleep(ms(1)).await;
            }
            let before = polls.load(Relaxed);
            tokio::time::sleep(ms(60)).await;
            assert!(polls.load(Relaxed) - before >= 32, "after a hit");
            stop.cancel();
        };
        tokio::join!(run, watch).0.unwrap();
        let short = run_workers_with_max_idle(poll, CancellationToken::new(), options, ms(1));
        assert!(short.await.is_err());
    }
}
