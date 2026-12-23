use crate::{CancellationToken, Error, Result};
use futures_util::{
    future::BoxFuture,
    stream::{FuturesUnordered, StreamExt},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Mutex, Notify},
    time::{Instant, sleep, sleep_until},
};

const SHARDS: usize = 16;
pub(crate) const FOREVER: Duration = Duration::from_secs(365 * 86400);

pub fn worker_shards(id: usize, workers: usize) -> Result<Vec<usize>> {
    if workers > SHARDS || id >= workers {
        return Err(Error::InvalidInput(
            "expected 1..16 workers and a zero-based worker ID",
        ));
    }
    Ok((id..SHARDS).step_by(workers).collect())
}

pub fn workers_for_capacity(
    capacity: f64,
    workers_per_unit: f64,
    min: usize,
    max: usize,
) -> Result<usize> {
    if !capacity.is_finite()
        || capacity < 0.0
        || !workers_per_unit.is_finite()
        || workers_per_unit <= 0.0
        || min == 0
        || max > 256
        || min > max
    {
        return Err(Error::InvalidInput(
            "invalid worker capacity, factor or bounds",
        ));
    }
    Ok(((capacity * workers_per_unit) as usize).clamp(min, max))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WorkerLoad {
    pub capacity: Option<f64>,
    pub backlog: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WorkerSample {
    pub load: WorkerLoad,
    pub elapsed: Duration,
    pub completed: u64,
    pub hit_ratio: f64,
    pub mean_latency: Duration,
}

#[derive(Clone, Copy, Debug)]
pub struct ScalingOptions {
    pub min: usize,
    pub max: usize,
    pub initial: usize,
    pub workers_per_unit: f64,
    pub target_latency: Duration,
}

impl Default for ScalingOptions {
    fn default() -> Self {
        Self {
            min: 1,
            max: SHARDS,
            initial: 1,
            workers_per_unit: 1.0,
            target_latency: Duration::from_millis(25),
        }
    }
}

struct Probe {
    from: usize,
    baseline: f64,
    first_rate: Option<f64>,
}

pub struct AdaptiveWorkers {
    options: ScalingOptions,
    width: usize,
    limit: usize,
    ceiling: usize,
    idle: usize,
    slow: usize,
    busy: usize,
    retry: usize,
    settle: bool,
    probe: Option<Probe>,
}

impl AdaptiveWorkers {
    pub fn new(options: ScalingOptions) -> Result<Self> {
        let o = options;
        workers_for_capacity(1.0, o.workers_per_unit, o.min, o.max)?;
        if !(o.min..=o.max).contains(&o.initial) || o.target_latency.is_zero() {
            return Err(Error::InvalidInput(
                "invalid initial worker count or target latency",
            ));
        }
        Ok(Self {
            options,
            width: o.initial,
            limit: o.max,
            ceiling: o.max,
            idle: 0,
            slow: 0,
            busy: 0,
            retry: 0,
            settle: false,
            probe: None,
        })
    }

    pub fn concurrency(&self) -> usize {
        self.width
    }

    fn resize(&mut self, n: usize) -> usize {
        self.width = n;
        self.idle = 0;
        self.slow = 0;
        self.busy = 0;
        self.probe = None;
        self.settle = true;
        n
    }

    /// Apply one complete observation window. Shrinking only affects new polls.
    pub fn update(&mut self, s: WorkerSample) -> Result<usize> {
        if s.elapsed.is_zero() || !(0.0..=1.0).contains(&s.hit_ratio) {
            return Err(Error::InvalidInput("invalid worker sample"));
        }
        let o = self.options;
        if let Some(cap) = s.load.capacity {
            let limit = workers_for_capacity(cap, o.workers_per_unit, o.min, o.max)?;
            if self.limit != limit {
                self.limit = limit;
                self.ceiling = limit;
                self.retry = 0;
                self.busy = 0;
                self.probe = None;
                if self.width > limit {
                    return Ok(self.resize(limit));
                }
            }
        }
        if std::mem::take(&mut self.settle) {
            return Ok(self.width);
        }
        let rate = s.completed as f64 / s.elapsed.as_secs_f64();
        let busy = s.completed > 0
            && s.load
                .backlog
                .map_or(s.hit_ratio >= 0.7, |n| n > self.width as u64);
        let idle = s
            .load
            .backlog
            .map_or(s.hit_ratio < 0.1, |n| n == 0 && s.hit_ratio < 0.4);
        self.idle = if idle { self.idle + 1 } else { 0 };
        self.slow = if s.mean_latency.as_secs_f64() > o.target_latency.as_secs_f64() * 1.25 {
            self.slow + 1
        } else {
            0
        };
        if self.idle >= 3 {
            self.ceiling = self.limit;
            return Ok(self.resize(o.min.max(self.width / 2)));
        }
        if self.slow >= 2 && self.width > o.min {
            self.ceiling = self.width - 1;
            self.retry = 0;
            return Ok(self.resize(o.min.max(self.width * 3 / 4)));
        }
        if busy && self.ceiling < self.limit {
            self.retry += 1;
            if self.retry >= 30 {
                self.ceiling = self.limit;
                self.retry = 0;
            }
        }
        if let Some(mut p) = self.probe.take().filter(|_| busy) {
            if let Some(first) = p.first_rate {
                if (first + rate) / 2.0 < p.baseline * 1.05 {
                    self.ceiling = p.from;
                    self.retry = 0;
                    return Ok(self.resize(p.from));
                }
            } else {
                p.first_rate = Some(rate);
                self.probe = Some(p);
            }
            return Ok(self.width);
        }
        self.busy = if busy && s.mean_latency <= o.target_latency {
            self.busy + 1
        } else {
            0
        };
        if self.busy >= 2 && self.width < self.ceiling {
            let from = self.width;
            self.resize(self.ceiling.min(from + from.div_ceil(2)));
            self.probe = Some(Probe {
                from,
                baseline: rate,
                first_rate: None,
            });
        }
        Ok(self.width)
    }
}

pub type LoadReader = Arc<dyn Fn() -> BoxFuture<'static, Result<WorkerLoad>> + Send + Sync>;
pub type SampleHandler =
    Arc<dyn Fn(WorkerSample, usize) -> BoxFuture<'static, Result<()>> + Send + Sync>;

#[derive(Clone)]
pub struct WorkerPoolOptions {
    pub scaling: ScalingOptions,
    pub interval: Duration,
    pub idle: Duration,
    pub read_load: Option<LoadReader>,
    pub on_sample: Option<SampleHandler>,
}
impl Default for WorkerPoolOptions {
    fn default() -> Self {
        Self {
            scaling: ScalingOptions::default(),
            interval: Duration::from_secs(1),
            idle: Duration::from_millis(25),
            read_load: None,
            on_sample: None,
        }
    }
}

/// Poll the 16 shards in rotation and drain admitted callbacks on shutdown.
pub async fn run_workers<F, Fut>(
    handle: F,
    stop: CancellationToken,
    options: WorkerPoolOptions,
) -> Result<()>
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = Result<usize>>,
{
    let idle = Idle::Slots(options.idle);
    run_pool(SHARDS, |slot, _| handle(slot), stop, options, idle).await
}

/// `run_workers`, with consecutive empty polls of a shard doubling its delay up to `max_idle`.
pub async fn run_workers_with_max_idle<F, Fut>(
    handle: F,
    stop: CancellationToken,
    options: WorkerPoolOptions,
    max_idle: Duration,
) -> Result<()>
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = Result<usize>>,
{
    let idle = Idle::Slots(max_idle);
    run_pool(SHARDS, |slot, _| handle(slot), stop, options, idle).await
}

#[derive(Default)]
pub(crate) struct Wake {
    count: AtomicU64,
    pub signal: Notify,
}

impl Wake {
    /// Polls the idle slots now.
    pub fn all(&self) {
        self.count.fetch_add(1, Relaxed);
        self.signal.notify_waiters();
    }
}

/// The delay after an empty poll.
pub(crate) enum Idle<'a> {
    /// Each slot doubles its own up to this.
    Slots(Duration),
    /// Slots share one source of work, which knows when to look again.
    Shared(&'a Wake, &'a (dyn Fn() -> Duration + Sync)),
}

async fn measurement(
    o: &WorkerPoolOptions,
    stop: &CancellationToken,
    previous: Option<(WorkerSample, usize)>,
) -> Result<WorkerLoad> {
    if let (Some(send), Some((sample, width))) = (&o.on_sample, previous) {
        send(sample, width).await?;
    }
    tokio::select! {
        _ = stop.cancelled() => return Ok(WorkerLoad::default()),
        _ = sleep(o.interval) => {}
    }
    if let Some(load) = &o.read_load {
        load().await
    } else {
        Ok(WorkerLoad::default())
    }
}

pub(crate) async fn run_pool<F, Fut>(
    slots: usize,
    handle: F,
    stop: CancellationToken,
    options: WorkerPoolOptions,
    idle: Idle<'_>,
) -> Result<()>
where
    F: Fn(usize, CancellationToken) -> Fut,
    Fut: Future<Output = Result<usize>>,
{
    let mut controller = AdaptiveWorkers::new(options.scaling)?;
    let unused = Wake::default();
    let (wake, max_idle) = match &idle {
        Idle::Slots(max) => (&unused, *max),
        Idle::Shared(wake, _) => (*wake, options.idle),
    };
    // Slots that share a source all know when to look again.
    let longest = match &idle {
        Idle::Slots(max) => *max,
        Idle::Shared(..) => FOREVER,
    };
    if slots > 256
        || controller.options.max > slots
        || max_idle < options.idle
        || [options.interval, options.idle, max_idle]
            .iter()
            .any(|d| d.is_zero() || d.as_millis() > i32::MAX as u128)
    {
        return Err(Error::InvalidInput("invalid worker slots or timers"));
    }
    let stop = stop.child_token();
    let mut pending = FuturesUnordered::new();
    let mut start = Instant::now();
    let mut ready = vec![Some(start); slots];
    let mut waits = vec![options.idle; slots];
    let mut wakes = 0;
    let mut cursor = 0;
    let measurement = measurement(&options, &stop, None);
    tokio::pin!(measurement);
    let (mut polls, mut hits, mut completed) = (0u64, 0u32, 0u64);
    let mut latency = Duration::ZERO;
    let mut error = None;
    let mut measuring = true;
    let mut turns = 0;
    while !stop.is_cancelled() {
        // Registered before the count is read, so no wake is lost.
        let woken = wake.signal.notified();
        let now = Instant::now();
        let seen = wake.count.load(Relaxed);
        if seen != wakes {
            wakes = seen;
            for at in ready.iter_mut().flatten() {
                *at = now;
            }
        }
        let mut next = now + longest;
        for _ in 0..slots {
            if pending.len() >= controller.concurrency() || stop.is_cancelled() {
                break;
            }
            let slot = cursor;
            cursor = (cursor + 1) % slots;
            let Some(at) = ready[slot] else { continue };
            if at > now {
                next = next.min(at);
                continue;
            }
            ready[slot] = None;
            let work = handle(slot, stop.clone());
            pending.push(async move { (slot, now, seen, work.await) });
        }
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = woken => {}
            _ = sleep_until(next), if pending.len() < controller.concurrency() => {},
            Some((slot, since, seen, result)) = pending.next() => {
                let count = match result {
                    Ok(n) => n,
                    Err(e) => { error = Some(e); break; }
                };
                let now = Instant::now();
                polls += 1;
                if count > 0 {
                    completed = completed.saturating_add(count as u64);
                    hits += 1;
                    latency += now - since;
                    ready[slot] = Some(now);
                    if max_idle > options.idle {
                        waits.fill(options.idle);
                        for at in ready.iter_mut().flatten() {
                            *at = (*at).min(now + options.idle);
                        }
                    }
                } else {
                    // A wake during this poll may announce work it missed.
                    let missed = wake.count.load(Relaxed) != seen;
                    ready[slot] = Some(match &idle {
                        Idle::Shared(..) if missed => now,
                        Idle::Shared(_, wait) => now + wait(),
                        Idle::Slots(max) => {
                            let wait = waits[slot];
                            waits[slot] = (wait * 2).min(*max);
                            now + wait
                        }
                    });
                }
                turns += 1;
                if turns == slots {
                    turns = 0;
                    tokio::task::yield_now().await;
                }
            }
            load = &mut measurement => {
                measuring = false;
                let load = match load {
                    Ok(value) => value,
                    Err(e) => { error = Some(e); break; }
                };
                if stop.is_cancelled() {
                    break;
                }
                let now = Instant::now();
                let sample = WorkerSample {
                    load,
                    elapsed: now - start,
                    completed,
                    hit_ratio: hits as f64 / polls.max(1) as f64,
                    mean_latency: latency / hits.max(1),
                };
                let width = match controller.update(sample) {
                    Ok(n) => n,
                    Err(e) => { error = Some(e); break; }
                };
                start = now;
                polls = 0;
                hits = 0;
                latency = Duration::ZERO;
                completed = 0;
                measurement.set(self::measurement(&options, &stop, Some((sample, width))));
                measuring = true;
            }
        }
    }
    stop.cancel();
    let drain = async {
        while let Some((.., r)) = pending.next().await {
            if let Err(e) = r {
                error.get_or_insert(e);
            }
        }
    };
    let sample = async {
        if measuring {
            measurement.await?;
        }
        Result::Ok(())
    };
    let (_, observed) = tokio::join!(drain, sample);
    error.map_or(observed, Err)
}

#[derive(Debug, Clone)]
pub struct AuroraMetricRequest {
    pub namespace: &'static str,
    pub metric_name: &'static str,
    pub dimensions: [(&'static str, String); 1],
    pub start_time: SystemTime,
    pub end_time: SystemTime,
    pub period: u32,
    pub statistics: [&'static str; 1],
}

#[derive(Debug, Clone, Copy)]
pub struct AuroraDatapoint {
    pub timestamp: SystemTime,
    pub average: f64,
}

pub struct AuroraWriterOptions {
    pub instance_id: String,
    pub fallback_capacity: f64,
    pub refresh: Duration,
    pub stale: Duration,
}

impl AuroraWriterOptions {
    pub fn new(instance_id: impl Into<String>, fallback_capacity: f64) -> Self {
        Self {
            instance_id: instance_id.into(),
            fallback_capacity,
            refresh: Duration::from_secs(60),
            stale: Duration::from_secs(180),
        }
    }
}

#[derive(Default)]
struct Observations {
    next: Option<Instant>,
    latest: Option<AuroraDatapoint>,
}

/// Serialize refreshes per writer. Missing metrics never extend the lifetime of a sample.
pub fn aurora_writer_load<F, Fut, E>(
    options: AuroraWriterOptions,
    get_metric_statistics: F,
) -> Result<LoadReader>
where
    F: Fn(AuroraMetricRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<Vec<AuroraDatapoint>, E>> + Send + 'static,
{
    let AuroraWriterOptions {
        instance_id,
        fallback_capacity,
        refresh,
        stale,
    } = options;
    let instance_id = instance_id.trim().to_owned();
    if instance_id.is_empty()
        || !fallback_capacity.is_finite()
        || fallback_capacity < 0.0
        || refresh < Duration::from_secs(60)
        || refresh > stale
        || stale > Duration::from_secs(3600)
    {
        return Err(Error::InvalidInput("invalid Aurora writer options"));
    }
    let shared = Arc::new((
        Mutex::new(Observations::default()),
        instance_id,
        get_metric_statistics,
    ));
    Ok(Arc::new(move || {
        let shared = Arc::clone(&shared);
        Box::pin(async move {
            let (state, id, get) = shared.as_ref();
            let mut cache = state.lock().await;
            let now = Instant::now();
            if cache.next.is_none_or(|next| now >= next) {
                let end = SystemTime::now();
                let start = end - stale;
                let request = AuroraMetricRequest {
                    namespace: "AWS/RDS",
                    metric_name: "ServerlessDatabaseCapacity",
                    dimensions: [("DBInstanceIdentifier", id.clone())],
                    start_time: start,
                    end_time: end,
                    period: 60,
                    statistics: ["Average"],
                };
                if let Ok(points) = get(request).await {
                    for p in points {
                        if p.average.is_finite()
                            && p.average >= 0.0
                            && p.timestamp > start
                            && p.timestamp <= end
                            && cache
                                .latest
                                .is_none_or(|last| last.timestamp <= p.timestamp)
                        {
                            cache.latest = Some(p);
                        }
                    }
                }
                cache.next = Some(now + refresh);
            }
            let value = cache
                .latest
                .filter(|p| p.timestamp.elapsed().is_ok_and(|age| age < stale))
                .map_or(fallback_capacity, |p| p.average);
            Ok(WorkerLoad {
                capacity: Some(value),
                backlog: None,
            })
        })
    }))
}
