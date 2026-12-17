use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::wire::{Interval, MAX_BATCH_PAYLOAD};
use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct AutoBatchOptions {
    pub max_items: usize,
    pub max_wait: Duration,
    pub max_bytes: usize,
    pub max_pending: usize,
    pub max_pending_bytes: usize,
}

impl AutoBatchOptions {
    pub(crate) fn check(self) -> Result<()> {
        check_count(self.max_items, 1000)?;
        if self.max_pending < self.max_items
            || self.max_pending_bytes == 0
            || !(1..=MAX_BATCH_PAYLOAD).contains(&self.max_bytes)
            || self.max_wait.is_zero()
            || self.max_wait > Duration::from_millis(i32::MAX as u64)
        {
            return Err(Error::InvalidInput("invalid automatic batch bounds"));
        }
        Ok(())
    }
}

impl Default for AutoBatchOptions {
    fn default() -> Self {
        Self {
            max_items: 64,
            max_wait: Duration::from_millis(2),
            max_bytes: 1024 * 1024,
            max_pending: 8192,
            max_pending_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    Event,
    Text,
    One,
    Scheduled,
    Buffered,
}

impl Kind {
    fn ledger(self) -> Self {
        if self == Self::Scheduled {
            Self::Buffered
        } else {
            self
        }
    }
}

pub(crate) enum Input<'a> {
    Event(Event<'a>),
    Text(&'a str),
    One(&'a [u8], Option<DateTime<Utc>>),
    Scheduled(&'a [u8], DateTime<Utc>),
    Buffered(&'a [u8]),
}

impl Input<'_> {
    fn meta(&self) -> (Kind, usize, usize) {
        match self {
            Self::Event(event) => (
                Kind::Event,
                event.payload.len(),
                4 + event.event_type.len() + 12 * usize::from(event.scheduled_at.is_some()),
            ),
            Self::Text(text) => (Kind::Text, text.len(), 0),
            Self::One(bytes, at) => (Kind::One, bytes.len(), 12 * usize::from(at.is_some())),
            Self::Scheduled(bytes, _) => (Kind::Scheduled, bytes.len(), 12),
            Self::Buffered(bytes) => (Kind::Buffered, bytes.len(), 0),
        }
    }

    fn snapshot(self, route: Option<&(Arc<str>, Option<DateTime<Utc>>)>) -> Body {
        match self {
            Self::Event(event) => Body::Event(
                Bytes::copy_from_slice(event.payload),
                route.map_or_else(|| event.event_type.into(), |(kind, _)| kind.clone()),
                event.scheduled_at,
            ),
            Self::Text(text) => Body::Text(text.into()),
            Self::One(bytes, at) => Body::Binary(Bytes::copy_from_slice(bytes), at),
            Self::Scheduled(bytes, at) => Body::Binary(Bytes::copy_from_slice(bytes), Some(at)),
            Self::Buffered(bytes) => Body::Binary(Bytes::copy_from_slice(bytes), None),
        }
    }
}

enum Body {
    Event(Bytes, Arc<str>, Option<DateTime<Utc>>),
    Text(String),
    Binary(Bytes, Option<DateTime<Utc>>),
}

impl Body {
    fn array_bytes(&self) -> usize {
        4 + match self {
            Self::Event(body, ..) | Self::Binary(body, _) => body.len(),
            Self::Text(text) => text.len(),
        }
    }

    fn text(&self) -> &str {
        let Self::Text(text) = self else {
            unreachable!("text writer bucket")
        };
        text
    }

    fn binary(&self) -> (&[u8], Option<DateTime<Utc>>) {
        let Self::Binary(payload, at) = self else {
            unreachable!("binary writer bucket")
        };
        (payload, *at)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    kind: Kind,
    lane: LaneId,
    ttl: Option<Duration>,
    mode: Compression,
    codec: CompressionOptions,
    pipeline: usize,
    route: Option<(Arc<str>, Option<DateTime<Utc>>)>,
}

type BatchResult<T> = std::result::Result<T, Arc<Error>>;

// Keep the common push inline to avoid an extra allocation per submission.
#[allow(clippy::large_enum_variant)]
enum Command {
    Push(Key, Pending),
    Flush(oneshot::Sender<BatchResult<()>>),
    Close,
}

struct Pending {
    id: Uuid,
    body: Body,
    reply: oneshot::Sender<BatchResult<bool>>,
    budget: Permit,
    producers: Option<Arc<pipeline::Producers>>,
}

#[derive(Default)]
struct Budget {
    count: usize,
    bytes: usize,
    closed: bool,
}

struct Permit {
    budget: Arc<Mutex<Budget>>,
    bytes: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut budget = self.budget.lock().expect("writer budget poisoned");
        budget.count -= 1;
        budget.bytes -= self.bytes;
    }
}

#[derive(Clone)]
pub(crate) struct Batcher(pub(crate) Arc<Writer>);

pub(crate) struct Writer {
    tx: mpsc::UnboundedSender<Command>,
    drained: watch::Receiver<Option<BatchResult<()>>>,
    budget: Arc<Mutex<Budget>>,
    options: AutoBatchOptions,
    payload_only: bool,
}

impl Batcher {
    pub(crate) fn start(queue: &Queue, options: AutoBatchOptions) -> Result<Self> {
        options.check()?;
        Self::new(queue, options, false)
    }

    pub(crate) fn buffered(queue: &Queue, options: AutoBatchOptions) -> Result<Self> {
        Self::new(queue, options, true)
    }

    fn new(queue: &Queue, options: AutoBatchOptions, payload_only: bool) -> Result<Self> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::InvalidInput("automatic batching needs a Tokio runtime"))?;
        let (tx, rx) = mpsc::unbounded_channel();
        let (notify, drained) = watch::channel(None);
        let mut client = queue.clone();
        // The driver must not hold another sender to its own channel.
        client.batch = None;
        client.internal_writer = true;
        client.producers = None;
        runtime.spawn(async move {
            let result = Driver::new(client, options).run(rx).await;
            notify.send_replace(Some(result));
        });
        Ok(Self(Arc::new(Writer {
            tx,
            drained,
            budget: Arc::new(Mutex::new(Budget::default())),
            options,
            payload_only,
        })))
    }

    pub(crate) async fn submit(
        &self,
        queue: &Queue,
        lane: LaneId,
        id: Uuid,
        input: Input<'_>,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        ttl.map(Interval::positive).transpose()?;
        let (kind, size, extra) = input.meta();
        // Automatic sends include the UUID, array lengths and optional fields.
        let bytes = if self.0.payload_only {
            size
        } else {
            size + 24 + extra
        };
        let route = match &input {
            Input::Event(event) if queue.compression == Compression::Shared => {
                Some((Arc::from(event.event_type), event.scheduled_at))
            }
            _ => None,
        };
        let key = Key {
            kind,
            lane,
            ttl,
            mode: queue.compression,
            codec: queue.codec_options,
            pipeline: queue
                .producers
                .as_ref()
                .map_or(0, |pool| Arc::as_ptr(pool) as usize),
            route,
        };
        let (reply, result) = oneshot::channel();
        let accepted = {
            let mut budget = self.0.budget.lock().expect("writer budget poisoned");
            if budget.closed || queue.scope.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            if budget.count == self.0.options.max_pending
                || bytes
                    > self
                        .0
                        .options
                        .max_pending_bytes
                        .saturating_sub(budget.bytes)
            {
                return Err(Error::Full);
            }
            budget.count += 1;
            budget.bytes += bytes;
            let body = input.snapshot(key.route.as_ref());
            self.0.tx.send(Command::Push(
                key,
                Pending {
                    id,
                    body,
                    reply,
                    producers: queue.producers.clone(),
                    budget: Permit {
                        budget: self.0.budget.clone(),
                        bytes,
                    },
                },
            ))
        };
        // A failed send returns its permit; drop it outside the budget lock.
        accepted.map_err(|_| Error::Closed)?;
        result
            .await
            .map_err(|_| Error::Closed)?
            .map_err(Error::Batch)
    }

    pub(crate) async fn flush(&self) -> Result<()> {
        let (reply, result) = oneshot::channel();
        let sent = {
            let budget = self.0.budget.lock().expect("writer budget poisoned");
            !budget.closed && self.0.tx.send(Command::Flush(reply)).is_ok()
        };
        if sent {
            return result
                .await
                .map_err(|_| Error::Closed)?
                .map_err(Error::Batch);
        }
        self.wait_closed().await
    }

    pub(crate) async fn close(&self) -> Result<()> {
        {
            let mut budget = self.0.budget.lock().expect("writer budget poisoned");
            if !budget.closed {
                budget.closed = true;
                let _ = self.0.tx.send(Command::Close);
            }
        }
        self.wait_closed().await
    }

    async fn wait_closed(&self) -> Result<()> {
        let mut drained = self.0.drained.clone();
        let result = drained
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Error::Closed)?;
        result
            .as_ref()
            .expect("queue drained")
            .clone()
            .map_err(Error::Batch)
    }
}

#[derive(Default)]
struct Bucket {
    entries: Vec<Pending>,
    bytes: usize,
}

const DEFAULT_IN_FLIGHT: usize = 4;

enum Position {
    Waiting(Key),
    Sending,
}

type Completed = (Kind, Bucket, BatchResult<Vec<bool>>);

struct Driver {
    queue: Queue,
    options: AutoBatchOptions,
    buckets: HashMap<Key, Bucket>,
    pending: HashMap<(Kind, Uuid), Position>,
    sending: FuturesUnordered<BoxFuture<'static, Completed>>,
    first_error: Option<Arc<Error>>,
}

impl Driver {
    fn new(queue: Queue, options: AutoBatchOptions) -> Self {
        Self {
            queue,
            options,
            buckets: HashMap::new(),
            pending: HashMap::new(),
            sending: FuturesUnordered::new(),
            first_error: None,
        }
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Command>) -> BatchResult<()> {
        let mut deadline = None;
        loop {
            tokio::select! {
                biased;
                Some(done) = self.sending.next() => self.complete(done),
                _ = async { tokio::time::sleep_until(deadline.expect("batch deadline")).await }, if deadline.is_some() => {
                    self.dispatch_all().await;
                    deadline = None;
                }
                message = rx.recv() => match message {
                    Some(Command::Push(key, pending)) => {
                        let since = Instant::now();
                        self.push(key, pending).await;
                        if self.buckets.is_empty() {
                            deadline = None;
                        } else if deadline.is_none() {
                            deadline = Some(since + self.options.max_wait);
                        }
                    }
                    Some(Command::Flush(reply)) => {
                        self.drain().await;
                        deadline = None;
                        let _ = reply.send(self.result());
                    }
                    Some(Command::Close) | None => {
                        self.drain().await;
                        return self.result();
                    }
                }
            }
        }
    }

    async fn push(&mut self, key: Key, pending: Pending) {
        let uuid_key = (key.kind.ledger(), pending.id);
        // Do not submit a duplicate until PostgreSQL has settled its prior publication.
        while let Some(position) = self.pending.get(&uuid_key) {
            match position {
                Position::Waiting(previous) => self.flush_bucket(previous.clone()).await,
                Position::Sending => self.finish_one().await,
            }
        }
        let bytes = pending.body.array_bytes();
        if self
            .buckets
            .get(&key)
            .is_some_and(|bucket| bucket.bytes + bytes > self.options.max_bytes)
        {
            self.flush_bucket(key.clone()).await;
        }
        self.pending
            .insert(uuid_key, Position::Waiting(key.clone()));
        let bucket = self.buckets.entry(key.clone()).or_default();
        bucket.bytes += bytes;
        bucket.entries.push(pending);
        if bucket.entries.len() >= self.options.max_items || bucket.bytes >= self.options.max_bytes
        {
            self.flush_bucket(key).await;
        }
    }

    async fn flush_bucket(&mut self, key: Key) {
        if let Some(bucket) = self.buckets.remove(&key) {
            self.dispatch(key, bucket).await;
        }
    }

    async fn dispatch_all(&mut self) {
        for (key, bucket) in std::mem::take(&mut self.buckets) {
            self.dispatch(key, bucket).await;
        }
    }

    async fn dispatch(&mut self, key: Key, bucket: Bucket) {
        let limit = bucket.entries[0]
            .producers
            .as_ref()
            .map_or(DEFAULT_IN_FLIGHT, |pool| pool.capacity());
        while self.sending.len() >= limit {
            self.finish_one().await;
        }
        for entry in &bucket.entries {
            self.pending
                .insert((key.kind.ledger(), entry.id), Position::Sending);
        }
        let mut queue = self.queue.clone();
        queue.compression = key.mode;
        queue.codec_options = key.codec;
        queue.producers = bucket.entries[0].producers.clone();
        self.sending.push(publish(queue, key, bucket).boxed());
    }

    async fn finish_one(&mut self) {
        if let Some(done) = self.sending.next().await {
            self.complete(done);
        }
    }

    async fn drain(&mut self) {
        self.dispatch_all().await;
        while let Some(done) = self.sending.next().await {
            self.complete(done);
        }
    }

    fn complete(&mut self, (kind, bucket, result): Completed) {
        for entry in &bucket.entries {
            self.pending.remove(&(kind.ledger(), entry.id));
        }
        if let Some(error) = confirm(bucket, result) {
            self.first_error.get_or_insert(error);
        }
    }

    fn result(&mut self) -> BatchResult<()> {
        self.first_error.take().map_or(Ok(()), Err)
    }
}

async fn publish(queue: Queue, key: Key, bucket: Bucket) -> Completed {
    let kind = key.kind;
    let result = send(&queue, key, &bucket.entries)
        .await
        .and_then(|flags| {
            if flags.len() == bucket.entries.len() {
                Ok(flags)
            } else {
                Err(Error::Wire("invalid batch result length"))
            }
        })
        .map_err(Arc::new);
    (kind, bucket, result)
}

fn confirm(bucket: Bucket, result: BatchResult<Vec<bool>>) -> Option<Arc<Error>> {
    for (i, Pending { reply, budget, .. }) in bucket.entries.into_iter().enumerate() {
        let flag = result.as_ref().map(|flags| flags[i]).map_err(Arc::clone);
        drop(budget);
        let _ = reply.send(flag);
    }
    result.err()
}

async fn send(queue: &Queue, key: Key, entries: &[Pending]) -> Result<Vec<bool>> {
    if key.kind == Kind::Event {
        let events: Vec<_> = entries
            .iter()
            .map(|entry| {
                let Body::Event(body, event_type, scheduled_at) = &entry.body else {
                    unreachable!("event writer bucket")
                };
                Event {
                    id: entry.id,
                    event_type,
                    payload: body,
                    scheduled_at: *scheduled_at,
                }
            })
            .collect();
        return queue
            .publish_event_batch(key.lane, &events, key.ttl, true)
            .await?
            .mask();
    }
    let ids: Vec<_> = entries.iter().map(|entry| entry.id).collect();
    if key.kind == Kind::Text {
        let bodies: Vec<_> = entries.iter().map(|entry| entry.body.text()).collect();
        return queue
            .enqueue_text_mask(key.lane, &ids, &bodies, key.ttl)
            .await;
    }

    let (bodies, times): (Vec<_>, Vec<_>) = entries.iter().map(|entry| entry.body.binary()).unzip();
    match key.kind {
        Kind::One => {
            let dates = times
                .iter()
                .any(Option::is_some)
                .then_some(times.as_slice());
            queue
                .put_one_batch(key.lane, &ids, &bodies, dates, key.ttl)
                .await
        }
        Kind::Scheduled => {
            let first = times[0].expect("scheduled batch time");
            let positions = if times.iter().all(|time| *time == Some(first)) {
                queue
                    .scheduled_positions(key.lane, &ids, &bodies, first.into(), key.ttl)
                    .await?
            } else {
                let dates: Vec<_> = times.into_iter().flatten().collect();
                queue
                    .scheduled_positions(
                        key.lane,
                        &ids,
                        &bodies,
                        ScheduleTimes::PerEvent(&dates),
                        key.ttl,
                    )
                    .await?
            };
            position_mask(ids.len(), positions)
        }
        Kind::Buffered => position_mask(
            ids.len(),
            queue
                .buffered_positions(key.lane, &ids, &bodies, key.ttl)
                .await?,
        ),
        Kind::Event | Kind::Text => unreachable!("binary writer bucket"),
    }
}

fn position_mask(count: usize, positions: Vec<i32>) -> Result<Vec<bool>> {
    let mut flags = vec![false; count];
    for position in positions {
        let index = position
            .checked_sub(1)
            .ok_or(Error::Wire("invalid batch insert position"))? as usize;
        let slot = flags
            .get_mut(index)
            .ok_or(Error::Wire("invalid batch insert position"))?;
        if std::mem::replace(slot, true) {
            return Err(Error::Wire("duplicate batch insert position"));
        }
    }
    Ok(flags)
}
