use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::sync::Weak;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::required::RequiredKey;
use crate::wire::{FRAME_COUNT, Interval, MAX_BATCH_PAYLOAD};
use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct AutoBatchOptions {
    /// Item limit for one batch. At 64, compatible full shared frames can share a request.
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

    fn snapshot(self, event_type: Option<Arc<str>>) -> Body {
        match self {
            Self::Event(event) => Body::Event(
                Bytes::copy_from_slice(event.payload),
                event_type.expect("cached event type"),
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
    // Different sets never share a statement. A set hashes one precomputed
    // word, and no set hashes nothing.
    required: RequiredKey,
}

type BatchResult<T> = std::result::Result<T, Arc<Error>>;
type DrainResult = Option<BatchResult<()>>;

// Keep the common push inline to avoid an extra allocation per submission.
#[allow(clippy::large_enum_variant)]
enum Command {
    Push(Key, Pending),
    Flush(watch::Sender<DrainResult>, Weak<Writer>),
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
    flush: Option<watch::Receiver<DrainResult>>,
    recent_event_type: Option<Arc<str>>,
}

impl Budget {
    fn event_type(&mut self, name: &str) -> Arc<str> {
        if let Some(recent) = &self.recent_event_type
            && recent.as_ref() == name
        {
            return recent.clone();
        }
        let recent: Arc<str> = name.into();
        self.recent_event_type = Some(recent.clone());
        recent
    }
}

struct Permit {
    writer: Arc<Writer>,
    bytes: Option<usize>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(bytes) = self.bytes {
            let mut budget = self.writer.budget.lock().expect("writer budget poisoned");
            budget.count -= 1;
            budget.bytes -= bytes;
        }
    }
}

#[derive(Clone)]
pub(crate) struct Batcher(pub(crate) Arc<Writer>);

pub(crate) struct Writer {
    tx: mpsc::UnboundedSender<Command>,
    drained: watch::Receiver<DrainResult>,
    budget: Mutex<Budget>,
    options: AutoBatchOptions,
    payload_only: bool,
    scope: Weak<buffered::Scope>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            scope.unregister(self);
        }
    }
}

impl Batcher {
    pub(crate) fn start(queue: &Queue, options: AutoBatchOptions) -> Result<Self> {
        options.check()?;
        Self::new(queue, options, false)
    }

    pub(crate) fn buffered(queue: &Queue, options: AutoBatchOptions) -> Result<Self> {
        let batch = Self::new(queue, options, true)?;
        queue.scope.register(&batch)?;
        Ok(batch)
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
            budget: Mutex::new(Budget::default()),
            options,
            payload_only,
            scope: Arc::downgrade(&queue.scope),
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
            // This write belongs to the next flush boundary.
            budget.flush = None;
            let event_type = match &input {
                Input::Event(event) => Some(budget.event_type(event.event_type)),
                _ => None,
            };
            let route = match &input {
                Input::Event(event) if queue.compression == Compression::Shared => {
                    event_type.clone().map(|name| (name, event.scheduled_at))
                }
                _ => None,
            };
            let required = match &input {
                Input::Event(event) => RequiredKey(required::required(event).cloned()),
                _ => RequiredKey(None),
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
                required,
            };
            let body = input.snapshot(event_type);
            self.0.tx.send(Command::Push(
                key,
                Pending {
                    id,
                    body,
                    reply,
                    producers: queue.producers.clone(),
                    budget: Permit {
                        writer: self.0.clone(),
                        bytes: Some(bytes),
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
        let pending = {
            let mut budget = self.0.budget.lock().expect("writer budget poisoned");
            if budget.closed {
                None
            } else if let Some(pending) = &budget.flush {
                Some(pending.clone())
            } else {
                let (reply, result) = watch::channel(None);
                self.0
                    .tx
                    .send(Command::Flush(reply, Arc::downgrade(&self.0)))
                    .map_err(|_| Error::Closed)?;
                budget.flush = Some(result.clone());
                Some(result)
            }
        };
        if let Some(mut pending) = pending {
            return pending
                .wait_for(Option::is_some)
                .await
                .map_err(|_| Error::Closed)?
                .as_ref()
                .expect("flush complete")
                .clone()
                .map_err(Error::Batch);
        }
        self.wait_closed().await
    }

    pub(crate) async fn close(&self) -> Result<()> {
        {
            let mut budget = self.0.budget.lock().expect("writer budget poisoned");
            if !budget.closed {
                budget.closed = true;
                budget.flush = None;
                let _ = self.0.tx.send(Command::Close);
            }
        }
        let result = self.wait_closed().await;
        if let Some(scope) = self.0.scope.upgrade() {
            scope.unregister(&self.0);
        }
        result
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
const MAX_FRAME_REQUEST: usize = 8 * FRAME_COUNT;

enum Position {
    Waiting(Key),
    Sending,
}

type Outcomes = BatchResult<Vec<bool>>;

struct Completed {
    kind: Kind,
    entries: Vec<Pending>,
    result: Outcomes,
    fallback: Option<FrameFallback>,
}

struct FrameFallback {
    queue: Queue,
    key: Key,
    remaining: std::vec::IntoIter<Pending>,
}

impl FrameFallback {
    async fn next(mut self) -> Completed {
        let entries: Vec<_> = self.remaining.by_ref().take(FRAME_COUNT).collect();
        debug_assert_eq!(entries.len(), FRAME_COUNT);
        let result = send_checked(&self.queue, &self.key, &entries).await;
        Completed {
            kind: self.key.kind,
            entries,
            result,
            fallback: (self.remaining.len() != 0).then_some(self),
        }
    }
}

struct Driver {
    queue: Queue,
    options: AutoBatchOptions,
    buckets: HashMap<Key, Bucket>,
    sealed: Option<(Key, Bucket)>,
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
            sealed: None,
            pending: HashMap::new(),
            sending: FuturesUnordered::new(),
            first_error: None,
        }
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Command>) -> BatchResult<()> {
        let mut deadline = None;
        let mut commands = Vec::new();
        loop {
            tokio::select! {
                biased;
                Some(done) = self.sending.next() => self.complete(done),
                _ = async { tokio::time::sleep_until(deadline.expect("batch deadline")).await }, if deadline.is_some() => {
                    self.dispatch_all().await;
                    deadline = None;
                }
                count = rx.recv_many(&mut commands, MAX_FRAME_REQUEST) => {
                    if count == 0 {
                        self.drain().await;
                        return self.result();
                    }
                    for message in commands.drain(..) {
                        match message {
                            Command::Push(key, pending) => {
                                if deadline.is_some_and(|until| Instant::now() >= until) {
                                    self.dispatch_all().await;
                                    deadline = None;
                                }
                                let since = deadline.is_none().then(Instant::now);
                                self.push(key, pending).await;
                                if self.buckets.is_empty() {
                                    deadline = None;
                                } else if let Some(since) = since {
                                    deadline = Some(since + self.options.max_wait);
                                }
                            }
                            Command::Flush(reply, writer) => {
                                self.drain().await;
                                deadline = None;
                                complete_flush(reply, writer, self.result());
                            }
                            Command::Close => {
                                self.drain().await;
                                return self.result();
                            }
                        }
                    }
                    // Combine complete frames already received in this turn. A full
                    // batch can dispatch immediately without waiting for the timer.
                    self.dispatch_sealed().await;
                }
            }
        }
    }

    async fn push(&mut self, key: Key, pending: Pending) {
        let uuid_key = (key.kind.ledger(), pending.id);
        // A route change or replay can block on earlier SQL. Submit the sealed
        // frames first so an unrelated write cannot hold them back.
        if self.sealed.as_ref().is_some_and(|(route, _)| route != &key) {
            self.dispatch_sealed().await;
        }
        // Do not submit a duplicate until PostgreSQL has settled its prior publication.
        while let Some(position) = self.pending.get(&uuid_key) {
            if self.sealed.is_some() {
                self.dispatch_sealed().await;
                continue;
            }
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
        if bucket.entries.len() == FRAME_COUNT
            && self.options.max_items == FRAME_COUNT
            && key.kind == Kind::Event
            && key.mode == Compression::Shared
            && bucket.bytes < self.options.max_bytes
        {
            let full = self.buckets.remove(&key).expect("complete event frame");
            if let Some((key, bucket)) =
                stage_frame(&mut self.sealed, key, full, self.options.max_bytes)
            {
                let coalesced = bucket.entries.len() > FRAME_COUNT;
                self.dispatch(key, bucket, coalesced).await;
            }
        } else if bucket.entries.len() >= self.options.max_items
            || bucket.bytes >= self.options.max_bytes
        {
            self.flush_bucket(key).await;
        }
    }

    async fn flush_bucket(&mut self, key: Key) {
        self.dispatch_sealed().await;
        if let Some(bucket) = self.buckets.remove(&key) {
            self.dispatch(key, bucket, false).await;
        }
    }

    async fn dispatch_sealed(&mut self) {
        if let Some((key, bucket)) = self.sealed.take() {
            let coalesced = bucket.entries.len() > FRAME_COUNT;
            self.dispatch(key, bucket, coalesced).await;
        }
    }

    async fn dispatch_all(&mut self) {
        self.dispatch_sealed().await;
        let mut buckets = std::mem::take(&mut self.buckets);
        for (key, bucket) in buckets.drain() {
            self.dispatch(key, bucket, false).await;
        }
        self.buckets = buckets;
    }

    async fn dispatch(&mut self, key: Key, bucket: Bucket, coalesced: bool) {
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
        self.sending
            .push(publish(queue, key, bucket, coalesced).boxed());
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

    fn complete(&mut self, done: Completed) {
        for entry in &done.entries {
            self.pending.remove(&(done.kind.ledger(), entry.id));
        }
        if let Some(error) = confirm(done.entries, done.result) {
            self.first_error.get_or_insert(error);
        }
        // A fallback keeps its original dispatch slot, but each frame's UUIDs
        // and capacity are released as soon as that frame settles.
        if let Some(fallback) = done.fallback {
            self.sending.push(fallback.next().boxed());
        }
    }

    fn result(&mut self) -> BatchResult<()> {
        self.first_error.take().map_or(Ok(()), Err)
    }
}

fn complete_flush(
    reply: watch::Sender<DrainResult>,
    writer: Weak<Writer>,
    result: BatchResult<()>,
) {
    if let Some(writer) = writer.upgrade() {
        let mut budget = writer.budget.lock().expect("writer budget poisoned");
        // A later publication may already have installed a different boundary.
        if budget
            .flush
            .as_ref()
            .is_some_and(|current| current.same_channel(&reply.subscribe()))
        {
            budget.flush = None;
        }
    }
    reply.send_replace(Some(result));
}

fn stage_frame(
    sealed: &mut Option<(Key, Bucket)>,
    key: Key,
    mut frame: Bucket,
    max_bytes: usize,
) -> Option<(Key, Bucket)> {
    if let Some((route, bucket)) = sealed
        && route == &key
        && bucket.bytes + frame.bytes <= max_bytes
    {
        bucket.bytes += frame.bytes;
        bucket.entries.append(&mut frame.entries);
        if bucket.entries.len() == MAX_FRAME_REQUEST {
            return sealed.take();
        }
        return None;
    }
    sealed.replace((key, frame))
}

async fn publish(queue: Queue, key: Key, bucket: Bucket, coalesced: bool) -> Completed {
    let entries = bucket.entries;
    let result = if coalesced {
        match send_coalesced(&queue, &key, &entries).await {
            Ok(Some(flags)) => Ok(flags),
            Err(error) => Err(Arc::new(error)),
            Ok(None) => {
                // Retry the original frames when the combined write needs replay
                // checks or could not use shared storage.
                return FrameFallback {
                    queue,
                    key,
                    remaining: entries.into_iter(),
                }
                .next()
                .await;
            }
        }
    } else {
        send_checked(&queue, &key, &entries).await
    };
    Completed {
        kind: key.kind,
        entries,
        result,
        fallback: None,
    }
}

async fn send_coalesced(
    queue: &Queue,
    key: &Key,
    entries: &[Pending],
) -> Result<Option<Vec<bool>>> {
    let events = events(entries, key.required.0.as_ref());
    let ids: Vec<_> = entries.iter().map(|entry| entry.id).collect();
    let ttl = key.ttl.map(Interval::positive).transpose()?;
    queue
        .publish_shared_frames(key.lane, &events, &ids, &ttl, key.required.0.as_ref())
        .await?
        .map(Publication::mask)
        .transpose()
}

async fn send_checked(queue: &Queue, key: &Key, entries: &[Pending]) -> Outcomes {
    let flags = send(queue, key, entries).await.map_err(Arc::new)?;
    if flags.len() == entries.len() {
        Ok(flags)
    } else {
        Err(Arc::new(Error::Wire("invalid batch result length")))
    }
}

fn confirm(mut entries: Vec<Pending>, result: Outcomes) -> Option<Arc<Error>> {
    // Release capacity for the whole completed write before waking callers.
    let writer = entries[0].budget.writer.clone();
    let bytes: usize = entries
        .iter_mut()
        .filter_map(|entry| entry.budget.bytes.take())
        .sum();
    {
        let mut budget = writer.budget.lock().expect("writer budget poisoned");
        budget.count -= entries.len();
        budget.bytes -= bytes;
    }
    for (i, Pending { reply, .. }) in entries.into_iter().enumerate() {
        let flag = result.as_ref().map(|flags| flags[i]).map_err(Arc::clone);
        let _ = reply.send(flag);
    }
    result.err()
}

fn events<'a>(entries: &'a [Pending], required: Option<&'a RequiredConsumers>) -> Vec<Event<'a>> {
    entries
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
                required,
            }
        })
        .collect()
}

async fn send(queue: &Queue, key: &Key, entries: &[Pending]) -> Result<Vec<bool>> {
    if key.kind == Kind::Event {
        return queue
            .publish_event_batch(
                key.lane,
                &events(entries, key.required.0.as_ref()),
                key.ttl,
                true,
            )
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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_writer() -> (Batcher, mpsc::UnboundedReceiver<Command>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let (_, drained) = watch::channel(None);
        let writer = Batcher(Arc::new(Writer {
            tx,
            drained,
            budget: Mutex::new(Budget::default()),
            options: AutoBatchOptions::default(),
            payload_only: false,
            scope: std::sync::Weak::new(),
        }));
        (writer, rx)
    }

    fn key(lane: LaneId) -> Key {
        Key {
            kind: Kind::Event,
            lane,
            ttl: None,
            mode: Compression::Shared,
            codec: CompressionOptions::default(),
            pipeline: 0,
            route: Some(("notice".into(), None)),
            required: RequiredKey(None),
        }
    }

    fn reserve(
        writer: &Arc<Writer>,
        count: usize,
        bytes: usize,
    ) -> (Bucket, Vec<oneshot::Receiver<BatchResult<bool>>>) {
        {
            let mut budget = writer.budget.lock().unwrap();
            budget.count += count;
            budget.bytes += bytes * count;
        }
        let (entries, replies) = (0..count)
            .map(|_| {
                let (reply, result) = oneshot::channel();
                (
                    Pending {
                        id: Uuid::new_v4(),
                        body: Body::Event(Bytes::new(), "notice".into(), None),
                        reply,
                        producers: None,
                        budget: Permit {
                            writer: writer.clone(),
                            bytes: Some(bytes),
                        },
                    },
                    result,
                )
            })
            .unzip();
        (
            Bucket {
                entries,
                bytes: bytes * count,
            },
            replies,
        )
    }

    #[test]
    fn required_sets_split_batches_by_value() {
        let audit = RequiredConsumers::new(["audit"]).unwrap();
        let same = Key {
            required: RequiredKey(Some(RequiredConsumers::new(["audit", "audit"]).unwrap())),
            ..key(1)
        };
        let named = Key {
            required: RequiredKey(Some(audit)),
            ..key(1)
        };
        let state = std::hash::RandomState::new();
        assert!(named == same);
        assert_eq!(
            std::hash::BuildHasher::hash_one(&state, &named),
            std::hash::BuildHasher::hash_one(&state, &same)
        );
        assert!(named != key(1));
        let other = Key {
            required: RequiredKey(Some(RequiredConsumers::new(["billing"]).unwrap())),
            ..key(1)
        };
        assert!(named != other);

        // A complete frame for another set never joins the sealed request.
        let (Batcher(budget), _) = test_writer();
        let mut sealed = None;
        let limit = MAX_FRAME_REQUEST * 8;
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        assert!(stage_frame(&mut sealed, key(1), frame, limit).is_none());
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        let (route, request) = stage_frame(&mut sealed, named.clone(), frame, limit).unwrap();
        assert!(route.required.0.is_none());
        assert_eq!(request.entries.len(), FRAME_COUNT);
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        assert!(stage_frame(&mut sealed, same, frame, limit).is_none());
        assert_eq!(sealed.unwrap().1.entries.len(), 2 * FRAME_COUNT);
    }

    #[test]
    fn frame_requests_stop_at_eight_frames() {
        let (Batcher(budget), _) = test_writer();
        let mut sealed = None;
        let limit = MAX_FRAME_REQUEST * 8;
        for _ in 0..7 {
            let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
            assert!(stage_frame(&mut sealed, key(1), frame, limit).is_none());
        }
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        let (route, request) = stage_frame(&mut sealed, key(1), frame, limit).unwrap();
        assert_eq!(route.lane, 1);
        assert_eq!(request.entries.len(), MAX_FRAME_REQUEST);
        assert_eq!(request.bytes, limit);
        assert!(sealed.is_none());
    }

    #[test]
    fn route_changes_keep_the_original_order() {
        let (Batcher(budget), _) = test_writer();
        let mut sealed = None;
        let limit = MAX_FRAME_REQUEST * 8;
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        assert!(stage_frame(&mut sealed, key(1), frame, limit).is_none());
        for lane in 2..=3 {
            let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
            let (route, request) = stage_frame(&mut sealed, key(lane), frame, limit).unwrap();
            assert_eq!(route.lane, lane - 1);
            assert_eq!(request.entries.len(), FRAME_COUNT);
        }
        assert_eq!(sealed.unwrap().0.lane, 3);
    }

    #[test]
    fn frame_request_preserves_the_next_frame_at_the_byte_bound() {
        let (Batcher(budget), _) = test_writer();
        let mut sealed = None;
        let limit = FRAME_COUNT * 16;
        for _ in 0..2 {
            let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
            assert!(stage_frame(&mut sealed, key(1), frame, limit).is_none());
        }
        let (frame, _) = reserve(&budget, FRAME_COUNT, 8);
        let (_, request) = stage_frame(&mut sealed, key(1), frame, limit).unwrap();
        assert_eq!(request.entries.len(), 2 * FRAME_COUNT);
        assert_eq!(request.bytes, limit);
        assert_eq!(sealed.unwrap().1.entries.len(), FRAME_COUNT);
    }

    #[test]
    fn a_settled_frame_replies_and_releases_capacity_while_another_waits() {
        let (Batcher(budget), _) = test_writer();
        let (first, first_replies) = reserve(&budget, FRAME_COUNT, 32);
        let (second, mut second_replies) = reserve(&budget, FRAME_COUNT, 32);
        let flags: Vec<_> = (0..FRAME_COUNT).map(|i| i % 2 == 0).collect();
        assert!(confirm(first.entries, Ok(flags)).is_none());
        for (index, mut reply) in first_replies.into_iter().enumerate() {
            assert_eq!(reply.try_recv().unwrap().unwrap(), index % 2 == 0);
        }
        assert!(matches!(
            second_replies[0].try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        {
            let budget = budget.budget.lock().unwrap();
            assert_eq!(
                (budget.count, budget.bytes),
                (FRAME_COUNT, FRAME_COUNT * 32)
            );
        }
        let error = Arc::new(Error::InvalidInput("publication failed"));
        assert!(Arc::ptr_eq(
            &confirm(second.entries, Err(error.clone())).unwrap(),
            &error
        ));
        for mut reply in second_replies {
            assert!(Arc::ptr_eq(&reply.try_recv().unwrap().unwrap_err(), &error));
        }
        let budget = budget.budget.lock().unwrap();
        assert_eq!((budget.count, budget.bytes), (0, 0));
    }

    #[tokio::test]
    async fn cancelled_flushes_share_one_boundary_and_live_waiters_receive_its_error() {
        let (writer, mut rx) = test_writer();
        for _ in 0..10_000 {
            let mut flush = std::pin::pin!(writer.flush());
            assert!(futures_util::poll!(&mut flush).is_pending());
        }
        let mut first = std::pin::pin!(writer.flush());
        let mut second = std::pin::pin!(writer.flush());
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert_eq!(rx.len(), 1);

        let Some(Command::Flush(reply, owner)) = rx.recv().await else {
            panic!("expected flush");
        };
        let error = Arc::new(Error::InvalidInput("publication failed"));
        complete_flush(reply, owner, Err(error.clone()));
        for result in [first.await, second.await] {
            assert!(matches!(result, Err(Error::Batch(actual)) if Arc::ptr_eq(&actual, &error)));
        }
        assert!(writer.0.budget.lock().unwrap().flush.is_none());

        let mut later = std::pin::pin!(writer.flush());
        assert!(futures_util::poll!(&mut later).is_pending());
        let Some(Command::Flush(reply, owner)) = rx.recv().await else {
            panic!("expected fresh flush");
        };
        complete_flush(reply, owner, Ok(()));
        assert!(later.await.is_ok());
    }
}
