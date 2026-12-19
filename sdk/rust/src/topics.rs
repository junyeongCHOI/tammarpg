use std::cell::RefCell;
use std::sync::atomic::AtomicU64;
use std::sync::{PoisonError, RwLock};

use crate::wire::Interval;
use crate::*;

// A topic's lane never changes, so the cache only needs a size bound. 65536
// hash buckets hold 57344 entries; one more entry would double the table.
const CACHE_LIMIT: usize = 57344;
// Recently used topics per thread, across every queue on that thread: two
// ways in each of 64 sets, so three hot paths must share a set to evict.
const RECENT_SETS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicLane {
    pub lane: LaneId,
    pub path: String,
}

#[derive(Clone, Copy, Debug)]
pub struct TopicPage<'a> {
    /// Exclusive lower bound, a path returned by a previous page.
    pub after: Option<&'a str>,
    /// 1..=10000 topics.
    pub limit: i32,
}

impl Default for TopicPage<'_> {
    fn default() -> Self {
        Self {
            after: None,
            limit: 1000,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DropEventsOptions<'a> {
    /// One consumer group, or None for every group.
    pub group: Option<&'a str>,
    /// Event types in filter syntax: exact, `prefix.*` or `*`. None for all types.
    pub types: Option<&'a [&'a str]>,
    /// Rows changed per statement, 1..=50000.
    pub batch_size: i32,
}

impl Default for DropEventsOptions<'_> {
    fn default() -> Self {
        Self {
            group: None,
            types: None,
            batch_size: 5000,
        }
    }
}

/// Topic paths resolve once per queue and its clones.
pub(crate) struct Topics {
    // Never reused, so a thread's recent slot cannot match a dropped cache.
    id: u64,
    lanes: RwLock<HashMap<Box<str>, LaneId>>,
    // Concurrent misses for one path wait on a single query.
    loading: Mutex<HashMap<Box<str>, Arc<OnceCell<LaneId>>>>,
}

impl Default for Topics {
    fn default() -> Self {
        static IDS: AtomicU64 = AtomicU64::new(1);
        Self {
            id: IDS.fetch_add(1, Ordering::Relaxed),
            lanes: RwLock::default(),
            loading: Mutex::default(),
        }
    }
}

struct Recent {
    cache: u64,
    lane: LaneId,
    path: Option<Box<str>>,
}

thread_local! {
    // A lookup in the shared map writes its lock word, and under load that
    // cache line bounces between cores. A hit here writes nothing shared.
    // Allocated on a thread's first topic.
    static RECENT_TOPICS: RefCell<Vec<Recent>> = const { RefCell::new(Vec::new()) };
}

// Collisions only evict, so an unkeyed hash is enough here.
fn recent_set(cache: u64, path: &str) -> usize {
    let mut hash = cache;
    for chunk in path.as_bytes().chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        hash = (hash.rotate_left(5) ^ u64::from_le_bytes(word)).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
    (hash >> (64 - RECENT_SETS.trailing_zeros())) as usize
}

impl Topics {
    fn recent(&self, set: usize, path: &str) -> Option<LaneId> {
        RECENT_TOPICS
            .try_with(|recent| {
                let recent = recent.try_borrow().ok()?;
                recent
                    .get(2 * set..2 * set + 2)?
                    .iter()
                    .find(|entry| entry.cache == self.id && entry.path.as_deref() == Some(path))
                    .map(|entry| entry.lane)
            })
            .ok()
            .flatten()
    }

    fn remember(&self, set: usize, path: &str, lane: LaneId) {
        let _ = RECENT_TOPICS.try_with(|recent| {
            let Ok(mut recent) = recent.try_borrow_mut() else {
                return;
            };
            if recent.is_empty() {
                recent.resize_with(2 * RECENT_SETS, || Recent {
                    cache: 0,
                    lane: 0,
                    path: None,
                });
            }
            // The newer way survives; the older one makes room.
            recent.swap(2 * set, 2 * set + 1);
            recent[2 * set] = Recent {
                cache: self.id,
                lane,
                path: Some(path.into()),
            };
        });
    }

    // Every update is a single insert or clear, so a poisoned map is intact.
    fn cached(&self, path: &str) -> Option<LaneId> {
        self.lanes
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)
            .copied()
    }

    // A failed or cancelled query is not shared: the next waiting caller runs
    // its own, one at a time, so a transient error costs one more query.
    async fn lane(&self, queue: &Queue, path: &str) -> Result<LaneId> {
        let set = recent_set(self.id, path);
        if let Some(lane) = self.recent(set, path) {
            return Ok(lane);
        }
        if let Some(lane) = self.cached(path) {
            self.remember(set, path, lane);
            return Ok(lane);
        }
        check_topic_path(path, false)?;
        let load = {
            let mut loading = self.loading.lock().unwrap_or_else(PoisonError::into_inner);
            // A load may have finished since the first probe.
            if let Some(lane) = self.cached(path) {
                drop(loading);
                self.remember(set, path, lane);
                return Ok(lane);
            }
            let cell = match loading.get(path) {
                Some(cell) => cell.clone(),
                None => {
                    let cell = Arc::new(OnceCell::new());
                    loading.insert(path.into(), cell.clone());
                    cell
                }
            };
            Load {
                topics: self,
                path,
                cell: Some(cell),
            }
        };
        let lane = *load
            .cell
            .as_ref()
            .expect("topic load")
            .get_or_try_init(|| async {
                queue
                    .scalar::<i64>("SELECT tammarpg.ensure_topic($1)", &[&path])
                    .await
            })
            .await?;
        {
            // Callers that shared the load find the lane already stored.
            let mut lanes = self.lanes.write().unwrap_or_else(PoisonError::into_inner);
            if !lanes.contains_key(path) {
                if lanes.len() >= CACHE_LIMIT {
                    lanes.clear();
                }
                lanes.insert(path.into(), lane);
            }
        }
        drop(load);
        self.remember(set, path, lane);
        Ok(lane)
    }
}

// Removes the shared load once its lane is cached, or once no caller still
// waits on a failed or cancelled load. Every clone and release of the cell
// happens under the loading lock, so the reference count is exact there.
struct Load<'a> {
    topics: &'a Topics,
    path: &'a str,
    cell: Option<Arc<OnceCell<LaneId>>>,
}

impl Drop for Load<'_> {
    fn drop(&mut self) {
        let mut loading = self
            .topics
            .loading
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let cell = self.cell.take().expect("topic load");
        if loading
            .get(self.path)
            .is_some_and(|current| Arc::ptr_eq(current, &cell))
            && (cell.initialized() || Arc::strong_count(&cell) == 2)
        {
            loading.remove(self.path);
        }
        drop(cell);
    }
}

/// A topic path is ':'-separated nonempty segments without '*', spaces or
/// controls, 1..=1024 UTF-8 bytes. A root prefix may also be ''.
pub(crate) fn check_topic_path(path: &str, root: bool) -> Result<()> {
    if root && path.is_empty() {
        return Ok(());
    }
    // The same character set as the SQL check under the C collation, where
    // [:cntrl:] also covers C1 controls (U+0080..U+009F).
    if path.len() > 1024
        || path.split(':').any(|segment| {
            segment.is_empty()
                || segment
                    .chars()
                    .any(|c| c <= ' ' || c.is_control() || c == '*')
        })
    {
        return Err(Error::InvalidInput(
            "expected a topic path of nonempty \":\"-separated segments without \"*\", spaces or controls",
        ));
    }
    Ok(())
}

fn check_patterns(patterns: &[&str]) -> Result<()> {
    if !(1..=64).contains(&patterns.len()) {
        return Err(Error::InvalidInput("expected 1..=64 topic patterns"));
    }
    if patterns
        .iter()
        .any(|p| p.is_empty() || p.len() > 1024 || p.chars().any(char::is_control))
    {
        return Err(Error::InvalidInput(
            "expected a topic pattern of 1..=1024 UTF-8 bytes without controls",
        ));
    }
    Ok(())
}

fn check_filters(filters: &[&str]) -> Result<()> {
    if filters.len() > 256 {
        return Err(Error::InvalidInput("expected 0..=256 event filters"));
    }
    for filter in filters {
        if *filter != "*" {
            if filter.len() > 128 {
                return Err(Error::InvalidInput("invalid event filter"));
            }
            check_event_type(filter.strip_suffix(".*").unwrap_or(filter))?;
        }
    }
    Ok(())
}

fn check_weight(weight: i32) -> Result<()> {
    if !(1..=1000).contains(&weight) {
        return Err(Error::InvalidInput("expected a weight of 1..=1000"));
    }
    Ok(())
}

fn check_drop(options: &DropEventsOptions<'_>) -> Result<()> {
    if let Some(group) = options.group {
        check_name(group, 128)?;
    }
    if let Some(types) = options.types {
        check_filters(types)?;
    }
    check_limit(options.batch_size, 50_000)
}

impl Queue {
    /// The lane of a ':'-separated topic path, created on first use with every
    /// matching subscription and inherited rule. Cached by this queue and its
    /// clones, and concurrent first uses of one path share a single query.
    pub async fn topic(&self, path: &str) -> Result<LaneId> {
        self.topics.lane(self, path).await
    }

    /// Topics at or below a prefix ('' for all), in path order. Pass the last
    /// path as `page.after` for the next page.
    pub async fn topic_lanes(&self, prefix: &str, page: TopicPage<'_>) -> Result<Vec<TopicLane>> {
        check_topic_path(prefix, true)?;
        if let Some(after) = page.after {
            check_topic_path(after, false)?;
        }
        check_limit(page.limit, 10_000)?;
        self.rows(
            "SELECT lane_id,path FROM tammarpg.topic_lanes($1,$2,$3)",
            &[&prefix, &page.after, &page.limit],
        )
        .await?
        .iter()
        .map(|row| {
            Ok(TopicLane {
                lane: row.try_get(0)?,
                path: row.try_get(1)?,
            })
        })
        .collect()
    }

    /// Subscribes one consumer name to every topic its patterns match, now and
    /// later. In a glob '*' is one segment, '**' any number, and '*' inside a
    /// segment matches within it. A pattern starting with '~' is a regex.
    /// Returns the number of existing topics it subscribed.
    pub async fn create_subscription(
        &self,
        group: &str,
        patterns: &[&str],
        options: ConsumerGroupOptions<'_>,
    ) -> Result<i32> {
        check_name(group, 128)?;
        check_patterns(patterns)?;
        let ack = Interval::positive(options.ack_timeout)?;
        let retry = Interval::new(options.retry_delay)?;
        let retry_max = Interval::new(options.retry_max)?;
        let window = Interval::seconds(options.window_seconds)?;
        self.scalar(
            "SELECT tammarpg.create_subscription($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            &[
                &group,
                &patterns,
                &options.filters,
                &ack,
                &options.max_retries,
                &retry,
                &retry_max,
                &options.required,
                &options.capacity,
                &window,
            ],
        )
        .await
    }

    /// Stops matching new topics. Existing consumer groups stay.
    pub async fn drop_subscription(&self, group: &str) -> Result<bool> {
        check_name(group, 128)?;
        self.scalar("SELECT tammarpg.drop_subscription($1)", &[&group])
            .await
    }

    /// Claims per window across every topic and consumer at or below the
    /// prefix. Nested limits all apply. A quantum of 1..=65536 spreads the
    /// counter over prepaid shards.
    pub async fn set_topic_limit(
        &self,
        prefix: &str,
        capacity: i64,
        window_seconds: i32,
        quantum: Option<i32>,
    ) -> Result<()> {
        check_topic_path(prefix, true)?;
        if !(1..i64::MAX).contains(&capacity) {
            return Err(Error::InvalidInput(
                "expected a capacity of 1..=9223372036854775806",
            ));
        }
        if quantum.is_some_and(|quantum| !(1..=65536).contains(&quantum)) {
            return Err(Error::InvalidInput(
                "expected a quantum of 1..=65536 or None",
            ));
        }
        let window = Interval::seconds(window_seconds)?;
        self.row(
            "SELECT tammarpg.set_topic_limit($1,$2,$3,$4)",
            &[&prefix, &capacity, &window, &quantum],
        )
        .await?;
        Ok(())
    }

    pub async fn clear_topic_limit(&self, prefix: &str) -> Result<()> {
        check_topic_path(prefix, true)?;
        self.row("SELECT tammarpg.clear_topic_limit($1)", &[&prefix])
            .await?;
        Ok(())
    }

    /// Holds one consumer, or all of them, at or below the prefix, including
    /// later topics. Publishing continues.
    pub async fn pause_topic(&self, prefix: &str, group: Option<&str>) -> Result<()> {
        check_topic_path(prefix, true)?;
        if let Some(group) = group {
            check_name(group, 128)?;
        }
        self.row("SELECT tammarpg.pause_topic($1,$2)", &[&prefix, &group])
            .await?;
        Ok(())
    }

    /// Removes a hold set on this exact prefix. Holds set elsewhere still apply.
    pub async fn resume_topic(&self, prefix: &str, group: Option<&str>) -> Result<()> {
        check_topic_path(prefix, true)?;
        if let Some(group) = group {
            check_name(group, 128)?;
        }
        self.row("SELECT tammarpg.resume_topic($1,$2)", &[&prefix, &group])
            .await?;
        Ok(())
    }

    /// Batches per worker turn relative to other ready lanes. The nearest
    /// weighted prefix wins. None clears this prefix's weight.
    pub async fn set_topic_weight(&self, prefix: &str, weight: Option<i32>) -> Result<()> {
        check_topic_path(prefix, true)?;
        if let Some(weight) = weight {
            check_weight(weight)?;
        }
        self.row(
            "SELECT tammarpg.set_topic_weight($1,$2)",
            &[&prefix, &weight],
        )
        .await?;
        Ok(())
    }

    pub async fn set_lane_weight(&self, lane: LaneId, weight: i32) -> Result<()> {
        check_weight(weight)?;
        self.row("SELECT tammarpg.set_lane_weight($1,$2)", &[&lane, &weight])
            .await?;
        Ok(())
    }

    /// Discards queued and dead-lettered events, never ones a worker holds.
    /// Returns the number dropped. Each statement commits on its own, so a
    /// cancelled call keeps what it already dropped.
    pub async fn drop_events(&self, lane: LaneId, options: DropEventsOptions<'_>) -> Result<i64> {
        check_drop(&options)?;
        let mut total = 0;
        // A short statement means every group was scanned to the end.
        loop {
            let dropped: i32 = self
                .scalar(
                    "SELECT tammarpg.drop_events($1,$2,$3,$4)",
                    &[&lane, &options.group, &options.types, &options.batch_size],
                )
                .await?;
            total += i64::from(dropped);
            if dropped < options.batch_size {
                return Ok(total);
            }
        }
    }

    /// `drop_events` for every topic at or below the prefix ('' for all).
    pub async fn drop_topic_events(
        &self,
        prefix: &str,
        options: DropEventsOptions<'_>,
    ) -> Result<i64> {
        check_topic_path(prefix, true)?;
        check_drop(&options)?;
        let (mut total, mut after) = (0, 0i64);
        loop {
            let row = self
                .row(
                    "SELECT dropped,next_group FROM tammarpg.drop_topic_events($1,$2,$3,$4,$5)",
                    &[
                        &prefix,
                        &options.group,
                        &options.types,
                        &options.batch_size,
                        &after,
                    ],
                )
                .await?;
            total += i64::from(row.try_get::<_, i32>(0)?);
            match row.try_get(1)? {
                Some(next) => after = next,
                None => return Ok(total),
            }
        }
    }

    /// Removes a consumer group and everything still queued for it, in bounded
    /// statements. `batch_size` defaults to 5000. The first statement pauses
    /// the group and clears its filters, so a cancelled call leaves it that
    /// way until it is called again.
    pub async fn drop_consumer_group(
        &self,
        lane: LaneId,
        group: &str,
        batch_size: Option<i32>,
    ) -> Result<()> {
        check_name(group, 128)?;
        let size = batch_size.unwrap_or(5000);
        check_limit(size, 50_000)?;
        while !self
            .scalar::<bool>(
                "SELECT tammarpg.drop_consumer_group($1,$2,$3)",
                &[&lane, &group, &size],
            )
            .await?
        {}
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_paths_match_the_sql_character_set() {
        // U+00A0 is not a space under the C collation; U+0085 is a C1 control.
        for ok in ["a", "a:b:c", "orders:한국:paid", "x.y-z_1", "a\u{a0}b"] {
            assert!(check_topic_path(ok, false).is_ok(), "{ok:?}");
        }
        let long = "x".repeat(1025);
        for bad in [
            "", ":a", "a:", "a::b", "a b", "a*", "a\tb", "a\u{7f}", "a\u{85}b", "a\u{9f}", &long,
        ] {
            assert!(check_topic_path(bad, false).is_err(), "{bad:?}");
        }
        assert!(check_topic_path(&"x".repeat(1024), false).is_ok());
        assert!(check_topic_path("", true).is_ok());
        assert!(check_topic_path(":", true).is_err());
    }

    #[test]
    fn patterns_filters_and_weights_are_checked() {
        assert!(check_patterns(&["a:**", "~^a"]).is_ok());
        assert!(check_patterns(&[]).is_err());
        assert!(check_patterns(&["a\nb"]).is_err());
        assert!(check_patterns(&[""]).is_err());
        assert!(check_patterns(&["p"; 65]).is_err());
        assert!(check_filters(&["*", "job.*", "job.a"]).is_ok());
        assert!(check_filters(&["job.**"]).is_err());
        assert!(check_filters(&["job a"]).is_err());
        assert!(check_weight(0).is_err() && check_weight(1001).is_err());
        assert!(check_weight(1).is_ok() && check_weight(1000).is_ok());
        assert!(
            check_drop(&DropEventsOptions {
                batch_size: 50_001,
                ..Default::default()
            })
            .is_err()
        );
    }

    #[test]
    fn loads_leave_the_map_once_cached_or_abandoned() {
        let topics = Topics::default();
        let start = || {
            let cell = topics
                .loading
                .lock()
                .unwrap()
                .entry("a".into())
                .or_default()
                .clone();
            Load {
                topics: &topics,
                path: "a",
                cell: Some(cell),
            }
        };
        let loading = || topics.loading.lock().unwrap().contains_key("a");
        let (first, second) = (start(), start());
        drop(first);
        assert!(loading(), "another caller still waits");
        drop(second);
        assert!(!loading(), "an abandoned load is removed");
        let (done, other) = (start(), start());
        done.cell.as_ref().unwrap().set(5).unwrap();
        drop(done);
        assert!(!loading(), "a finished load is removed");
        drop(other);
        assert!(!loading());
    }

    #[test]
    fn recent_topics_belong_to_one_cache_and_thread() {
        let (a, b) = (Topics::default(), Topics::default());
        let set = recent_set(a.id, "x:y");
        assert_eq!(a.recent(set, "x:y"), None);
        a.remember(set, "x:y", 7);
        assert_eq!(a.recent(set, "x:y"), Some(7));
        assert_eq!(a.recent(set, "x:z"), None);
        // Another cache never matches, even in the same set.
        assert_eq!(b.recent(set, "x:y"), None);
        b.remember(set, "x:y", 8);
        assert_eq!(a.recent(set, "x:y"), Some(7));
        assert_eq!(b.recent(set, "x:y"), Some(8));
        // A third entry in the set evicts the older of the two.
        a.remember(set, "x:w", 9);
        assert_eq!(a.recent(set, "x:y"), None);
        assert_eq!(b.recent(set, "x:y"), Some(8));
        assert_eq!(a.recent(set, "x:w"), Some(9));
        std::thread::scope(|scope| {
            scope.spawn(|| assert_eq!(b.recent(set, "x:y"), None));
        });
        assert!(recent_set(u64::MAX, &"p".repeat(1024)) < RECENT_SETS);
    }

    #[allow(dead_code)]
    fn topic_futures_are_send(queue: &Queue) {
        fn send<T: Send>(_: T) {}
        send(queue.topic("a"));
        send(queue.drop_topic_events("", DropEventsOptions::default()));
    }
}
