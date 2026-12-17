use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

use crate::*;

pub(crate) struct Producers {
    pub(crate) connections: Vec<Arc<Connection>>,
    depth: usize,
    slots: Semaphore,
    routes: Mutex<Routes>,
}

struct Routes {
    busy: Vec<usize>,
    cursor: usize,
}

pub(crate) struct ProducerSlot<'a> {
    producers: &'a Producers,
    index: usize,
    _slot: SemaphorePermit<'a>,
}

impl Producers {
    pub(crate) fn new(connections: Vec<Arc<Connection>>, depth: usize) -> Self {
        let n = connections.len();
        Self {
            connections,
            depth,
            slots: Semaphore::new(n * depth),
            routes: Mutex::new(Routes {
                busy: vec![0; n],
                cursor: 0,
            }),
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.depth * self.connections.len()
    }

    pub(crate) async fn acquire(&self) -> Result<ProducerSlot<'_>> {
        let slot = self.slots.acquire().await.map_err(|_| Error::Closed)?;
        let mut routes = self.routes.lock().expect("producer routes poisoned");
        let n = routes.busy.len();
        let index = (0..n)
            .map(|offset| (routes.cursor + offset) % n)
            .find(|&index| routes.busy[index] < self.depth)
            .expect("each producer permit has capacity");
        routes.busy[index] += 1;
        routes.cursor = (index + 1) % n;
        Ok(ProducerSlot {
            producers: self,
            index,
            _slot: slot,
        })
    }
}

impl ProducerSlot<'_> {
    pub(crate) fn connection(&self) -> &Connection {
        &self.producers.connections[self.index]
    }
}

impl Drop for ProducerSlot<'_> {
    fn drop(&mut self) {
        let mut routes = self
            .producers
            .routes
            .lock()
            .expect("producer routes poisoned");
        routes.busy[self.index] -= 1;
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Publish(LaneId),
    Subscription(LaneId, String),
}

pub(crate) struct SingleCalls {
    limit: usize,
    gates: Mutex<HashMap<Key, std::sync::Weak<Semaphore>>>,
}

pub(crate) struct SingleSlot<'a> {
    calls: &'a SingleCalls,
    key: Key,
    gate: Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
}

impl SingleCalls {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            gates: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn acquire(&self, key: Key) -> Result<SingleSlot<'_>> {
        let gate = {
            let mut gates = self.gates.lock().expect("single-call gates poisoned");
            let entry = gates.entry(key.clone()).or_default();
            if let Some(gate) = entry.upgrade() {
                gate
            } else {
                let gate = Arc::new(Semaphore::new(self.limit));
                *entry = Arc::downgrade(&gate);
                gate
            }
        };
        let mut slot = SingleSlot {
            calls: self,
            key,
            gate,
            permit: None,
        };
        slot.permit = Some(
            slot.gate
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Error::Closed)?,
        );
        Ok(slot)
    }
}

impl Drop for SingleSlot<'_> {
    fn drop(&mut self) {
        drop(self.permit.take());
        let mut gates = self.calls.gates.lock().expect("single-call gates poisoned");
        if Arc::strong_count(&self.gate) == 1 {
            gates.remove(&self.key);
        }
    }
}
