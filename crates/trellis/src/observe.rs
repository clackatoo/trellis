//! Dynamic demand follows the exact inputs of each successful evaluation.
//! Invalidations are cheap, coalesced hints. Values are checked on demand.
use super::*;
type Dependencies = BTreeMap<Id, (Arc<Metadata>, Revision)>;
pub(super) type Tracking = Option<Dependencies>;
impl Metadata {
    pub(super) fn invalidate(&self) {
        if self.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            return;
        }
        let senders: Vec<_> = self.signals.lock().values().cloned().collect();
        for wake in senders {
            let _ = wake.try_send(());
        }
    }
}
struct Registration {
    _lease: Option<Lease>,
    key: Id,
    meta: Arc<Metadata>,
}
impl Drop for Registration {
    fn drop(&mut self) {
        let old = self.meta.signals.lock().remove(&self.key);
        self.meta.active.fetch_sub(1, Relaxed);
        drop(old);
    }
}
/// Shared registration path for thread-bound and cross-thread computations.
struct Signals {
    graph: Graph,
    id: Id,
    links: BTreeMap<Id, Registration>,
    wake: async_channel::Sender<()>,
    receiver: async_channel::Receiver<()>,
}
impl Signals {
    fn new(graph: &Graph) -> Self {
        let (wake, receiver) = async_channel::bounded(1);
        Self {
            graph: graph.clone(),
            id: graph.0.next.fetch_add(1, Relaxed),
            links: BTreeMap::new(),
            wake,
            receiver,
        }
    }
    fn track<T>(&mut self, compute: impl Fn(&mut Read<'_, '_>) -> T) -> T {
        loop {
            let mut started = false;
            let (value, deps) = self.graph.read(|r| {
                r.tracking = Some(BTreeMap::new());
                let v = compute(r);
                (v, r.tracking.take().unwrap())
            });
            for (&id, (meta, version)) in &deps {
                self.links.entry(id).or_insert_with(|| {
                    let lease = meta.demand.get().map(Demand::acquire);
                    started |= lease.is_some()
                        && meta.revision.load(std::sync::atomic::Ordering::SeqCst) != *version;
                    meta.signals.lock().insert(self.id, self.wake.clone());
                    meta.active
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Registration {
                        _lease: lease,
                        key: self.id,
                        meta: meta.clone(),
                    }
                });
                // Close the race between a validated read and installing a new
                // signal. A changed source schedules one more validation.
                if meta.revision.load(std::sync::atomic::Ordering::SeqCst) != *version {
                    let _ = self.wake.try_send(());
                }
            }
            // Starting demand may have synchronously replaced a completed
            // result. Re-read with its lease held before exposing a snapshot.
            if started {
                continue;
            }
            self.links.retain(|k, _| deps.contains_key(k));
            return value;
        }
    }
    fn dependencies(&self) -> Target {
        Target::Dependencies(self.links.keys().copied().collect())
    }
}
pub struct Observation<T> {
    signals: Signals,
    derived: Derived<T>,
    revision: Revision,
}
impl<T: Send + Sync + 'static> Derived<T> {
    pub fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as *const () as usize
    }
    pub fn subscribe(&self, graph: &Graph) -> (Snapshot<T>, Observation<T>) {
        let mut o = Observation {
            signals: Signals::new(graph),
            derived: self.clone(),
            revision: 0,
        };
        (o.refresh(), o)
    }
    pub fn map_always<U: Send + Sync + 'static>(
        &self,
        f: impl Fn(&T) -> U + Send + Sync + 'static,
    ) -> Derived<U> {
        self.map_by(f, |_, _| false)
    }
    pub fn evaluate(&self, r: &mut Read<'_, '_>) -> Snapshot<T> {
        (self.0)(r)
    }
}
impl<T: Send + Sync + 'static> Observation<T> {
    pub fn dependencies(&self) -> Target {
        self.signals.dependencies()
    }
    fn refresh(&mut self) -> Snapshot<T> {
        let value = self.signals.track(|r| self.derived.evaluate(r));
        self.revision = value.revision;
        value
    }
    fn check(&mut self) -> Option<Snapshot<T>> {
        let last = self.revision;
        let value = self.refresh();
        (value.revision != last).then_some(value)
    }
    pub fn poll(&mut self) -> Option<Snapshot<T>> {
        while self.signals.receiver.try_recv().is_ok() {
            if let Some(v) = self.check() {
                return Some(v);
            }
        }
        None
    }
    pub async fn changed(&mut self) -> Snapshot<T> {
        loop {
            self.signals.receiver.recv().await.expect("owned signal");
            if let Some(v) = self.check() {
                return v;
            }
        }
    }
    pub fn wait(&mut self) -> Snapshot<T> {
        loop {
            self.signals.receiver.recv_blocking().expect("owned signal");
            if let Some(v) = self.check() {
                return v;
            }
        }
    }
}

use std::rc::Rc;
/// A thread-bound projection may combine local values with shared derivations.
/// It only reevaluates on demand after invalidation. Inputs are discovered via
/// the explicit Read argument. The closure must be pure, like Graph::read.
pub struct LocalObservation<T, F> {
    signals: Signals,
    compute: F,
    current: Rc<T>,
}
impl Graph {
    pub fn observe_local<T: PartialEq, F: Fn(&mut Read<'_, '_>) -> T>(
        &self,
        compute: F,
    ) -> LocalObservation<T, F> {
        let mut signals = Signals::new(self);
        let current = Rc::new(signals.track(&compute));
        LocalObservation {
            signals,
            compute,
            current,
        }
    }
}
impl<T: PartialEq, F: Fn(&mut Read<'_, '_>) -> T> LocalObservation<T, F> {
    pub fn dependencies(&self) -> Target {
        self.signals.dependencies()
    }
    pub fn snapshot(&mut self) -> Rc<T> {
        self.poll().unwrap_or_else(|| self.current.clone())
    }
    fn check(&mut self) -> Option<Rc<T>> {
        let next = self.signals.track(&self.compute);
        if *self.current == next {
            return None;
        }
        self.current = Rc::new(next);
        Some(self.current.clone())
    }
    pub fn poll(&mut self) -> Option<Rc<T>> {
        while self.signals.receiver.try_recv().is_ok() {
            if let Some(value) = self.check() {
                return Some(value);
            }
        }
        None
    }
    pub async fn changed(&mut self) -> Rc<T> {
        loop {
            self.signals.receiver.recv().await.expect("owned signal");
            if let Some(value) = self.check() {
                return value;
            }
        }
    }
}
