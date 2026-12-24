#![doc = include_str!("../README.md")]
//! Explicit, demand-driven publication. The writer belongs to the domain owner.
//! A graph is a consistency boundary. No ambient graph, runtime or worker threads.
#![forbid(unsafe_code)]
use parking_lot::{Mutex, RwLock};
use std::{
    any::Any,
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
};

pub type Revision = u64;
pub type Id = u64;
mod demand;
pub use demand::{Demand, Lease};
mod dependency;
pub use dependency::*;
mod history;
mod inspection;
pub use inspection::*;
mod incremental;
mod observe;
pub use incremental::*;
pub use observe::{LocalObservation, Observation};
const GROUPS: usize = 64;

#[derive(Clone)]
pub struct Graph(Arc<Inner>);
struct Inner {
    groups: [RwLock<()>; GROUPS],
    bytes: AtomicUsize,
    budget: AtomicUsize,
    revision: AtomicU64,
    next: AtomicU64,
    nodes: Mutex<BTreeMap<Id, Weak<Metadata>>>,
    listeners: Mutex<BTreeMap<Id, async_channel::Sender<()>>>,
    monitors: AtomicUsize,
    verify: AtomicU64,
    failures: Mutex<VecDeque<Mismatch>>,
    trace_limit: AtomicUsize,
    trace: Mutex<VecDeque<Trace>>,
    target: RwLock<Target>,
    locations: std::sync::atomic::AtomicBool,
}
#[derive(Debug, Clone, Copy)]
pub struct Trace {
    pub span: Option<(Revision, Timing)>,
    pub node: Id,
    pub revision: Revision,
    pub observers: usize,
}
struct Metadata {
    demand: std::sync::OnceLock<Demand>,
    location: Option<&'static std::panic::Location<'static>>,
    id: Id,
    name: Arc<str>,
    revision: AtomicU64,
    observers: AtomicUsize,
    bytes: AtomicUsize,
    active: AtomicUsize,
    signals: Mutex<BTreeMap<Id, async_channel::Sender<()>>>,
    history: std::sync::OnceLock<Weak<dyn history::History>>,
    retained: AtomicUsize,
    resets: AtomicU64,
    samples: AtomicU64,
}
#[derive(Debug, Clone)]
pub struct Inspection {
    pub location: Option<&'static std::panic::Location<'static>>,
    pub id: Id,
    pub name: Arc<str>,
    pub revision: Revision,
    pub observers: usize,
    pub history_bytes: usize,
    pub retained: usize,
    pub resets: u64,
}
impl Default for Graph {
    fn default() -> Self {
        Self(Arc::new(Inner {
            bytes: 0.into(),
            budget: (16 * 1024 * 1024).into(),
            groups: std::array::from_fn(|_| RwLock::new(())),
            revision: 0.into(),
            next: 1.into(),
            listeners: Mutex::default(),
            monitors: 0.into(),
            nodes: Mutex::default(),
            verify: 0.into(),
            failures: Mutex::default(),
            trace_limit: 0.into(),
            trace: Mutex::default(),
            target: Default::default(),
            locations: false.into(),
        }))
    }
}
impl Graph {
    pub fn new() -> Self {
        Self::default()
    }
    #[track_caller]
    pub fn value<T>(&self, name: impl Into<Arc<str>>, value: T) -> Writer<T> {
        self.create(name, value, 0, |_| 0)
    }
    /// The history ceiling counts deltas. Zero keeps only the latest root.
    #[track_caller]
    fn create<T, D>(
        &self,
        name: impl Into<Arc<str>>,
        value: T,
        limit: usize,
        cost: fn(&D) -> usize,
    ) -> Writer<T, D> {
        let meta = self.metadata(name.into());
        Writer(Live(Arc::new(Node {
            graph: self.clone(),
            meta,
            limit,
            cost,
            state: Mutex::new(State {
                value: Arc::new(value),
                revision: 0,
                history: VecDeque::new(),
                watchers: BTreeMap::new(),
                next: 0,
                floor: 0,
            }),
        })))
    }
    #[track_caller]
    fn metadata(&self, name: Arc<str>) -> Arc<Metadata> {
        let id = self.0.next.fetch_add(1, Relaxed);
        let location = self
            .0
            .locations
            .load(Relaxed)
            .then_some(std::panic::Location::caller());
        let meta = Arc::new(Metadata {
            demand: Default::default(),
            id,
            name,
            location,
            bytes: 0.into(),
            history: Default::default(),
            active: 0.into(),
            signals: Mutex::default(),
            revision: 0.into(),
            observers: 0.into(),
            retained: 0.into(),
            resets: 0.into(),
            samples: 0.into(),
        });
        self.0.nodes.lock().insert(id, Arc::downgrade(&meta));
        meta
    }
    pub fn monitor(&self) -> Monitor {
        let id = self.0.next.fetch_add(1, Relaxed);
        let (tx, rx) = async_channel::bounded(1);
        self.0.listeners.lock().insert(id, tx);
        self.0.monitors.fetch_add(1, Relaxed);
        Monitor {
            graph: self.clone(),
            id,
            rx,
        }
    }
    fn changed(&self) {
        if self.0.monitors.load(Relaxed) > 0 {
            let listeners: Vec<_> = self.0.listeners.lock().values().cloned().collect();
            for listener in listeners {
                let _ = listener.try_send(());
            }
        }
    }
    /// Zero disables, one checks every incremental update. This is a
    /// diagnostic for deterministic computations. See mismatches() for
    /// corrections. Checks never repeat effects or capture user payloads.
    pub fn verify_every(&self, n: u64) {
        self.0.verify.store(n, Relaxed)
    }
    pub fn verification_interval(&self) -> u64 {
        self.0.verify.load(Relaxed)
    }
    pub fn tracing(&self) -> bool {
        self.0.trace_limit.load(Relaxed) != 0
    }
    pub fn inspect(&self) -> Vec<Inspection> {
        self.0
            .nodes
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .map(|m| Inspection {
                location: m.location,
                id: m.id,
                name: m.name.clone(),
                revision: m.revision.load(Relaxed),
                observers: m.observers.load(Relaxed) + m.active.load(Relaxed),
                history_bytes: m.bytes.load(Relaxed),
                retained: m.retained.load(Relaxed),
                resets: m.resets.load(Relaxed),
            })
            .collect()
    }
    pub fn trace(&self, limit: usize) {
        let mut trace = self.0.trace.lock();
        self.0.trace_limit.store(limit, Relaxed);
        while trace.len() > limit {
            trace.pop_front();
        }
        if limit == 0 {
            trace.shrink_to_fit()
        }
        drop(trace);
        self.changed();
    }
    pub fn traces(&self) -> Vec<Trace> {
        self.0.trace.lock().iter().copied().collect()
    }
    fn next(&self) -> Revision {
        self.0.revision.fetch_add(1, Relaxed) + 1
    }
    fn check(&self, other: &Self) {
        assert!(
            Arc::ptr_eq(&self.0, &other.0),
            "sources belong to different graphs"
        )
    }
    pub fn begin(&self) -> Transaction<'_> {
        Transaction {
            graph: self,
            slots: BTreeMap::new(),
            hooks: Vec::new(),
        }
    }
    pub fn transaction<'a, R>(
        &'a self,
        body: impl FnOnce(&mut Transaction<'a>) -> Result<R, Conflict>,
    ) -> Result<R, Conflict> {
        let mut tx = self.begin();
        let result = body(&mut tx)?;
        tx.commit()?;
        Ok(result)
    }
    /// Read one coherent cut. On conflict, capture the discovered roots
    /// together before retrying. Slow pure computations can then finish
    /// even when the owner publishes faster than the computation runs.
    pub fn read<R>(&self, mut f: impl FnMut(&mut Read<'_, '_>) -> R) -> R {
        let mut tx = self.begin();
        loop {
            let mut read = Read {
                coherent: tx.slots.len(),
                tx: &mut tx,
                tracking: None,
                memo: BTreeMap::new(),
                visiting: Default::default(),
            };
            let value = f(&mut read);
            let coherent = read.coherent == read.tx.slots.len();
            drop(read);
            if tx.slots.values().all(|s| s.valid()) {
                for install in tx.hooks {
                    install();
                }
                return value;
            }
            // The retry's inputs were simultaneous even if a later writer
            // invalidated them. Never install old memo entries in this case.
            if coherent {
                return value;
            }
            let mut mask = tx.slots.keys().fold(0u64, |m, &id| m | (1 << group(id)));
            let mut guards = Vec::with_capacity(mask.count_ones() as usize);
            while mask != 0 {
                guards.push(self.0.groups[mask.trailing_zeros() as usize].read());
                mask &= mask - 1;
            }
            let fresh = tx.slots.iter().map(|(&id, s)| (id, s.repin())).collect();
            drop(guards);
            tx = self.begin();
            tx.slots = fresh;
        }
    }
}
pub struct Monitor {
    graph: Graph,
    id: Id,
    rx: async_channel::Receiver<()>,
}
impl Monitor {
    pub async fn changed(&self) {
        let _ = self.rx.recv().await;
    }
}
impl Drop for Monitor {
    fn drop(&mut self) {
        self.graph.0.monitors.fetch_sub(1, Relaxed);
        let old = self.graph.0.listeners.lock().remove(&self.id);
        drop(old)
    }
}
struct Node<T, D> {
    graph: Graph,
    meta: Arc<Metadata>,
    limit: usize,
    cost: fn(&D) -> usize,
    state: Mutex<State<T, D>>,
}
impl<T, D> Drop for Node<T, D> {
    fn drop(&mut self) {
        self.graph.0.nodes.lock().remove(&self.meta.id);
        self.release(self.meta.bytes.load(Relaxed));
    }
}
struct Watch {
    seen: Revision,
    wake: async_channel::Sender<()>,
}
struct State<T, D> {
    value: Arc<T>,
    revision: Revision,
    next: u64,
    floor: Revision,
    history: VecDeque<history::Entry<D>>,
    watchers: BTreeMap<u64, Watch>,
}
impl<T, D> State<T, D> {
    fn pin(&self) -> Snapshot<T> {
        Snapshot {
            revision: self.revision,
            value: self.value.clone(),
        }
    }
    fn trim(&mut self, n: &Node<T, D>) -> VecDeque<history::Entry<D>> {
        if self.history.is_empty() {
            return VecDeque::new();
        }
        let min = self
            .watchers
            .values()
            .map(|w| w.seen)
            .min()
            .unwrap_or(self.revision);
        let count = self.history.partition_point(|(rev, _, _)| *rev <= min);
        let garbage = if count == self.history.len() {
            std::mem::take(&mut self.history)
        } else {
            self.history.drain(..count).collect()
        };
        n.meta.retained.store(self.history.len(), Relaxed);
        n.release(garbage.iter().map(|v| v.2).sum());
        garbage
    }
}
pub struct Snapshot<T> {
    pub revision: Revision,
    pub value: Arc<T>,
}
impl<T> Clone for Snapshot<T> {
    fn clone(&self) -> Self {
        Self {
            revision: self.revision,
            value: self.value.clone(),
        }
    }
}
impl<T> std::ops::Deref for Snapshot<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}
pub struct Live<T, D = ()>(Arc<Node<T, D>>);
impl<T, D> Clone for Live<T, D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
pub struct Writer<T, D = ()>(Live<T, D>);
impl<T, D> Writer<T, D> {
    pub fn live(&self) -> Live<T, D> {
        self.0.clone()
    }
    pub fn snapshot(&self) -> Snapshot<T> {
        self.0.snapshot()
    }
    pub fn publish(&mut self, value: T, delta: D) -> Revision {
        self.publish_with(value, || delta)
    }
    /// Construct a delta only for an observed source. When no reader has
    /// pinned the root, even the value allocation can be reused.
    pub fn publish_with(&mut self, value: T, delta: impl FnOnce() -> D) -> Revision {
        let live = &self.0;
        let guard = live.group().write();
        let mut state = live.0.state.lock();
        if state.watchers.is_empty() {
            let rev = live.graph().next();
            let retired = if let Some(previous) = Arc::get_mut(&mut state.value) {
                Ok(std::mem::replace(previous, value))
            } else {
                Err(std::mem::replace(&mut state.value, Arc::new(value)))
            };
            state.revision = rev;
            live.record(rev, 0);
            drop(state);
            drop(guard);
            live.0.meta.invalidate();
            live.graph().changed();
            drop(retired);
            return rev;
        }
        drop(state);
        drop(guard);
        // User code (including the delta constructor) never runs under locks.
        let mut update = live.prepare(value, delta());
        let guard = self.0.group().write();
        let rev = self.0.graph().next();
        self.0.install(rev, &mut update);
        drop(guard);
        update.notify();
        live.0.meta.invalidate();
        live.graph().rebalance();
        live.graph().changed();
        rev
    }
}
impl<T: PartialEq> Writer<T> {
    pub fn set(&mut self, value: T) -> bool {
        if *self.snapshot() == value {
            return false;
        }
        self.publish(value, ());
        true
    }
}
struct Update<T, D> {
    value: Arc<T>,
    delta: Arc<D>,
    weight: usize,
    evicted: Option<history::Entry<D>>,
    wake: Vec<async_channel::Sender<()>>,
}
impl<T, D> Update<T, D> {
    fn new(value: Arc<T>, delta: Arc<D>, weight: usize) -> Self {
        Self {
            value,
            delta,
            weight,
            evicted: None,
            wake: Vec::new(),
        }
    }
    fn notify(&self) {
        for w in &self.wake {
            let _ = w.try_send(());
        }
    }
}
impl<T, D> Live<T, D> {
    /// Opaque identity across graphs. Valid while a reader or cursor lives.
    pub fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
    pub fn id(&self) -> Id {
        self.0.meta.id
    }
    pub fn graph(&self) -> &Graph {
        &self.0.graph
    }
    fn group(&self) -> &RwLock<()> {
        &self.graph().0.groups[group(self.id())]
    }
    pub fn snapshot(&self) -> Snapshot<T> {
        let _guard = self.group().read();
        self.0.state.lock().pin()
    }
    pub fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        f(&self.snapshot())
    }
    pub fn subscribe(&self) -> (Snapshot<T>, Cursor<T, D>) {
        let lease = self.0.meta.demand.get().map(Demand::acquire);
        let (wake, rx) = async_channel::bounded(1);
        let _guard = self.group().read();
        let mut s = self.0.state.lock();
        let id = s.next;
        s.next += 1;
        let seen = s.revision;
        s.watchers.insert(id, Watch { seen, wake });
        self.0.meta.observers.store(s.watchers.len(), Relaxed);
        (
            s.pin(),
            Cursor {
                _lease: lease,
                source: self.clone(),
                id,
                rx,
            },
        )
    }
    fn prepare(&self, value: T, delta: D) -> Update<T, D> {
        let weight = (self.0.cost)(&delta).clamp(1, usize::MAX >> 24);
        Update::new(Arc::new(value), Arc::new(delta), weight)
    }
    fn install(&self, rev: Revision, update: &mut Update<T, D>) {
        let n = &self.0;
        let mut s = n.state.lock();
        std::mem::swap(&mut s.value, &mut update.value);
        s.revision = rev;

        if !s.watchers.is_empty() {
            if n.limit > 0 {
                if s.history.len() == n.limit {
                    update.evicted = s.history.pop_front();
                    s.floor = update.evicted.as_ref().unwrap().0;
                    n.release(update.evicted.as_ref().unwrap().2);
                }
                s.history
                    .push_back((rev, update.delta.clone(), update.weight));
                n.retain(update.weight);
                n.meta.retained.store(s.history.len(), Relaxed);
            }
            update
                .wake
                .extend(s.watchers.values().map(|w| w.wake.clone()));
        }
        self.record(rev, s.watchers.len());
    }
    fn record(&self, rev: Revision, observers: usize) {
        self.0
            .meta
            .revision
            .store(rev, std::sync::atomic::Ordering::SeqCst);
        self.graph().record(&self.0.meta, rev, observers, None);
    }
}
impl Graph {
    fn record(
        &self,
        meta: &Metadata,
        revision: Revision,
        observers: usize,
        span: Option<(Revision, Timing)>,
    ) {
        let graph = &self.0;
        if graph.trace_limit.load(Relaxed) > 0 && graph.target.read().accepts(meta) {
            let mut trace = graph.trace.lock();
            let limit = graph.trace_limit.load(Relaxed);
            if limit > 0 {
                if trace.len() >= limit {
                    trace.pop_front();
                }
                trace.push_back(Trace {
                    node: meta.id,
                    revision,
                    observers,
                    span,
                });
            }
        }
    }
}
fn group(id: Id) -> usize {
    id as usize % GROUPS
}
pub struct Cursor<T, D = ()> {
    _lease: Option<Lease>,
    source: Live<T, D>,
    id: u64,
    rx: async_channel::Receiver<()>,
}
pub enum Changes<D> {
    Batch(Vec<Arc<D>>),
    Reset,
}
pub struct Change<T, D> {
    pub snapshot: Snapshot<T>,
    pub changes: Changes<D>,
}
impl<T, D> Cursor<T, D> {
    pub fn poll(&mut self) -> Option<Change<T, D>> {
        let n = &self.source.0;
        let guard = self.source.group().read();
        let mut s = n.state.lock();
        let seen = s.watchers[&self.id].seen;
        if seen == s.revision {
            return None;
        }
        let snapshot = s.pin();
        s.watchers.get_mut(&self.id).unwrap().seen = snapshot.revision;
        let changes = if s.history.is_empty() || seen < s.floor {
            n.meta.resets.fetch_add(1, Relaxed);
            Changes::Reset
        } else {
            Changes::Batch(
                s.history
                    .iter()
                    .filter(|(r, _, _)| *r > seen)
                    .map(|(_, d, _)| d.clone())
                    .collect(),
            )
        };
        let retired = s.trim(n);
        drop(s);
        drop(guard);
        drop(retired);
        Some(Change { snapshot, changes })
    }
    pub async fn changed(&mut self) -> Change<T, D> {
        loop {
            if let Some(update) = self.poll() {
                return update;
            }
            self.rx.recv().await.expect("cursor owns sender");
        }
    }
    pub fn wait(&mut self) -> Change<T, D> {
        loop {
            if let Some(update) = self.poll() {
                return update;
            }
            self.rx.recv_blocking().expect("cursor owns sender");
        }
    }
}
impl<T, D> Drop for Cursor<T, D> {
    fn drop(&mut self) {
        let n = &self.source.0;
        let mut s = n.state.lock();
        let old = s.watchers.remove(&self.id);
        n.meta.observers.store(s.watchers.len(), Relaxed);
        let retired = s.trim(n);
        drop(s);
        drop(old);
        drop(retired);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Conflict;
trait Draft: Any {
    /// Called under the selected group read locks. Never drop old roots here.
    fn repin(&self) -> Box<dyn Draft>;
    fn valid(&self) -> bool;
    fn dirty(&self) -> bool;
    fn install(&mut self, rev: Revision);
    fn notify(&self);
}
struct Slot<T, D> {
    source: Live<T, D>,
    base: Snapshot<T>,
    update: Option<Update<T, D>>,
}
impl<T: 'static, D: 'static> Draft for Slot<T, D> {
    fn repin(&self) -> Box<dyn Draft> {
        Box::new(Self {
            source: self.source.clone(),
            base: self.source.0.state.lock().pin(),
            update: None,
        })
    }
    fn valid(&self) -> bool {
        self.source.0.state.lock().revision == self.base.revision
    }
    fn dirty(&self) -> bool {
        self.update.is_some()
    }
    fn install(&mut self, rev: Revision) {
        if let Some(u) = &mut self.update {
            self.source.install(rev, u)
        }
    }
    fn notify(&self) {
        if let Some(u) = &self.update {
            u.notify();
            self.source.0.meta.invalidate()
        }
    }
}
pub struct Transaction<'a> {
    graph: &'a Graph,
    slots: BTreeMap<Id, Box<dyn Draft>>,
    hooks: Vec<Box<dyn FnOnce() + 'a>>,
}
pub struct Read<'a, 'g> {
    coherent: usize,
    tx: &'a mut Transaction<'g>,
    tracking: observe::Tracking,
    memo: BTreeMap<usize, Box<dyn Any>>,
    visiting: std::collections::BTreeSet<usize>,
}
impl Read<'_, '_> {
    fn consistent(&mut self) -> bool {
        if self.coherent == self.tx.slots.len() {
            return true;
        }
        if self.tx.slots.len() > 1 && self.tx.slots.values().any(|slot| !slot.valid()) {
            return false;
        }
        self.coherent = self.tx.slots.len();
        true
    }
    pub fn get<T: 'static, D: 'static>(&mut self, s: &Live<T, D>) -> Snapshot<T> {
        let v = self.tx.before(s);
        if let Some(deps) = &mut self.tracking {
            deps.insert(s.id(), (s.0.meta.clone(), v.revision));
        }
        v
    }
}
impl<'a> Transaction<'a> {
    fn slot<T: 'static, D: 'static>(&mut self, s: &Live<T, D>) -> &mut Slot<T, D> {
        self.graph.check(s.graph());
        let entry = self.slots.entry(s.id()).or_insert_with(|| {
            Box::new(Slot {
                source: s.clone(),
                base: s.snapshot(),
                update: None,
            })
        });
        (entry.as_mut() as &mut dyn Any).downcast_mut().unwrap()
    }
    pub fn before<T: 'static, D: 'static>(&mut self, s: &Live<T, D>) -> Snapshot<T> {
        self.slot(s).base.clone()
    }
    pub fn get<T: 'static, D: 'static>(&mut self, s: &Live<T, D>) -> Arc<T> {
        let slot = self.slot(s);
        slot.update
            .as_ref()
            .map_or(&slot.base.value, |u| &u.value)
            .clone()
    }
    /// Replace the prepared successor. The change is relative to the before-view.
    pub fn publish<T: 'static, D: 'static>(&mut self, w: &mut Writer<T, D>, value: T, change: D) {
        self.slot(&w.0).update = Some(w.0.prepare(value, change));
    }
    pub fn set<T: PartialEq + 'static>(&mut self, w: &mut Writer<T>, value: T) {
        let slot = self.slot(&w.0);
        slot.update = (*slot.base != value).then(|| w.0.prepare(value, ()));
    }
    pub fn after_commit(&mut self, f: impl FnOnce() + 'a) {
        self.hooks.push(Box::new(f))
    }
    pub fn commit(mut self) -> Result<(), Conflict> {
        let mut mask = self.slots.keys().fold(0u64, |m, &id| m | (1 << group(id)));
        let mut guards = Vec::with_capacity(mask.count_ones() as usize);
        while mask != 0 {
            guards.push(self.graph.0.groups[mask.trailing_zeros() as usize].write());
            mask &= mask - 1;
        }
        if self.slots.values().any(|s| !s.valid()) {
            return Err(Conflict);
        }
        let dirty = self.slots.values().any(|s| s.dirty());
        if dirty {
            let rev = self.graph.next();
            for s in self.slots.values_mut() {
                s.install(rev)
            }
        }
        drop(guards);
        for s in self.slots.values() {
            s.notify()
        }
        if dirty {
            self.graph.rebalance();
            self.graph.changed()
        }
        for h in self.hooks {
            h()
        }
        Ok(())
    }
}
mod derive;
pub use derive::*;
mod local;
pub use local::*;
pub mod collections;
pub mod work;

/// A fixed, selected set of roots. Neither the graph nor its other values
/// are pinned by the returned snapshots.
pub trait Selection {
    type Output;
    fn capture(&self, read: &mut Read<'_, '_>) -> Self::Output;
}
impl<T: 'static, D: 'static> Selection for &Live<T, D> {
    type Output = Snapshot<T>;
    fn capture(&self, read: &mut Read<'_, '_>) -> Snapshot<T> {
        read.get(self)
    }
}
impl<T: Send + Sync + 'static> Selection for &Derived<T> {
    type Output = Snapshot<T>;
    fn capture(&self, read: &mut Read<'_, '_>) -> Snapshot<T> {
        self.evaluate(read)
    }
}
impl<A: Selection, B: Selection> Selection for (A, B) {
    type Output = (A::Output, B::Output);
    fn capture(&self, read: &mut Read<'_, '_>) -> Self::Output {
        (self.0.capture(read), self.1.capture(read))
    }
}
impl Graph {
    pub fn snapshot_of<S: Selection>(&self, selection: S) -> S::Output {
        self.read(|r| selection.capture(r))
    }
    /// No external effects in the body. Register them with after_commit.
    pub fn retry<'a, R>(
        &'a self,
        attempts: usize,
        mut f: impl FnMut(&mut Transaction<'a>) -> Result<R, Conflict>,
    ) -> Result<R, Conflict> {
        for _ in 0..attempts {
            let mut tx = self.begin();
            let result = f(&mut tx)?;
            if tx.commit().is_ok() {
                return Ok(result);
            }
        }
        Err(Conflict)
    }
}
