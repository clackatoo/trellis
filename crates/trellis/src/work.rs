//! Runtime-neutral scheduling. The host owns workers and timers. A queue is
//! single-consumer. Use separate queues for blocking and cooperative work.
use std::{
    collections::{BTreeSet, HashMap},
    hash::Hash,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Schedule {
    Every,
    Latest,
    Debounced(Duration),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Priority(pub i32);
impl Priority {
    pub const IDLE: Self = Self(-2000);
    pub const BACKGROUND: Self = Self(-1000);
    pub const VISIBLE: Self = Self(0);
    pub const INTERACTIVE: Self = Self(1000);
}
#[derive(Clone, Copy)]
struct Job {
    id: usize,
    score: i128,
    order: u64,
}
impl Job {
    fn higher(self, other: Self) -> bool {
        (self.score, other.order) > (other.score, self.order)
    }
}
#[derive(Default)]
struct Ready {
    data: Vec<Job>,
    positions: Vec<Option<usize>>,
}
impl Ready {
    fn place(&mut self, i: usize, j: Job) {
        self.positions[j.id] = Some(i);
        self.data[i] = j
    }
    fn repair(&mut self, mut i: usize, j: Job) {
        let mut up = false;
        while i > 0 && j.higher(self.data[(i - 1) / 4]) {
            let p = (i - 1) / 4;
            self.place(i, self.data[p]);
            i = p;
            up = true;
        }
        if !up {
            while i * 4 + 1 < self.data.len() {
                let mut best = i * 4 + 1;
                for c in best + 1..(best + 4).min(self.data.len()) {
                    if self.data[c].higher(self.data[best]) {
                        best = c
                    }
                }
                if !self.data[best].higher(j) {
                    break;
                }
                self.place(i, self.data[best]);
                i = best;
            }
        }
        self.place(i, j)
    }
    fn push(&mut self, j: Job) {
        let i = self.data.len();
        self.data.push(j);
        self.repair(i, j)
    }
    fn remove(&mut self, id: usize) {
        if let Some(i) = self.positions[id].take() {
            let last = self.data.pop().unwrap();
            if i < self.data.len() {
                self.repair(i, last)
            }
        }
    }
}
struct Entry<K, T> {
    key: K,
    payload: T,
    order: u64,
    ready: Instant,
    queued: Instant,
    base: Priority,
    boosts: Vec<(u64, Priority)>,
}
pub struct Scheduler<K, T> {
    origin: Option<Instant>,
    capacity: usize,
    sequence: u64,
    entries: Vec<Option<Entry<K, T>>>,
    free: Vec<usize>,
    by_key: HashMap<K, Vec<usize>>,
    delayed: BTreeSet<(Instant, usize)>,
    ready: Ready,
}
impl<K: Eq + Hash + Clone, T> Scheduler<K, T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            origin: None,
            capacity,
            sequence: 0,
            entries: vec![],
            free: vec![],
            by_key: HashMap::new(),
            delayed: BTreeSet::new(),
            ready: Ready::default(),
        }
    }
    pub fn submit(
        &mut self,
        key: K,
        schedule: Schedule,
        priority: Priority,
        now: Instant,
        payload: T,
    ) -> Result<Option<T>, T> {
        self.submit_with(key, schedule, priority, now, payload, |_, _| {})
    }
    pub fn submit_with(
        &mut self,
        key: K,
        schedule: Schedule,
        priority: Priority,
        now: Instant,
        mut payload: T,
        merge: impl FnOnce(&T, &mut T),
    ) -> Result<Option<T>, T> {
        let ready = match schedule {
            Schedule::Debounced(delay) => now + delay,
            _ => now,
        };
        self.origin.get_or_insert(now);
        if schedule != Schedule::Every
            && let Some(&id) = self.by_key.get(&key).and_then(|ids| ids.last())
        {
            let e = self.entries[id].as_mut().unwrap();
            merge(&e.payload, &mut payload);
            self.ready.remove(id);
            self.delayed.remove(&(e.ready, id));
            e.ready = ready.min(e.queued + Duration::from_millis(250));
            e.base = priority.max(e.base);
            let old = std::mem::replace(&mut e.payload, payload);
            self.admit(id, now);
            return Ok(Some(old));
        }
        if self.entries.len() - self.free.len() >= self.capacity {
            return Err(payload);
        }
        let id = self.free.pop().unwrap_or_else(|| {
            self.entries.push(None);
            self.ready.positions.push(None);
            self.entries.len() - 1
        });
        self.sequence += 1;
        self.by_key.entry(key.clone()).or_default().push(id);
        self.entries[id] = Some(Entry {
            key,
            payload,
            order: self.sequence,
            ready,
            queued: now,
            base: priority,
            boosts: vec![],
        });
        self.admit(id, now);
        Ok(None)
    }
    fn job(&self, id: usize) -> Job {
        let e = self.entries[id].as_ref().unwrap();
        let p = e.boosts.iter().map(|(_, p)| *p).fold(e.base, Priority::max);
        // The common "now" term cancels. One point every 80 microseconds.
        let elapsed = e
            .queued
            .saturating_duration_since(self.origin.unwrap())
            .as_micros() as i128;
        Job {
            id,
            order: e.order,
            score: i128::from(p.0) * 80 - elapsed,
        }
    }
    fn admit(&mut self, id: usize, now: Instant) {
        let ready = self.entries[id].as_ref().unwrap().ready;
        if ready <= now {
            self.ready.push(self.job(id))
        } else {
            self.delayed.insert((ready, id));
        }
    }
    pub fn inherit(&mut self, key: &K, consumer: u64, priority: Option<Priority>) {
        if let Some(ids) = self.by_key.get(key) {
            for &id in ids {
                let e = self.entries[id].as_mut().unwrap();
                e.boosts.retain(|(k, _)| *k != consumer);
                if let Some(p) = priority {
                    e.boosts.push((consumer, p))
                }
                if let Some(i) = self.ready.positions[id] {
                    self.ready.repair(i, self.job(id))
                }
            }
        }
    }
    /// An explicit user request can force dispatch of a debounced update.
    pub fn take(&mut self, key: &K) -> Option<T> {
        let id = *self.by_key.get(key)?.first()?;
        self.delayed
            .remove(&(self.entries[id].as_ref().unwrap().ready, id));
        Some(self.remove(id).1)
    }
    pub fn cancel(&mut self, key: &K) {
        if let Some(ids) = self.by_key.remove(key) {
            for id in ids {
                let e = self.entries[id].take().unwrap();
                self.delayed.remove(&(e.ready, id));
                self.ready.remove(id);
                self.free.push(id)
            }
        }
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.ready
            .data
            .first()
            .map(|j| self.entries[j.id].as_ref().unwrap().ready)
            .or_else(|| self.delayed.first().map(|v| v.0))
    }
    pub fn pop(&mut self, now: Instant) -> Option<(K, T)> {
        self.pop_if(now, |_, _| true)
    }
    /// Eligibility is independent of priority. A host can defer idle work
    /// while it is busy, even when ageing raises that job above active work.
    /// The ordinary root path is constant time before heap removal. Only a
    /// blocked root needs a scan, leaving excluded entries and boosts intact.
    pub fn pop_if(
        &mut self,
        now: Instant,
        mut eligible: impl FnMut(&K, &T) -> bool,
    ) -> Option<(K, T)> {
        while let Some(&(at, id)) = self.delayed.first()
            && at <= now
        {
            self.delayed.pop_first();
            self.ready.push(self.job(id));
        }
        let mut best = None;
        for &job in &self.ready.data {
            if best.is_some_and(|b| !job.higher(b)) {
                continue;
            }
            let e = self.entries[job.id].as_ref().unwrap();
            if eligible(&e.key, &e.payload) {
                best = Some(job);
                if job.id == self.ready.data[0].id {
                    break;
                }
            }
        }
        Some(self.remove(best?.id))
    }
    fn remove(&mut self, id: usize) -> (K, T) {
        self.ready.remove(id);
        self.free.push(id);
        let entry = self.entries[id].take().unwrap();
        let ids = self.by_key.get_mut(&entry.key).unwrap();
        ids.retain(|i| *i != id);
        if ids.is_empty() {
            self.by_key.remove(&entry.key);
        }
        (entry.key, entry.payload)
    }
}

#[derive(Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);
impl Cancel {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release)
    }
    pub fn cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
    pub fn should_yield(&self, deadline: Instant) -> bool {
        self.cancelled() || Instant::now() >= deadline
    }
}
pub enum Status<T, E> {
    Idle,
    Pending,
    Ready(T),
    Refreshing(T),
    Failed { previous: Option<T>, error: E },
}
/// Single-owner completion gate. A token compares by identity, so late work
/// from a retired producer can never complete a new job with the same key.
pub struct Work<T, E> {
    token: Cancel,
    status: Status<T, E>,
}
impl<T, E> Default for Work<T, E> {
    fn default() -> Self {
        Self {
            token: Cancel::default(),
            status: Status::Idle,
        }
    }
}
impl<T, E> Drop for Work<T, E> {
    fn drop(&mut self) {
        self.token.cancel()
    }
}
impl<T, E> Work<T, E> {
    pub fn status(&self) -> &Status<T, E> {
        &self.status
    }
    fn take(&mut self) -> Option<T> {
        match std::mem::replace(&mut self.status, Status::Idle) {
            Status::Ready(t) | Status::Refreshing(t) => Some(t),
            Status::Failed { previous, .. } => previous,
            _ => None,
        }
    }
    pub fn start(&mut self) -> Cancel {
        self.token.cancel();
        self.token = Cancel::default();
        self.status = self.take().map_or(Status::Pending, Status::Refreshing);
        self.token.clone()
    }
    pub fn accept(&mut self, token: &Cancel, result: Result<T, E>, finished: bool) -> bool {
        if token.cancelled() || !Arc::ptr_eq(&token.0, &self.token.0) {
            return false;
        }
        if finished || result.is_err() {
            token.cancel()
        }
        self.status = match result {
            Ok(t) if finished => Status::Ready(t),
            Ok(t) => Status::Refreshing(t),
            Err(error) => Status::Failed {
                previous: self.take(),
                error,
            },
        };
        true
    }
}

/// Hosts pick the runtime. Delays and blocking jobs are separate so a slow
/// subprocess cannot occupy the UI executor. Synchronous graphs need neither.
pub type LocalTask = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>;
pub type Task = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>;
pub trait Host {
    fn spawn(&self, task: Task);
    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send>);
    fn timer(&self, delay: Duration) -> Task;
}
pub trait LocalHost {
    fn spawn_local(&self, task: LocalTask);
}

/// Cancellation and priority inheritance shared by identical in-flight jobs.
/// Access and invalidation context belong in K. The caller delivers each
/// response; a cancelled consumer does not cancel its peers.
pub struct Flights<K, J, C> {
    capacity: usize,
    count: usize,
    active: HashMap<K, Flight<J, C>>,
}
pub struct Flight<J, C> {
    pub job: J,
    clients: Vec<(Priority, C)>,
    token: Cancel,
}
impl<J, C> Drop for Flight<J, C> {
    fn drop(&mut self) {
        self.token.cancel()
    }
}
impl<J, C> Flight<J, C> {
    pub fn token(&self) -> Cancel {
        self.token.clone()
    }
    pub fn clients(&self) -> impl ExactSizeIterator<Item = &C> {
        self.clients.iter().map(|(_, c)| c)
    }
    pub fn priority(&self) -> Option<Priority> {
        self.clients.iter().map(|(p, _)| *p).max()
    }
    pub fn finish(mut self) -> impl Iterator<Item = C> {
        std::mem::take(&mut self.clients)
            .into_iter()
            .map(|(_, c)| c)
    }
}
impl<K: Eq + Hash + Clone, J, C> Flights<K, J, C> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            count: 0,
            active: HashMap::new(),
        }
    }
    /// Returns a token only for the first consumer, which launches the work.
    pub fn join(
        &mut self,
        key: K,
        client: C,
        priority: Priority,
        new: impl FnOnce() -> J,
    ) -> Result<Option<Cancel>, C> {
        if self.count >= self.capacity {
            return Err(client);
        }
        let mut start = None;
        let entry = self.active.entry(key).or_insert_with(|| {
            let token = Cancel::default();
            start = Some(token.clone());
            Flight {
                job: new(),
                clients: vec![],
                token,
            }
        });
        entry.clients.push((priority, client));
        self.count += 1;
        Ok(start)
    }
    pub fn entries(&self) -> impl Iterator<Item = (&K, &Flight<J, C>)> {
        self.active.iter()
    }
    pub fn get_mut(&mut self, key: &K) -> Option<&mut Flight<J, C>> {
        self.active.get_mut(key)
    }
    pub fn finish(&mut self, key: &K) -> Option<Flight<J, C>> {
        let entry = self.active.remove(key)?;
        self.count -= entry.clients.len();
        entry.token.cancel();
        Some(entry)
    }
    pub fn withdraw(
        &mut self,
        mut cancel: impl FnMut(&C) -> bool,
        mut retire: impl FnMut(C),
        mut stop: impl FnMut(&J),
    ) {
        self.active.retain(|_, flight| {
            for (_, client) in flight.clients.extract_if(.., |(_, c)| cancel(c)) {
                self.count -= 1;
                retire(client)
            }
            if flight.clients.is_empty() {
                flight.token.cancel();
                stop(&flight.job);
                false
            } else {
                true
            }
        });
    }
}

/// Bound a feedback loop to one host turn. A self-invalidating effect
/// cannot monopolise the executor. Remaining work stays explicitly pending.
pub fn flush_budgeted(mut step: impl FnMut() -> bool, limit: usize) -> Result<usize, usize> {
    for i in 0..limit {
        if !step() {
            return Ok(i);
        }
    }
    Err(limit)
}

/// One running operation plus the latest waiting input. Useful for work
/// which cannot be preempted. New inputs do not postpone the next deadline.
pub struct SerialLatest<T> {
    pending: Option<T>,
    active: Option<Cancel>,
    interval: Duration,
    next: Option<Instant>,
}
impl<T> SerialLatest<T> {
    pub fn new(interval: Duration) -> Self {
        Self {
            pending: None,
            active: None,
            interval,
            next: None,
        }
    }
    pub fn submit(&mut self, input: T) -> Option<T> {
        self.pending.replace(input)
    }
    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        (self.pending.is_some() && self.active.is_none()).then(|| self.next.unwrap_or(now).max(now))
    }
    pub fn start(&mut self, now: Instant) -> Option<(Cancel, T)> {
        if self.deadline(now)? > now {
            return None;
        }
        let input = self.pending.take()?;
        let token = Cancel::default();
        self.active = Some(token.clone());
        self.next = Some(now + self.interval);
        Some((token, input))
    }
    /// False means a newer input superseded the result or this token retired.
    pub fn finish(&mut self, token: &Cancel) -> bool {
        if !self
            .active
            .as_ref()
            .is_some_and(|t| Arc::ptr_eq(&t.0, &token.0))
        {
            return false;
        }
        self.active.take();
        self.pending.is_none() && !token.cancelled()
    }
    pub fn cancel(&mut self) {
        self.pending = None;
        if let Some(t) = self.active.take() {
            t.cancel()
        }
    }
}
impl<T> Drop for SerialLatest<T> {
    fn drop(&mut self) {
        self.cancel()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn coalesces_and_bounds_backlog_without_starving_idle_work() {
        let mut q = Scheduler::new(2);
        let t = Instant::now();
        q.submit(0, Schedule::Every, Priority::IDLE, t, 0).unwrap();
        q.submit(1, Schedule::Latest, Priority::VISIBLE, t, 1)
            .unwrap();
        assert_eq!(
            q.submit(2, Schedule::Every, Priority::INTERACTIVE, t, 2),
            Err(2)
        );
        assert_eq!(
            q.submit(1, Schedule::Latest, Priority::VISIBLE, t, 3),
            Ok(Some(1))
        );
        assert_eq!(q.pop(t), Some((1, 3)));
        let now = t + Duration::from_secs(1);
        q.submit(
            1,
            Schedule::Debounced(Duration::from_millis(15)),
            Priority::INTERACTIVE,
            now,
            4,
        )
        .unwrap();
        assert_eq!(q.pop(now), Some((0, 0)));
        assert_eq!(q.pop(now), None);
        q.cancel(&1);
        assert!(q.deadline().is_none());
    }
}
