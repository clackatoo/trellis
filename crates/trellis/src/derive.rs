//! Explicit lazy DAG. Evaluate every branch of a join against one validated
//! read set. Only successful reads install memo entries. No callback runs
//! while a graph group or a memo is locked.
use super::*;

static NEXT: AtomicUsize = AtomicUsize::new(1);
type Evaluate<T> = dyn Fn(&mut Read<'_, '_>) -> Snapshot<T> + Send + Sync;
pub struct Derived<T>(pub(super) Arc<Evaluate<T>>);
impl<T> Clone for Derived<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T: Send + Sync + 'static, D: Send + Sync + 'static> Live<T, D> {
    pub fn input(&self) -> Derived<T> {
        let source = self.clone();
        Derived(Arc::new(move |read| read.get(&source)))
    }
}
impl<T: Send + Sync + 'static> Derived<T> {
    pub fn snapshot(&self, g: &Graph) -> Snapshot<T> {
        g.read(|r| (self.0)(r))
    }
    pub fn map<U: PartialEq + Send + Sync + 'static>(
        &self,
        f: impl Fn(&T) -> U + Send + Sync + 'static,
    ) -> Derived<U> {
        self.map_by(f, PartialEq::eq)
    }
    pub fn map_by<U: Send + Sync + 'static>(
        &self,
        f: impl Fn(&T) -> U + Send + Sync + 'static,
        equal: impl Fn(&U, &U) -> bool + Send + Sync + 'static,
    ) -> Derived<U> {
        let input = self.clone();
        memo(move |r| (input.0)(r), |v| v.revision, move |v| f(v), equal)
    }
    pub fn join<U: Send + Sync + 'static, R: Send + Sync + PartialEq + 'static>(
        &self,
        other: &Derived<U>,
        f: impl Fn(&T, &U) -> R + Send + Sync + 'static,
    ) -> Derived<R> {
        let (a, b) = (self.clone(), other.clone());
        memo(
            move |r| ((a.0)(r), (b.0)(r)),
            |(a, b)| (a.revision, b.revision),
            move |(a, b)| f(a, b),
            PartialEq::eq,
        )
    }
    /// The selected branch alone contributes dependencies.
    pub fn switch<U: Send + Sync + 'static>(
        &self,
        select: impl Fn(&T) -> Derived<U> + Send + Sync + 'static,
    ) -> Derived<U> {
        let input = self.clone();
        let id = NEXT.fetch_add(1, Relaxed);
        let selected = Arc::new(Mutex::new(None::<(Revision, Derived<U>)>));
        let stamped = Arc::new(Mutex::new(None::<((Revision, Revision), Revision)>));
        Derived(Arc::new(move |r| {
            if let Some(v) = r.memo.get(&id) {
                return v.downcast_ref::<Snapshot<U>>().unwrap().clone();
            }
            assert!(r.visiting.insert(id), "recursive Trellis switch");
            let key = (input.0)(r);
            let cached = selected.lock().clone();
            let branch = match cached {
                Some((rev, branch)) if rev == key.revision => branch,
                _ => {
                    let branch = select(&key);
                    let install = selected.clone();
                    let entry = (key.revision, branch.clone());
                    r.tx.after_commit(move || {
                        let mut current = install.lock();
                        if current.as_ref().is_none_or(|(rev, _)| *rev < entry.0) {
                            let retired = current.replace(entry);
                            drop(current);
                            drop(retired);
                        }
                    });
                    branch
                }
            };
            let answer = (branch.0)(r);
            // Neither input's revision can stand for the pair. A commit takes
            // its revision before its value lands, so a branch can change
            // under a selector that was numbered later. Number each new pair.
            let pair = (key.revision, answer.revision);
            let known = *stamped.lock();
            let revision = match known {
                Some((seen, revision)) if seen == pair => revision,
                _ => {
                    let revision = r.tx.graph.next();
                    let install = stamped.clone();
                    r.tx.after_commit(move || {
                        let mut current = install.lock();
                        if *current == known {
                            *current = Some((pair, revision))
                        }
                    });
                    revision
                }
            };
            let result = Snapshot {
                revision,
                value: answer.value,
            };
            r.visiting.remove(&id);
            r.memo.insert(id, Box::new(result.clone()));
            result
        }))
    }
}
pub(super) fn memo<I, K, T>(
    inputs: impl Fn(&mut Read<'_, '_>) -> I + Send + Sync + 'static,
    key: impl Fn(&I) -> K + Send + Sync + 'static,
    compute: impl Fn(&I) -> T + Send + Sync + 'static,
    equal: impl Fn(&T, &T) -> bool + Send + Sync + 'static,
) -> Derived<T>
where
    K: Eq + Clone + Send + 'static,
    T: Send + Sync + 'static,
{
    let cache = Arc::new(Mutex::new(None::<(K, Snapshot<T>)>));
    let id = NEXT.fetch_add(1, Relaxed);
    Derived(Arc::new(move |read| {
        if let Some(done) = read.memo.get(&id) {
            return done.downcast_ref::<Snapshot<T>>().unwrap().clone();
        }
        assert!(read.visiting.insert(id), "recursive Trellis derivation");
        let input = inputs(read);
        // A join may index one input with another. The outer read will
        // retry a torn cut, but its callback must never see the torn pair.
        let input = if read.consistent() {
            input
        } else {
            read.tx.graph.read(&inputs)
        };
        let stamp = key(&input);
        let previous = cache.lock().clone();
        let result = if let Some((k, prior)) = &previous
            && *k == stamp
        {
            prior.clone()
        } else {
            let expected = previous.as_ref().map(|(_, s)| s.revision);
            let value = compute(&input);
            let output = match previous {
                Some((_, prior)) if equal(&value, &prior) => prior,
                _ => Snapshot {
                    value: Arc::new(value),
                    revision: read.tx.graph.next(),
                },
            };
            let write = cache.clone();
            let entry = output.clone();
            read.tx.after_commit(move || {
                let mut current = write.lock();
                if current.as_ref().map(|(_, s)| s.revision) == expected {
                    let old = current.replace((stamp, entry));
                    drop(current);
                    drop(old);
                }
            });
            output
        };
        read.visiting.remove(&id);
        read.memo.insert(id, Box::new(result.clone()));
        result
    }))
}

/// Incremental state remains private to this consumer. Recovery always
/// reconstructs from the same snapshot as the cursor's next starting point.
pub struct Incremental<T, D, R> {
    cursor: Cursor<T, D>,
    value: R,
    rebuild: fn(&T) -> R,
    apply: fn(&mut R, &D),
    verify_every: u64,
    updates: u64,
}
impl<T, D, R: PartialEq> Incremental<T, D, R> {
    pub fn new(source: &Live<T, D>, rebuild: fn(&T) -> R, apply: fn(&mut R, &D)) -> Self {
        let (snapshot, cursor) = source.subscribe();
        Self {
            cursor,
            value: rebuild(&snapshot),
            rebuild,
            apply,
            verify_every: 0,
            updates: 0,
        }
    }
    pub fn verify_every(&mut self, n: u64) {
        self.verify_every = n
    }
    pub fn get(&mut self) -> &R {
        if let Some(change) = self.cursor.poll() {
            match change.changes {
                Changes::Reset => self.value = (self.rebuild)(&change.snapshot),
                Changes::Batch(deltas) => {
                    for delta in deltas {
                        (self.apply)(&mut self.value, &delta)
                    }
                }
            }
            self.updates += 1;
            let interval = match (
                self.verify_every,
                self.cursor.source.graph().verification_interval(),
            ) {
                (a, 0) | (0, a) => a,
                (a, b) => a.min(b),
            };
            if interval > 0 && self.updates.is_multiple_of(interval) {
                let expected = (self.rebuild)(&change.snapshot);
                if self.value != expected {
                    self.cursor
                        .source
                        .mismatch(change.snapshot.revision, "incremental result");
                    self.value = expected;
                }
            }
        }
        &self.value
    }
}
/// Explicitly flushed, coalesced effects. The old resource is disposed
/// before rerunning. A write from the callback is visible on the next flush.
pub struct Effect<T, D, R, F> {
    cursor: Cursor<T, D>,
    resource: Option<R>,
    run: F,
}
impl<T, D, R, F: FnMut(&T) -> R> Effect<T, D, R, F> {
    pub fn new(source: &Live<T, D>, mut run: F) -> Self {
        let (v, cursor) = source.subscribe();
        Self {
            cursor,
            resource: Some(run(&v)),
            run,
        }
    }
    pub fn flush(&mut self) -> bool {
        let Some(change) = self.cursor.poll() else {
            return false;
        };
        self.resource = None;
        self.resource = Some((self.run)(&change.snapshot));
        true
    }
    pub fn resource(&self) -> &R {
        self.resource.as_ref().unwrap()
    }
}

impl<T: 'static, D: 'static, R: 'static, F: FnMut(&T) -> R + 'static> Effect<T, D, R, F> {
    /// Move into a host-owned future. Cancelling the task releases the active
    /// resource and the cursor. The host supplies a yield between rounds.
    pub async fn drive(mut self, mut yield_now: impl FnMut() -> work::LocalTask) {
        loop {
            let change = self.cursor.changed().await;
            self.resource = None;
            self.resource = Some((self.run)(&change.snapshot));
            drop(change);
            yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Barrier, Once};

    /// A commit takes its revision before its value lands. Replay a reader
    /// that numbers the selector between the two, with the writer's lock held.
    #[test]
    fn switch_reports_a_branch_change_numbered_before_its_selector() {
        let graph = Graph::new();
        let text = graph.value("text", 1u32);
        let fallback = graph.value("fallback", 0u32);
        let (source, other) = (text.live(), fallback.live().input());
        let step = Arc::new(Barrier::new(2));
        let gate = step.clone();
        let first = Once::new();
        let branch = source.input();
        let shown = source
            .input()
            .map(move |v| {
                // The reader has pinned the source. Let the writer take its
                // number before this selector takes the next one.
                first.call_once(|| {
                    gate.wait();
                    gate.wait();
                });
                *v == 0
            })
            .switch(move |empty| {
                if *empty {
                    other.clone()
                } else {
                    branch.clone()
                }
            });
        let copy = shown.map(|v| *v);
        std::thread::scope(|scope| {
            // The steps of Writer::publish_with for an observed source.
            let writer = scope.spawn(|| {
                let mut update = source.prepare(2, ());
                step.wait();
                let guard = source.group().write();
                let rev = graph.next();
                step.wait();
                step.wait();
                source.install(rev, &mut update);
                drop(guard);
                update.notify();
                source.0.meta.invalidate();
            });
            let (before, mut observer) = copy.subscribe(&graph);
            step.wait();
            writer.join().unwrap();
            assert_eq!((*before, *shown.snapshot(&graph)), (1, 2));
            let told = observer.poll().map(|v| *v);
            assert_eq!((told, *copy.snapshot(&graph)), (Some(2), 2));
        });
    }
}
