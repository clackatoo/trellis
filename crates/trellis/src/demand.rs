//! One shared resource for any number of observed roots and explicit leases.
//! Acquisition and teardown may reenter the graph. Neither runs under a lock.
use super::*;
type Resource = Box<dyn Send>;
#[derive(Default)]
struct State {
    count: usize,
    changing: bool,
    resource: Option<Resource>,
}
struct Group {
    start: Box<dyn Fn() -> Resource + Send + Sync>,
    state: Mutex<State>,
}

#[derive(Clone)]
pub struct Demand(Arc<Group>);

#[must_use = "dropping the lease releases this interest"]
pub struct Lease(Demand);

impl Demand {
    pub fn new<R: Send + 'static>(start: impl Fn() -> R + Send + Sync + 'static) -> Self {
        Self(Arc::new(Group {
            start: Box::new(move || Box::new(start())),
            state: Mutex::default(),
        }))
    }

    pub fn acquire(&self) -> Lease {
        let lease = Lease(self.clone());
        self.change(true);
        lease
    }

    fn change(&self, add: bool) {
        let mut state = self.0.state.lock();
        if add {
            state.count += 1
        } else {
            state.count -= 1
        }
        if state.changing {
            return;
        }
        while (state.count != 0) != state.resource.is_some() {
            state.changing = true;
            let old = state.resource.take();
            drop(state);
            // Restore transition ownership even if a user callback unwinds.
            struct Transition<'a>(&'a Group);
            impl Drop for Transition<'_> {
                fn drop(&mut self) {
                    self.0.state.lock().changing = false;
                }
            }
            let guard = Transition(&self.0);
            let new = if let Some(old) = old {
                drop(old);
                None
            } else {
                Some((self.0.start)())
            };
            state = self.0.state.lock();
            std::mem::forget(guard);
            state.resource = new;
            state.changing = false;
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.change(false);
    }
}
impl<T, D> Writer<T, D> {
    /// Set up before handing out readers. Cloning or sampling a reader is passive.
    pub fn with_demand(self, demand: &Demand) -> Self {
        // A subscription takes its lease when it is made, so one made before
        // now would hold none. Count readers only: a source that keeps
        // history also has the graph's weak reference, which is not a reader.
        assert!(
            Arc::strong_count(&self.0.0) == 1,
            "install demand before sharing the writer"
        );
        self.0
            .0
            .meta
            .demand
            .set(demand.clone())
            .unwrap_or_else(|_| panic!("demand already set"));
        self
    }
    pub fn on_demand<R: Send + 'static>(
        self,
        start: impl Fn() -> R + Send + Sync + 'static,
    ) -> Self {
        self.with_demand(&Demand::new(start))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Count(Arc<AtomicUsize>);
    impl Drop for Count {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }
    #[test]
    fn explicit_and_observed_interests_share_a_lease() {
        let graph = Graph::new();
        let n = Arc::new(AtomicUsize::new(0));
        let demand = Demand::new({
            let n = n.clone();
            move || {
                n.fetch_add(1, Relaxed);
                Count(n.clone())
            }
        });
        let a = graph.value("results", 4).with_demand(&demand);
        let b = graph.value("progress", 3).with_demand(&demand);
        let _snapshot = a.live().snapshot();
        assert_eq!(n.load(Relaxed), 0);
        let (_, reader) = a.live().subscribe();
        let (_, obs) = b.live().input().subscribe(&graph);
        let lease = demand.acquire();
        assert_eq!(n.load(Relaxed), 1);
        drop((reader, lease));
        assert_eq!(n.load(Relaxed), 1);
        drop(obs);
        assert_eq!(n.load(Relaxed), 0);
    }
    #[test]
    fn a_source_that_keeps_history_takes_demand_like_a_plain_value() {
        let graph = Graph::new();
        let n = Arc::new(AtomicUsize::new(0));
        let demand = Demand::new({
            let n = n.clone();
            move || {
                n.fetch_add(1, Relaxed);
                Count(n.clone())
            }
        });
        let mut a = graph.source("results", 4, 2).with_demand(&demand);
        let b = graph
            .scope("job")
            .source::<_, ()>("progress", 3, 2)
            .with_demand(&demand);
        let _snapshot = a.live().snapshot();
        assert_eq!(n.load(Relaxed), 0);
        let (_, mut reader) = a.live().subscribe();
        let (_, obs) = b.live().input().subscribe(&graph);
        let lease = demand.acquire();
        assert_eq!(n.load(Relaxed), 1);
        // The history still reaches a cursor, and the graph can still shed it.
        a.publish(5, 1);
        assert!(matches!(reader.poll().unwrap().changes, Changes::Batch(d) if *d[0] == 1));
        a.publish(6, 1);
        graph.set_history_budget(0);
        assert!(matches!(reader.poll().unwrap().changes, Changes::Reset));
        drop((reader, lease));
        assert_eq!(n.load(Relaxed), 1);
        drop(obs);
        assert_eq!(n.load(Relaxed), 0);
    }
    #[test]
    #[should_panic(expected = "install demand before sharing the writer")]
    fn demand_comes_before_a_plain_value_has_readers() {
        let writer = Graph::new().value("results", 4);
        let _reader = writer.live();
        let _ = writer.on_demand(|| ());
    }
    #[test]
    #[should_panic(expected = "install demand before sharing the writer")]
    fn demand_comes_before_a_source_with_history_has_readers() {
        let writer = Graph::new().source::<_, ()>("results", 4, 2);
        let _reader = writer.live();
        let _ = writer.on_demand(|| ());
    }
    #[test]
    fn acquisition_can_publish() {
        let graph = Graph::new();
        let other = Mutex::new(graph.value("other", 0));
        let reader = other.lock().live();
        let a = graph
            .value("results", 1)
            .on_demand(move || other.lock().publish(1, ()));
        let _subscription = a.live().subscribe();
        assert_eq!(*reader.snapshot(), 1);
    }
}
