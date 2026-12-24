//! Sources own the retained deltas. The graph accounts their estimated size,
//! without retaining a payload or a strong reference to the source.
use super::*;
pub(super) type Entry<D> = (Revision, Arc<D>, usize);
pub(super) trait History: Send + Sync {
    fn shed(&self, excess: usize);
}
impl<T: Send + Sync, D: Send + Sync> History for Node<T, D> {
    fn shed(&self, mut excess: usize) {
        let mut retired = Vec::new();
        let mut s = self.state.lock();
        while excess > 0
            && let Some(entry) = s.history.pop_front()
        {
            s.floor = entry.0;
            self.release(entry.2);
            excess = excess.saturating_sub(entry.2);
            retired.push(entry);
        }
        self.meta.retained.store(s.history.len(), Relaxed);
        drop(s);
        drop(retired);
    }
}
impl<T, D> Node<T, D> {
    pub(super) fn release(&self, bytes: usize) {
        if bytes != 0 {
            self.meta.bytes.fetch_sub(bytes, Relaxed);
            self.graph.0.bytes.fetch_sub(bytes, Relaxed);
        }
    }
    pub(super) fn retain(&self, bytes: usize) {
        self.meta.bytes.fetch_add(bytes, Relaxed);
        self.graph.0.bytes.fetch_add(bytes, Relaxed);
    }
}
impl Graph {
    pub fn history_bytes(&self) -> usize {
        self.0.bytes.load(Relaxed)
    }
    pub fn set_history_budget(&self, bytes: usize) {
        self.0.budget.store(bytes, Relaxed);
        self.rebalance()
    }
    pub(super) fn rebalance(&self) {
        let budget = self.0.budget.load(Relaxed);
        if self.history_bytes() <= budget {
            return;
        }
        let mut candidates: Vec<_> = self
            .0
            .nodes
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .filter(|m| m.bytes.load(Relaxed) > 0)
            .collect();
        candidates.sort_unstable_by_key(|meta| {
            (
                meta.observers.load(Relaxed),
                meta.revision.load(Relaxed),
                std::cmp::Reverse(meta.bytes.load(Relaxed)),
            )
        });
        for meta in candidates {
            let excess = self.history_bytes().saturating_sub(budget);
            if excess == 0 {
                break;
            }
            if let Some(source) = meta.history.get().and_then(Weak::upgrade) {
                source.shed(excess)
            }
        }
    }
    /// The cost callback runs while preparing a delta, outside all locks.
    /// Include owned heap storage. Reader-held snapshots have separate owners.
    #[track_caller]
    pub fn metered<T: Send + Sync + 'static, D: Send + Sync + 'static>(
        &self,
        name: impl Into<Arc<str>>,
        value: T,
        limit: usize,
        cost: fn(&D) -> usize,
    ) -> Writer<T, D> {
        let w = self.create(name, value, limit, cost);
        if limit != 0 {
            let node: Arc<dyn History> = w.0.0.clone();
            let _ = w.0.0.meta.history.set(Arc::downgrade(&node));
        }
        w
    }
    #[track_caller]
    pub fn source<T: Send + Sync + 'static, D: Send + Sync + 'static>(
        &self,
        name: impl Into<Arc<str>>,
        value: T,
        limit: usize,
    ) -> Writer<T, D> {
        self.metered(name, value, limit, |_| size_of::<D>())
    }
}
