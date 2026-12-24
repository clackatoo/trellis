//! Route one shared cursor to many consumers without allocating a node per
//! row. Routing runs on the consumer, after unlocking the source. Even a
//! change that invalidates no readers can move an index's anchor positions.
use super::*;
use std::collections::BTreeSet;

pub trait DependencyIndex<T, D> {
    /// Apply one change and advance any moving dependencies in source order.
    fn advance(&mut self, change: &D, dirty: &mut BTreeSet<Id>);
    /// After a gap, reconstruct coordinates and invalidate affected readers.
    fn reset(&mut self, snapshot: &T, dirty: &mut BTreeSet<Id>);
    /// Optional independent, conservative check against the pre-batch index.
    /// The result names dependencies that must be invalidated, not all that
    /// could have changed. A false positive in the fast path is acceptable.
    fn reference(&self, _batch: &[Arc<D>]) -> Option<BTreeSet<Id>> {
        None
    }
}

type Predicate<D> = Box<dyn Fn(&D) -> bool + Send + Sync>;
pub struct Predicates<D>(BTreeMap<Id, Predicate<D>>);
impl<D> Default for Predicates<D> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}
impl<D> Predicates<D> {
    pub fn observe(&mut self, id: Id, test: impl Fn(&D) -> bool + Send + Sync + 'static) {
        self.0.insert(id, Box::new(test));
    }
    pub fn forget(&mut self, id: Id) {
        self.0.remove(&id);
    }
}
impl<T, D> DependencyIndex<T, D> for Predicates<D> {
    fn advance(&mut self, change: &D, dirty: &mut BTreeSet<Id>) {
        dirty.extend(
            self.0
                .iter()
                .filter_map(|(&id, test)| test(change).then_some(id)),
        )
    }
    fn reset(&mut self, _: &T, dirty: &mut BTreeSet<Id>) {
        dirty.extend(self.0.keys().copied())
    }
}
pub struct Invalidation<T> {
    pub snapshot: Snapshot<T>,
    pub dirty: BTreeSet<Id>,
    pub reset: bool,
}
impl<T, D> Cursor<T, D> {
    pub fn route(&mut self, index: &mut impl DependencyIndex<T, D>) -> Option<Invalidation<T>> {
        let Change { snapshot, changes } = self.poll()?;
        let mut dirty = BTreeSet::new();
        let reset = match changes {
            Changes::Reset => {
                index.reset(&snapshot, &mut dirty);
                true
            }
            Changes::Batch(batch) => {
                let expected = if self.source.sample_verification() {
                    index.reference(&batch)
                } else {
                    None
                };
                for delta in batch {
                    index.advance(&delta, &mut dirty);
                }
                if let Some(required) = expected
                    && !required.is_subset(&dirty)
                {
                    self.source.mismatch(snapshot.revision, "missed dependency");
                    dirty.extend(required);
                    index.reset(&snapshot, &mut dirty);
                    true
                } else {
                    false
                }
            }
        };
        Some(Invalidation {
            snapshot,
            dirty,
            reset,
        })
    }
}
