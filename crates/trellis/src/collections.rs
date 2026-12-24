//! Identity-preserving collection snapshots. Transformations work on these
//! ordinary values, so the same code runs inside and outside a derivation.
use super::*;
use std::{collections::BTreeSet, ops::Range};
pub type Map<K, V> = BTreeMap<K, V>;
pub type Set<K> = BTreeSet<K>;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ItemId(u64);
#[derive(Default)]
pub struct Ids(u64);
impl Ids {
    pub fn fresh(&mut self) -> ItemId {
        self.0 = self.0.checked_add(1).expect("item id exhausted");
        ItemId(self.0)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct List<K, T> {
    rows: Vec<(K, T)>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Duplicate<K>(pub K);
impl<K: Ord + Clone, T> List<K, T> {
    pub fn keyed(rows: Vec<(K, T)>) -> Result<Self, Duplicate<K>> {
        let mut keys = BTreeSet::new();
        for (k, _) in &rows {
            if !keys.insert(k) {
                return Err(Duplicate(k.clone()));
            }
        }
        Ok(Self { rows })
    }
    pub fn rows(&self) -> &[(K, T)] {
        &self.rows
    }
    pub fn filter_map<U>(&self, mut f: impl FnMut(&T) -> Option<U>) -> List<K, U> {
        List {
            rows: self
                .rows
                .iter()
                .filter_map(|(k, v)| Some((k.clone(), f(v)?)))
                .collect(),
        }
    }
    pub fn join<U, V>(&self, other: &Map<K, U>, mut f: impl FnMut(&T, &U) -> V) -> List<K, V> {
        List {
            rows: self
                .rows
                .iter()
                .filter_map(|(k, v)| Some((k.clone(), f(v, other.get(k)?))))
                .collect(),
        }
    }
    pub fn group_by<G: Ord>(self, mut key: impl FnMut(&T) -> G) -> Map<G, Self> {
        let mut groups = Map::new();
        for (id, v) in self.rows {
            groups
                .entry(key(&v))
                .or_insert_with(|| Self { rows: vec![] })
                .rows
                .push((id, v));
        }
        groups
    }
    pub fn order_by<U: Ord>(mut self, mut key: impl FnMut(&T) -> U) -> Self {
        self.rows.sort_by_key(|(_, v)| key(v));
        self
    }
    pub fn reverse(mut self) -> Self {
        self.rows.reverse();
        self
    }
    pub fn take(mut self, count: usize) -> Self {
        self.rows.truncate(count);
        self
    }
    pub fn move_to(&mut self, from: usize, to: usize) {
        let row = self.rows.remove(from);
        self.rows.insert(to, row);
    }
}
impl<K: Clone, I, T> List<K, List<I, T>> {
    pub fn flatten(self) -> List<(K, I), T> {
        List {
            rows: self
                .rows
                .into_iter()
                .flat_map(|(k, l)| l.rows.into_iter().map(move |(i, v)| ((k.clone(), i), v)))
                .collect(),
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Batch<K> {
    pub inserted: Vec<K>,
    pub removed: Vec<K>,
    pub updated: Vec<K>,
    pub reordered: bool,
}
impl<K> Batch<K> {
    pub fn touches(&self, key: &K) -> bool
    where
        K: PartialEq,
    {
        self.inserted.contains(key) || self.removed.contains(key) || self.updated.contains(key)
    }
}
impl<K: Ord + Clone, T: PartialEq> List<K, T> {
    pub fn changes(&self, new: &Self) -> Batch<K> {
        let before: Map<_, _> = self.rows.iter().map(|(k, v)| (k, v)).collect();
        let after: Map<_, _> = new.rows.iter().map(|(k, v)| (k, v)).collect();
        let mut batch = Batch {
            inserted: vec![],
            removed: vec![],
            updated: vec![],
            reordered: false,
        };
        for (k, v) in &new.rows {
            match before.get(k) {
                None => batch.inserted.push(k.clone()),
                Some(prev) if *prev != v => batch.updated.push(k.clone()),
                _ => {}
            }
        }
        for (k, _) in &self.rows {
            if !after.contains_key(k) {
                batch.removed.push(k.clone())
            }
        }
        batch.reordered = self
            .rows
            .iter()
            .map(|(k, _)| k)
            .filter(|k| after.contains_key(k))
            .ne(new
                .rows
                .iter()
                .map(|(k, _)| k)
                .filter(|k| before.contains_key(k)));
        batch
    }
}
impl Transaction<'_> {
    pub fn edit_list<K: Ord + Clone + 'static, T: PartialEq + 'static>(
        &mut self,
        w: &mut Writer<List<K, T>, Batch<K>>,
        f: impl FnOnce(&List<K, T>) -> List<K, T>,
    ) {
        let slot = self.slot(&w.0);
        let next = f(slot.update.as_ref().map_or(&slot.base.value, |u| &u.value));
        slot.update = (*slot.base != next).then(|| {
            let batch = slot.base.changes(&next);
            w.0.prepare(next, batch)
        });
    }
}
/// Sparse index. A selector on a missing key must also see its insertion.
#[derive(Default)]
pub struct Index<K> {
    keys: BTreeMap<K, BTreeSet<Id>>,
}
impl<K: Ord> Index<K> {
    pub fn observe(&mut self, key: K, id: Id) {
        self.keys.entry(key).or_default().insert(id);
    }
    pub fn forget(&mut self, key: &K, id: Id) {
        if let Some(set) = self.keys.get_mut(key) {
            set.remove(&id);
            if set.is_empty() {
                self.keys.remove(key);
            }
        }
    }
    pub fn affected(&self, range: Range<K>) -> BTreeSet<Id> {
        self.keys
            .range(range)
            .flat_map(|(_, ids)| ids.iter().copied())
            .collect()
    }
}
/// Large mutable tables copy only the page directory and touched pages
/// when an explicit snapshot survives. The key space is dense and stable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pages<T, const N: usize = 128> {
    pages: Vec<Arc<Vec<T>>>,
    len: usize,
}
impl<T, const N: usize> Default for Pages<T, N> {
    fn default() -> Self {
        assert!(N != 0);
        Self {
            pages: vec![],
            len: 0,
        }
    }
}
impl<T: Clone, const N: usize> Pages<T, N> {
    pub fn push(&mut self, value: T) {
        if self.len.is_multiple_of(N) {
            self.pages.push(Arc::new(Vec::with_capacity(N)))
        }
        Arc::make_mut(self.pages.last_mut().unwrap()).push(value);
        self.len += 1
    }
    pub fn get(&self, i: usize) -> Option<&T> {
        self.pages.get(i / N)?.get(i % N)
    }
    pub fn get_mut(&mut self, i: usize) -> Option<&mut T> {
        Arc::make_mut(self.pages.get_mut(i / N)?).get_mut(i % N)
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<K: Ord + Clone, T> List<K, T> {
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    pub fn map<U>(&self, mut f: impl FnMut(&T) -> U) -> List<K, U> {
        self.filter_map(|v| Some(f(v)))
    }
    pub fn filter(&self, mut f: impl FnMut(&T) -> bool) -> Self
    where
        T: Clone,
    {
        self.filter_map(|v| f(v).then(|| v.clone()))
    }
    pub fn reduce<S>(&self, initial: S, mut f: impl FnMut(S, &T) -> S) -> S {
        self.rows.iter().fold(initial, |s, (_, value)| f(s, value))
    }
    pub fn index_by<I: Ord + Clone>(
        self,
        mut key: impl FnMut(&T) -> I,
    ) -> Result<Map<I, T>, Duplicate<I>> {
        let mut index = Map::new();
        for (_, v) in self.rows {
            let id = key(&v);
            if index.insert(id.clone(), v).is_some() {
                return Err(Duplicate(id));
            }
        }
        Ok(index)
    }
    pub fn concat(mut self, other: Self) -> Result<Self, Duplicate<K>> {
        self.rows.extend(other.rows);
        Self::keyed(self.rows)
    }
    /// Keep only k elements and use source order to break ties.
    pub fn top_by<U: Ord>(&self, k: usize, mut rank: impl FnMut(&T) -> U) -> Self
    where
        T: Clone,
    {
        let mut top = std::collections::BinaryHeap::new();
        for (i, (_, v)) in self.rows.iter().enumerate() {
            top.push((rank(v), i));
            if top.len() > k {
                top.pop();
            }
        }
        List {
            rows: top
                .into_sorted_vec()
                .into_iter()
                .map(|(_, i)| self.rows[i].clone())
                .collect(),
        }
    }
}
impl<T> List<ItemId, T> {
    pub fn generated(ids: &mut Ids, values: impl IntoIterator<Item = T>) -> Self {
        Self {
            rows: values.into_iter().map(|v| (ids.fresh(), v)).collect(),
        }
    }
}
impl<K: Ord + Clone> Batch<K> {
    fn keys<V: PartialEq>(before: &Map<K, V>, after: &Map<K, V>) -> Self {
        let mut b = Self {
            inserted: vec![],
            removed: vec![],
            updated: vec![],
            reordered: false,
        };
        for (key, value) in after {
            match before.get(key) {
                Some(prior) if prior == value => {}
                Some(_) => b.updated.push(key.clone()),
                None => b.inserted.push(key.clone()),
            }
        }
        b.removed
            .extend(before.keys().filter(|k| !after.contains_key(*k)).cloned());
        b
    }
    pub fn affected(&self, index: &Index<K>) -> Set<Id> {
        self.inserted
            .iter()
            .chain(&self.removed)
            .chain(&self.updated)
            .filter_map(|k| index.keys.get(k))
            .flatten()
            .copied()
            .collect()
    }
}
impl Transaction<'_> {
    pub fn edit_map<K: Ord + Clone + 'static, V: PartialEq + 'static>(
        &mut self,
        w: &mut Writer<Map<K, V>, Batch<K>>,
        f: impl FnOnce(&Map<K, V>) -> Map<K, V>,
    ) {
        let slot = self.slot(&w.0);
        let next = f(slot.update.as_ref().map_or(&slot.base.value, |u| &u.value));
        slot.update = (*slot.base != next).then(|| {
            let batch = Batch::keys(&slot.base, &next);
            w.0.prepare(next, batch)
        });
    }
    pub fn edit_set<K: Ord + Clone + 'static>(
        &mut self,
        w: &mut Writer<Set<K>, Batch<K>>,
        f: impl FnOnce(&Set<K>) -> Set<K>,
    ) {
        let slot = self.slot(&w.0);
        let next = f(slot.update.as_ref().map_or(&slot.base.value, |u| &u.value));
        slot.update = (*slot.base != next).then(|| {
            let batch = Batch {
                inserted: next.difference(&slot.base).cloned().collect(),
                removed: slot.base.difference(&next).cloned().collect(),
                updated: vec![],
                reordered: false,
            };
            w.0.prepare(next, batch)
        })
    }
}
impl<K: Ord + Clone + Send + Sync + 'static, V: Clone + PartialEq + Send + Sync + 'static>
    Derived<Map<K, V>>
{
    pub fn key(&self, key: K) -> Derived<Option<V>> {
        self.map(move |m| m.get(&key).cloned())
    }
}
impl<K: Ord + Clone + Send + Sync + 'static> Derived<Set<K>> {
    pub fn contains(&self, key: K) -> Derived<bool> {
        self.map(move |set| set.contains(&key))
    }
    pub fn union(&self, other: &Self) -> Self {
        self.join(other, |a, b| a.union(b).cloned().collect())
    }
}
impl<K: Ord + Clone + Send + Sync + 'static, T: Send + Sync + 'static> Derived<List<K, T>> {
    pub fn count(&self) -> Derived<usize> {
        self.map(List::len)
    }
    pub fn map_rows<U: Send + Sync + PartialEq + 'static>(
        &self,
        f: impl Fn(&T) -> U + Send + Sync + 'static,
    ) -> Derived<List<K, U>> {
        self.map(move |items| items.map(&f))
    }
    pub fn filter_by<P: Send + Sync + 'static>(
        &self,
        param: &Derived<P>,
        f: impl Fn(&T, &P) -> bool + Send + Sync + 'static,
    ) -> Self
    where
        T: Clone + PartialEq,
    {
        self.join(param, move |items, p| items.filter(|v| f(v, p)))
    }
}
impl<K: Ord + Clone + Send + Sync + 'static, T: Clone + Send + Sync + PartialEq + 'static>
    Derived<List<K, Derived<T>>>
{
    /// Dynamic dependency set equals the current membership. A removed row
    /// stops contributing invalidations on the next successful evaluation.
    pub fn collect_live(&self) -> Derived<List<K, T>> {
        let source = self.clone();
        super::derive::memo(
            move |read| {
                let rows = source.evaluate(read);
                let states = rows.map(|v| v.evaluate(read));
                (rows.revision, states)
            },
            |(rev, states)| {
                (
                    *rev,
                    states
                        .rows
                        .iter()
                        .map(|(_, v)| v.revision)
                        .collect::<Vec<_>>(),
                )
            },
            |(_, states)| states.map(|s| (**s).clone()),
            PartialEq::eq,
        )
    }
}
impl<
    K: Ord + Clone + Send + Sync + 'static,
    I: Ord + Clone + Send + Sync + 'static,
    T: Clone + PartialEq + Send + Sync + 'static,
> Derived<List<K, List<I, T>>>
{
    pub fn flatten(&self) -> Derived<List<(K, I), T>> {
        self.map(|groups| groups.clone().flatten())
    }
}

/// A literal incremental mapping. Retain only mapped output per key, and
/// rebuild on a gap. Reordering does not run the mapping again.
pub struct MappedRows<K, T, U, F> {
    cursor: Cursor<List<K, T>, Batch<K>>,
    mapped: Map<K, U>,
    order: Vec<K>,
    map: F,
}
impl<K: Ord + Clone, T, U, F: Fn(&T) -> U> MappedRows<K, T, U, F> {
    pub fn new(source: &Live<List<K, T>, Batch<K>>, map: F) -> Self {
        let (first, cursor) = source.subscribe();
        let mapped = first
            .rows
            .iter()
            .map(|(k, v)| (k.clone(), map(v)))
            .collect();
        let order = first.rows.iter().map(|(k, _)| k.clone()).collect();
        Self {
            cursor,
            mapped,
            order,
            map,
        }
    }
    pub fn read(&mut self) -> impl ExactSizeIterator<Item = (&K, &U)> {
        if let Some(change) = self.cursor.poll() {
            let mut touched = Set::<K>::new();
            match change.changes {
                Changes::Reset => self.mapped.clear(),
                Changes::Batch(deltas) => {
                    for batch in deltas {
                        for key in &batch.removed {
                            self.mapped.remove(key);
                        }
                        touched.extend(batch.inserted.iter().chain(&batch.updated).cloned());
                    }
                }
            }
            self.order.clear();
            for (key, item) in &change.snapshot.rows {
                self.order.push(key.clone());
                if touched.contains(key) || !self.mapped.contains_key(key) {
                    self.mapped.insert(key.clone(), (self.map)(item));
                }
            }
        }
        self.order.iter().map(|k| (k, &self.mapped[k]))
    }
}

impl<T, K: Ord> DependencyIndex<T, Batch<K>> for Index<K> {
    fn advance(&mut self, batch: &Batch<K>, dirty: &mut Set<Id>) {
        for key in batch
            .inserted
            .iter()
            .chain(&batch.updated)
            .chain(&batch.removed)
        {
            if let Some(ids) = self.keys.get(key) {
                dirty.extend(ids)
            }
        }
    }
    fn reset(&mut self, _: &T, dirty: &mut Set<Id>) {
        dirty.extend(self.keys.values().flatten().copied())
    }
    fn reference(&self, batch: &[Arc<Batch<K>>]) -> Option<Set<Id>> {
        Some(
            self.keys
                .iter()
                .filter(|(key, _)| batch.iter().any(|b| b.touches(key)))
                .flat_map(|(_, ids)| ids.iter().copied())
                .collect(),
        )
    }
}
