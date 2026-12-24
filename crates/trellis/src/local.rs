//! Thread-affine sources. Single-threaded validation and installation contain
//! no application calls, so no group locks are needed. Drafts participate
//! in the same transactions as the owner's shared sources.
use super::*;
use std::{cell::RefCell, rc::Rc};

struct Root<T> {
    graph: Graph,
    meta: Arc<Metadata>,
    current: RefCell<(Revision, Rc<T>)>,
}
impl<T> Drop for Root<T> {
    fn drop(&mut self) {
        self.graph.0.nodes.lock().remove(&self.meta.id);
    }
}
pub struct Local<T>(Rc<Root<T>>);
impl<T> Clone for Local<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
pub struct LocalWriter<T>(Local<T>);
impl Graph {
    #[track_caller]
    pub fn local<T>(&self, name: impl Into<Arc<str>>, value: T) -> LocalWriter<T> {
        LocalWriter(Local(Rc::new(Root {
            graph: self.clone(),
            meta: self.metadata(name.into()),
            current: RefCell::new((0, Rc::new(value))),
        })))
    }
}
impl<T> Local<T> {
    pub fn snapshot(&self) -> Rc<T> {
        self.0.current.borrow().1.clone()
    }
    pub fn revision(&self) -> Revision {
        self.0.current.borrow().0
    }
    pub fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        f(&self.snapshot())
    }
}
impl<T> LocalWriter<T> {
    pub fn live(&self) -> Local<T> {
        self.0.clone()
    }
    pub fn publish(&mut self, value: T) {
        let root = &self.0.0;
        let rev = root.graph.next();
        let old = root.current.replace((rev, Rc::new(value)));
        root.meta.revision.store(rev, Relaxed);
        root.graph.record(&root.meta, rev, 0, None);
        drop(old);
        root.meta.invalidate();
        root.graph.changed();
    }
    pub fn set(&mut self, value: T) -> bool
    where
        T: PartialEq,
    {
        if *self.0.snapshot() == value {
            return false;
        }
        self.publish(value);
        true
    }
}
struct LocalDraft<T> {
    live: Local<T>,
    revision: Revision,
    before: Rc<T>,
    next: Option<Rc<T>>,
}
impl<T: 'static> Draft for LocalDraft<T> {
    fn repin(&self) -> Box<dyn Draft> {
        Box::new(Self {
            live: self.live.clone(),
            revision: self.live.revision(),
            before: self.live.snapshot(),
            next: None,
        })
    }
    fn valid(&self) -> bool {
        self.live.revision() == self.revision
    }
    fn dirty(&self) -> bool {
        self.next.is_some()
    }
    fn install(&mut self, rev: Revision) {
        if let Some(v) = self.next.take() {
            let root = &self.live.0;
            self.next = Some(root.current.replace((rev, v)).1);
            root.meta.revision.store(rev, Relaxed);
            root.graph.record(&root.meta, rev, 0, None);
        }
    }
    fn notify(&self) {
        if self.next.is_some() {
            self.live.0.meta.invalidate()
        }
    }
}
impl Transaction<'_> {
    #[track_caller]
    fn local<T: 'static>(&mut self, s: &Local<T>) -> &mut LocalDraft<T> {
        self.graph.check(&s.0.graph);
        let e = self.slots.entry(s.0.meta.id).or_insert_with(|| {
            Box::new(LocalDraft {
                live: s.clone(),
                revision: s.revision(),
                before: s.snapshot(),
                next: None,
            })
        });
        (e.as_mut() as &mut dyn Any).downcast_mut().unwrap()
    }
    pub fn read_local<T: 'static>(&mut self, s: &Local<T>) -> Rc<T> {
        let d = self.local(s);
        d.next.as_ref().unwrap_or(&d.before).clone()
    }
    pub fn set_local<T: PartialEq + 'static>(&mut self, w: &mut LocalWriter<T>, value: T) {
        let d = self.local(&w.0);
        d.next = (*d.before != value).then(|| Rc::new(value))
    }
}
#[test]
fn local_rollback_and_shared_commit() {
    let g = Graph::new();
    let mut a = g.local("view", Rc::new(42));
    let x = a.live();
    let mut b = g.value("published", 0);
    let old = x.snapshot();
    let mut tx = g.begin();
    tx.set_local(&mut a, Rc::new(1));
    tx.set(&mut b, 1);
    b.set(2);
    assert_eq!(tx.commit(), Err(Conflict));
    assert_eq!(x.snapshot(), old);
    g.transaction(|tx| {
        tx.set_local(&mut a, Rc::new(3));
        tx.set(&mut b, 3);
        Ok(())
    })
    .unwrap();
    assert_eq!(x.revision(), b.snapshot().revision);
    assert_eq!(**old, 42);
}

/// Thread-bound cursor for value sources. All changes since the last read
/// coalesce into one latest snapshot. No Send requirement on the value.
pub struct LocalCursor<T> {
    source: Local<T>,
    seen: Revision,
    key: Id,
    rx: async_channel::Receiver<()>,
}
impl<T> Local<T> {
    pub fn identity(&self) -> usize {
        Rc::as_ptr(&self.0) as usize
    }
    pub fn subscribe(&self) -> (Rc<T>, LocalCursor<T>) {
        let key = self.0.graph.0.next.fetch_add(1, Relaxed);
        let (tx, rx) = async_channel::bounded(1);
        self.0.meta.signals.lock().insert(key, tx);
        self.0.meta.active.fetch_add(1, Relaxed);
        (
            self.snapshot(),
            LocalCursor {
                source: self.clone(),
                key,
                seen: self.revision(),
                rx,
            },
        )
    }
}
impl<T> LocalCursor<T> {
    pub fn poll(&mut self) -> Option<Rc<T>> {
        let rev = self.source.revision();
        if rev == self.seen {
            return None;
        }
        self.seen = rev;
        Some(self.source.snapshot())
    }
    pub async fn changed(&mut self) -> Rc<T> {
        loop {
            if let Some(v) = self.poll() {
                return v;
            }
            self.rx.recv().await.expect("owned signal");
        }
    }
}
impl<T> Drop for LocalCursor<T> {
    fn drop(&mut self) {
        let meta = &self.source.0.meta;
        let sender = meta.signals.lock().remove(&self.key);
        meta.active.fetch_sub(1, Relaxed);
        drop(sender)
    }
}

impl Read<'_, '_> {
    /// Consistent with all shared and local roots in this read, even if a
    /// callback re-enters the owner and publishes while computing the result.
    pub fn local<T: 'static>(&mut self, s: &Local<T>) -> Rc<T> {
        let d = self.tx.local(s);
        if let Some(deps) = &mut self.tracking {
            deps.insert(s.0.meta.id, (s.0.meta.clone(), d.revision));
        }
        d.before.clone()
    }
}
