//! Subscription tasks are owned by the consuming view. A render pass installs
//! new watches before reading and retires obsolete ones only after commit.
#![forbid(unsafe_code)]
use gpui::{App, Context, Global, Task};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use trellis::{Derived, Graph, Live, Local, Snapshot};

#[derive(Default)]
struct AppGraph(Graph);
impl Global for AppGraph {}
pub fn graph(cx: &mut App) -> Graph {
    cx.default_global::<AppGraph>().0.clone()
}

#[derive(Default)]
pub struct Reads {
    watches: HashMap<usize, Task<()>>,
}
pub struct Pass<'a> {
    prior: &'a mut Reads,
    added: HashMap<usize, Task<()>>,
    seen: HashSet<usize>,
}
impl Reads {
    pub fn begin(&mut self) -> Pass<'_> {
        Pass {
            prior: self,
            added: HashMap::new(),
            seen: HashSet::new(),
        }
    }
}
impl Pass<'_> {
    pub fn commit(self) {
        self.prior.watches.retain(|id, _| self.seen.contains(id));
        self.prior.watches.extend(self.added);
    }
}
pub trait LiveContext {
    fn read_local<T: 'static>(&self, pass: &mut Pass<'_>, source: &Local<T>) -> Rc<T>;
    fn observe_local<T: 'static>(&self, source: &Local<T>) -> (Rc<T>, Task<()>);
    fn read_derived<T: Send + Sync + 'static>(
        &self,
        pass: &mut Pass<'_>,
        graph: &Graph,
        source: &Derived<T>,
    ) -> Snapshot<T>;
    fn observe_derived<T: Send + Sync + 'static>(
        &self,
        graph: &Graph,
        source: &Derived<T>,
    ) -> (Snapshot<T>, Task<()>);
    fn observe_live<T: 'static, D: 'static>(&self, source: &Live<T, D>) -> (Snapshot<T>, Task<()>);
    fn read_live<T: 'static, D: 'static>(
        &self,
        pass: &mut Pass<'_>,
        source: &Live<T, D>,
    ) -> Snapshot<T>;
}
impl<V: 'static> LiveContext for Context<'_, V> {
    fn read_local<T: 'static>(&self, pass: &mut Pass<'_>, source: &Local<T>) -> Rc<T> {
        let key = source.identity();
        if !pass.seen.insert(key) || pass.prior.watches.contains_key(&key) {
            return source.snapshot();
        }
        let (snap, task) = self.observe_local(source);
        pass.added.insert(key, task);
        snap
    }
    fn observe_local<T: 'static>(&self, source: &Local<T>) -> (Rc<T>, Task<()>) {
        let (first, mut cursor) = source.subscribe();
        let task = self.spawn(async move |view, cx| {
            loop {
                drop(cursor.changed().await);
                if view.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
        });
        (first, task)
    }
    fn read_derived<T: Send + Sync + 'static>(
        &self,
        pass: &mut Pass<'_>,
        graph: &Graph,
        source: &Derived<T>,
    ) -> Snapshot<T> {
        let key = source.identity();
        if !pass.seen.insert(key) || pass.prior.watches.contains_key(&key) {
            return source.snapshot(graph);
        }
        let (snap, task) = self.observe_derived(graph, source);
        pass.added.insert(key, task);
        snap
    }
    fn observe_derived<T: Send + Sync + 'static>(
        &self,
        graph: &Graph,
        source: &Derived<T>,
    ) -> (Snapshot<T>, Task<()>) {
        let (first, mut observer) = source.subscribe(graph);
        let task = self.spawn(async move |view, cx| {
            loop {
                drop(observer.changed().await);
                if view.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
        });
        (first, task)
    }
    fn observe_live<T: 'static, D: 'static>(&self, source: &Live<T, D>) -> (Snapshot<T>, Task<()>) {
        let (first, mut cursor) = source.subscribe();
        let task = self.spawn(async move |view, cx| {
            loop {
                drop(cursor.changed().await);
                if view.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
        });
        (first, task)
    }
    fn read_live<T: 'static, D: 'static>(
        &self,
        pass: &mut Pass<'_>,
        source: &Live<T, D>,
    ) -> Snapshot<T> {
        let key = source.identity();
        if !pass.seen.insert(key) || pass.prior.watches.contains_key(&key) {
            return source.snapshot();
        }
        let (snap, task) = self.observe_live(source);
        pass.added.insert(key, task);
        snap
    }
}

pub struct Foreground(pub gpui::ForegroundExecutor);
impl trellis::work::LocalHost for Foreground {
    fn spawn_local(&self, task: trellis::work::LocalTask) {
        self.0.spawn(task).detach()
    }
}
/// Native work uses the application's bounded blocking executor. Long blocking
/// tasks never occupy GPUI's cooperative workers or the foreground thread.
pub struct Background<B> {
    pub executor: gpui::BackgroundExecutor,
    pub blocking: B,
}
impl<B: Fn(Box<dyn FnOnce() + Send>)> trellis::work::Host for Background<B> {
    fn spawn(&self, task: trellis::work::Task) {
        self.executor.spawn(task).detach()
    }
    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send>) {
        (self.blocking)(job)
    }
    fn timer(&self, d: std::time::Duration) -> trellis::work::Task {
        Box::pin(self.executor.timer(d))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui::{
        Entity, IntoElement, Render, StyleRefinement, TestAppContext, Window, div, prelude::*, px,
    };
    struct Child {
        reads: Reads,
        source: Live<u64>,
        factor: Local<Rc<u64>>,
        shown: u64,
    }
    impl Render for Child {
        fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            let mut pass = self.reads.begin();
            self.shown =
                *cx.read_live(&mut pass, &self.source) * **cx.read_local(&mut pass, &self.factor);
            pass.commit();
            div().child(self.shown.to_string())
        }
    }
    struct Root(Entity<Child>);
    impl Render for Root {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                self.0
                    .clone()
                    .cached(StyleRefinement::default().size(px(42.))),
            )
        }
    }
    #[gpui::test]
    fn wakes_cached_child_switches_branches_and_releases_demand(cx: &mut TestAppContext) {
        let g = Graph::new();
        let mut a = g.value("a", 1);
        let mut b = g.value("b", 2);
        let mut factor = g.local("scale", Rc::new(1));
        let child = cx.new(|_| Child {
            reads: Reads::default(),
            source: a.live(),
            factor: factor.live(),
            shown: 0,
        });
        let window = cx.add_window(|_, _| Root(child.clone()));
        let draw = |cx: &mut TestAppContext| {
            cx.update_window(window.into(), |_, window, cx| window.draw(cx).clear(cx))
                .unwrap();
        };
        let shown = |cx: &TestAppContext| child.read_with(cx, |child, _| child.shown);
        draw(cx);
        // Publish before the observation task has been polled.
        std::thread::scope(|s| {
            s.spawn(|| a.set(4));
        });
        cx.run_until_parked();
        draw(cx);
        assert_eq!(shown(cx), 4);
        child.update(cx, |c, cx| {
            c.source = b.live();
            cx.notify()
        });
        draw(cx);
        cx.run_until_parked();
        b.set(7);
        cx.run_until_parked();
        draw(cx);
        assert_eq!(shown(cx), 7);
        assert_eq!(g.inspect()[0].observers, 0);
        factor.set(Rc::new(3));
        cx.run_until_parked();
        draw(cx);
        assert_eq!(shown(cx), 21);
        window
            .update(cx, |_, window, _| window.remove_window())
            .unwrap();
        drop(child);
        // GPUI lets go of what was dropped at the end of its next update.
        cx.update(|_| {});
        cx.run_until_parked();
        assert!(g.inspect().iter().all(|s| s.observers == 0));
    }
}
