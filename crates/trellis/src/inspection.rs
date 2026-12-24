//! Explicitly targeted, payload-free diagnostics. No live readers are
//! constructed by inspection. Timing starts only when a trace is enabled.
use super::*;
use std::time::{Duration, Instant};
#[derive(Clone, Default)]
pub enum Target {
    #[default]
    Graph,
    Scope(Arc<str>),
    Node(Id),
    Dependencies(std::collections::BTreeSet<Id>),
}
impl Target {
    pub(super) fn accepts(&self, meta: &Metadata) -> bool {
        match self {
            Self::Graph => true,
            Self::Node(id) => meta.id == *id,
            Self::Dependencies(ids) => ids.contains(&meta.id),
            Self::Scope(prefix) => meta
                .name
                .strip_prefix(prefix.as_ref())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/')),
        }
    }
}
pub struct Scope {
    graph: Graph,
    path: String,
}
impl Scope {
    pub fn child(&self, name: &str) -> Self {
        self.graph.scope(format!("{}/{name}", self.path))
    }
    #[track_caller]
    pub fn value<T>(&self, name: &str, initial: T) -> Writer<T> {
        self.graph.value(format!("{}/{name}", self.path), initial)
    }
    #[track_caller]
    pub fn source<T: Send + Sync + 'static, D: Send + Sync + 'static>(
        &self,
        name: &str,
        initial: T,
        history: usize,
    ) -> Writer<T, D> {
        self.graph
            .source(format!("{}/{name}", self.path), initial, history)
    }
}
#[derive(Clone, Copy, Debug, Default)]
pub struct Timing {
    pub queue: Duration,
    pub execution: Duration,
    pub waiting: Duration,
    pub total: Duration,
}
/// Carries the initiating version across host queue and worker boundaries.
pub struct Span {
    graph: Graph,
    meta: Arc<Metadata>,
    cause: Revision,
    start: Instant,
    run: Option<Instant>,
}
impl Span {
    pub fn running(&mut self) {
        self.run.get_or_insert_with(Instant::now);
    }
    pub fn finish(self, waiting: Duration) {
        let end = Instant::now();
        let run = self.run.unwrap_or(end);
        let elapsed = end - run;
        let waiting = waiting.min(elapsed);
        let timing = Timing {
            queue: run - self.start,
            waiting,
            execution: elapsed - waiting,
            total: end - self.start,
        };
        self.graph.record(
            &self.meta,
            self.meta.revision.load(Relaxed),
            self.meta.observers.load(Relaxed),
            Some((self.cause, timing)),
        );
    }
}
impl<T, D> Live<T, D> {
    pub fn span(&self) -> Option<Span> {
        let graph = self.graph();
        if !graph.tracing() || !graph.0.target.read().accepts(&self.0.meta) {
            return None;
        }
        Some(Span {
            graph: graph.clone(),
            meta: self.0.meta.clone(),
            cause: self.0.meta.revision.load(Relaxed),
            start: Instant::now(),
            run: None,
        })
    }
}
impl Graph {
    pub fn scope(&self, path: impl Into<String>) -> Scope {
        Scope {
            graph: self.clone(),
            path: path.into(),
        }
    }
    pub fn capture_locations(&self, on: bool) {
        self.0.locations.store(on, Relaxed)
    }
    pub fn trace_target(&self, target: Target, limit: usize) {
        self.trace(0);
        *self.0.target.write() = target;
        self.trace(limit)
    }
    /// Pass only a validated point-in-time result to the callback, once.
    /// Use read() for dynamic, retry-safe traversal and snapshot_of() for pins.
    pub fn with<S: Selection, R>(&self, s: S, f: impl FnOnce(&S::Output) -> R) -> R {
        let versions = self.snapshot_of(s);
        f(&versions)
    }
}

/// Retain only identities and a static check label. Payloads may be large
/// or private, even when verification was explicitly enabled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mismatch {
    pub node: Id,
    pub revision: Revision,
    pub check: &'static str,
}
impl Graph {
    pub fn mismatches(&self) -> Vec<Mismatch> {
        self.0.failures.lock().iter().copied().collect()
    }
}
impl<T, D> Live<T, D> {
    pub fn mismatch(&self, revision: Revision, check: &'static str) {
        let mut log = self.graph().0.failures.lock();
        if log.len() == 32 {
            log.pop_front();
        }
        log.push_back(Mismatch {
            node: self.id(),
            revision,
            check,
        });
        drop(log);
        self.graph().changed();
    }
}
impl<T, D> Writer<T, D> {
    pub fn span(&self) -> Option<Span> {
        self.0.span()
    }
    pub fn sample_verification(&self) -> bool {
        self.0.sample_verification()
    }
}
impl<T, D> Live<T, D> {
    pub(super) fn sample_verification(&self) -> bool {
        let interval = self.graph().verification_interval();
        interval != 0
            && self
                .0
                .meta
                .samples
                .fetch_add(1, Relaxed)
                .is_multiple_of(interval)
    }
}
impl Span {
    pub fn running_elapsed(&self) -> Duration {
        self.run.map_or(Duration::ZERO, |t| t.elapsed())
    }
}
