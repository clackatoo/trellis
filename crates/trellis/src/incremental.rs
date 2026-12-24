//! A multi-input incremental computation owns its cursors and state. Capture
//! all roots at one cut, then acknowledge deltas only through that cut. A
//! concurrent publication can force a rebuild but cannot enter an older cut.
use super::*;

pub enum Delta<D> {
    Unchanged,
    Changes(Vec<Arc<D>>),
    Reset,
}
pub enum Advance<T> {
    Unchanged,
    Replace(T),
    Rebuild,
}
/// Proof that the input was captured in a validated graph read. Only
/// computations can advance a cursor to a cut, including inside tuples.
pub struct Cut<'a, T>(pub(crate) &'a T);
impl<'a, T> Cut<'a, T> {
    pub fn versions(self) -> &'a T {
        self.0
    }
}
pub trait Inputs {
    type Versions;
    type Deltas;
    fn capture(&self, r: &mut Read<'_, '_>) -> Self::Versions;
    fn advance(&mut self, versions: Cut<'_, Self::Versions>) -> (bool, Self::Deltas);
}
impl<T: 'static, D: 'static> Inputs for Cursor<T, D> {
    type Versions = Snapshot<T>;
    type Deltas = Delta<D>;
    fn capture(&self, r: &mut Read<'_, '_>) -> Self::Versions {
        r.get(&self.source)
    }
    fn advance(&mut self, v: Cut<'_, Snapshot<T>>) -> (bool, Delta<D>) {
        let v = v.versions();
        let source = &self.source;
        let n = &source.0;
        let guard = source.group().read();
        let mut s = n.state.lock();
        let seen = s.watchers[&self.id].seen;
        if seen == v.revision {
            return (false, Delta::Unchanged);
        }
        let delta = if seen > v.revision || s.history.is_empty() || seen < s.floor {
            n.meta.resets.fetch_add(1, Relaxed);
            Delta::Reset
        } else {
            Delta::Changes(
                s.history
                    .iter()
                    .filter(|(rev, ..)| *rev > seen && *rev <= v.revision)
                    .map(|(_, d, _)| d.clone())
                    .collect(),
            )
        };
        s.watchers.get_mut(&self.id).unwrap().seen = v.revision;
        let retired = s.trim(n);
        drop(s);
        drop(guard);
        drop(retired);
        (true, delta)
    }
}
impl<A: Inputs, B: Inputs> Inputs for (A, B) {
    type Versions = (A::Versions, B::Versions);
    type Deltas = (A::Deltas, B::Deltas);
    fn capture(&self, r: &mut Read<'_, '_>) -> Self::Versions {
        (self.0.capture(r), self.1.capture(r))
    }
    fn advance(&mut self, v: Cut<'_, Self::Versions>) -> (bool, Self::Deltas) {
        let v = v.versions();
        let (a, left) = self.0.advance(Cut(&v.0));
        let (b, right) = self.1.advance(Cut(&v.1));
        (a || b, (left, right))
    }
}
/// Unlike a read-retry body, an update runs only after validation. Returning
/// Unchanged preserves the previous output and does not notify observers.
pub struct Computation<I: Inputs, T, F, R> {
    graph: Graph,
    inputs: I,
    output: Writer<T>,
    step: F,
    rebuild: R,
    count: u64,
}
impl Graph {
    pub fn incremental<I: Inputs, T: PartialEq, F, R>(
        &self,
        name: impl Into<Arc<str>>,
        mut inputs: I,
        rebuild: R,
        step: F,
    ) -> Computation<I, T, F, R>
    where
        F: FnMut(&T, &I::Versions, I::Deltas) -> Advance<T>,
        R: Fn(&I::Versions) -> T,
    {
        let versions = self.read(|r| inputs.capture(r));
        inputs.advance(Cut(&versions));
        let output = self.value(name, rebuild(&versions));
        Computation {
            graph: self.clone(),
            inputs,
            output,
            step,
            rebuild,
            count: 0,
        }
    }
}
impl<I: Inputs, T: PartialEq, F, R> Computation<I, T, F, R>
where
    F: FnMut(&T, &I::Versions, I::Deltas) -> Advance<T>,
    R: Fn(&I::Versions) -> T,
{
    pub fn live(&self) -> Live<T> {
        self.output.live()
    }
    pub fn refresh(&mut self) -> bool {
        let versions = self.graph.read(|r| self.inputs.capture(r));
        let (changed, delta) = self.inputs.advance(Cut(&versions));
        if !changed {
            return false;
        }
        let previous = self.output.snapshot();
        let mut next = match (self.step)(&previous, &versions, delta) {
            Advance::Unchanged => None,
            Advance::Replace(v) => Some(v),
            Advance::Rebuild => Some((self.rebuild)(&versions)),
        };
        self.count += 1;
        let interval = self.graph.verification_interval();
        if interval > 0 && self.count.is_multiple_of(interval) {
            let expected = (self.rebuild)(&versions);
            if next.as_ref().unwrap_or(&previous) != &expected {
                self.output
                    .live()
                    .mismatch(previous.revision, "multi-input incremental result");
                next = Some(expected);
            }
        }
        drop(previous);
        next.is_some_and(|v| self.output.set(v))
    }
}
