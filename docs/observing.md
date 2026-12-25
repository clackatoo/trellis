# Watching for Changes

This page covers every way to be told that something changed: cursors, observations, effects, and the monitor. It then covers the inspector, which lists the values in a graph, traces their changes, and checks incremental results. Each Rust example is the body of a `main` function and runs on its own, unless it defines `main` itself.

## Ways to watch

The table lists what you can watch and what you get back:

| To watch | Call | You get | Ways to wait |
| --- | --- | --- | --- |
| One value | `Live::subscribe` | `Cursor` | `poll`, `wait`, `changed` |
| A derived value | `Derived::subscribe` | `Observation` | `poll`, `wait`, `changed` |
| A computation on one thread | `Graph::observe_local` | `LocalObservation` | `snapshot`, `poll`, `changed` |
| A local value | `Local::subscribe` | `LocalCursor` | `poll`, `changed` |
| Any change in the graph | `Graph::monitor` | `Monitor` | `changed` |

Every watcher follows the same rules:

- **`poll`** returns at once, with `None` if nothing has changed.
- **`wait`** blocks the calling thread until a change arrives.
- **`changed`** is a future that resolves when a change arrives. It works on any executor.
- **Changes are combined.** A watcher that was busy while a value changed five times gets one notification, with the latest version. A cursor on a [source with history](history.md#sources-with-history) also gets the five deltas.
- **Dropping the watcher ends the subscription.**

[History, Cursors, and Collections](history.md#cursors) covers cursors. The rest of this page covers the others.

## Watch a derived value

`Derived::subscribe` takes the graph, and returns the current snapshot and an `Observation`. An observation watches exactly the inputs that the last computation read. If a [`switch`](derived.md#choose-an-input-with-switch) changes branch, the observation stops watching the old branch and starts watching the new one.

An observation reports a change only when the derived value has a new revision. A change to an input that leaves the result equal reports nothing.

This example waits on another thread for a build to finish:

```rust
use std::thread;
use trellis::Graph;

let graph = Graph::new();
let mut errors = graph.value("build/errors", 0u32);
let mut finished = graph.value("build/finished", false);
let outcome = errors
    .live()
    .input()
    .join(&finished.live().input(), |errors, finished| {
        finished.then_some(*errors)
    });
let (first, mut watcher) = outcome.subscribe(&graph);
assert_eq!(*first, None);

let waiter = thread::spawn(move || {
    loop {
        // While the build runs, the outcome stays `None` and `wait` does not
        // return.
        if let Some(errors) = *watcher.wait() {
            return errors;
        }
    }
});

errors.set(1);
errors.set(2);
finished.set(true);
assert_eq!(waiter.join().unwrap(), 2);
```

When several threads read one derived value at the same moment, a watcher can occasionally be told of a change whose value equals the previous one. Treat a notification as a reason to look again, and compare the values yourself if a false alarm would be costly.

## Watch a computation on one thread

`Graph::observe_local` takes a closure that reads values through a `Read`, as `Graph::read` does, and returns a `LocalObservation`. The closure can read [local values](values.md#values-that-stay-on-one-thread), shared values, and derived values, and its result does not need to be `Send`. The observation watches whatever the closure read last time.

`LocalObservation::snapshot` returns the current result, and computes it again only if an input has changed. `poll` and `changed` report a new result only when it differs from the old one, by `PartialEq`.

This example shows a summary or the details, depending on a local setting:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut show_details = graph.local("panel/show-details", false);
let summary = graph.value("build/summary", String::from("2 errors"));
let mut details = graph.value("build/details", String::from("main.rs:4: missing semicolon"));
let (show, summary, details_reader) = (show_details.live(), summary.live(), details.live());

let mut text = graph.observe_local(|r| {
    if *r.local(&show) {
        (*r.get(&details_reader)).clone()
    } else {
        (*r.get(&summary)).clone()
    }
});
assert_eq!(*text.snapshot(), "2 errors");

// The closure did not read the details, so this change reports nothing.
details.set(String::from("main.rs:9: unknown name"));
assert!(text.poll().is_none());

show_details.set(true);
assert_eq!(*text.poll().unwrap(), "main.rs:9: unknown name");
```

Like the closure of `Graph::read`, this closure can run more than once, so it must have no side effects.

## Wait in async code

Trellis has no async runtime. The `changed` methods return ordinary futures, and any executor can run them.

This example runs one future on a small executor made from the standard library. In a real program, use the executor that you already have:

```rust
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
};
use trellis::Graph;

/// Wakes the thread that runs the future.
struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
}

/// Runs one future to completion on the calling thread.
fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        thread::park();
    }
}

fn main() {
    let graph = Graph::new();
    let mut percent = graph.value("download/percent", 0u8);
    let (_, mut cursor) = percent.live().subscribe();

    let writer = thread::spawn(move || {
        for done in [25, 50, 100] {
            percent.set(done);
        }
    });

    let last = block_on(async move {
        loop {
            let change = cursor.changed().await;
            if *change.snapshot == 100 {
                return *change.snapshot;
            }
        }
    });
    assert_eq!(last, 100);
    writer.join().unwrap();
}
```

## Run an effect when a value changes

An **effect** is a function with side effects that runs once for the current value, and again after the value changes. `Effect::new` takes a reader and the function. Whatever the function returns is the effect's **resource**: an open file, a registration, a guard. The effect keeps the resource until the next run, and drops the old resource before it runs the function again.

An effect does not run by itself. Call `Effect::flush` at a point that suits your program, such as once in each turn of the event loop. `flush` runs the function if the value has changed since the last run, and returns whether it did. Several changes between two flushes cause one run.

This example opens a preview of the selected file, and closes the previous preview first:

```rust
use std::{cell::RefCell, rc::Rc};
use trellis::{Effect, Graph};

struct Preview {
    path: String,
    log: Rc<RefCell<Vec<String>>>,
}

impl Drop for Preview {
    fn drop(&mut self) {
        self.log.borrow_mut().push(format!("close {}", self.path));
    }
}

let graph = Graph::new();
let mut selected = graph.value("files/selected", String::from("main.rs"));
let log = Rc::new(RefCell::new(vec![]));

let mut preview = Effect::new(&selected.live(), {
    let log = log.clone();
    move |path: &String| {
        log.borrow_mut().push(format!("open {path}"));
        Preview { path: path.clone(), log: log.clone() }
    }
});
assert_eq!(preview.resource().path, "main.rs");

selected.set(String::from("lib.rs"));
selected.set(String::from("notes.md"));
assert!(preview.flush());
assert!(!preview.flush());
assert_eq!(*log.borrow(), ["open main.rs", "close main.rs", "open notes.md"]);
```

An effect can publish values, and a write from the function is visible at the next flush. If an effect writes to the value that it watches, flushing in a loop might never end. `work::flush_budgeted` runs a step up to a set number of times. It returns `Ok` with the number of steps that did something, or `Err` with the limit if every allowed step did something, which means that work might remain. This example lets an effect raise its own input three times:

```rust
use trellis::{Effect, Graph, work::flush_budgeted};

let graph = Graph::new();
let mut level = graph.value("meter/level", 0u32);
let reader = level.live();

let mut raise = Effect::new(&reader, move |now: &u32| {
    if *now < 3 {
        level.set(*now + 1);
    }
});

assert_eq!(flush_budgeted(|| raise.flush(), 10), Ok(3));
assert_eq!(*reader.snapshot(), 3);
```

`Effect::drive` turns an effect into a future that waits for each change and runs the function. Spawn it on the executor of the thread that owns the effect. It takes a closure that returns a future to await between runs, which is the place to yield to the executor. Canceling the task drops the resource and ends the subscription.

## The writer can leave without a signal

In version 0.1.0, a watcher gets no signal when the writer of a value is dropped. `wait` blocks forever, and `changed` never resolves, once nothing can publish again. The value stays readable, with its last version.

If watchers need to know that a value has ended, make the end a value. Publish a final version before the writer goes away, and have each watcher stop when it sees that version. Doing this in `Drop` covers early returns and panics too:

```rust
use std::thread;
use trellis::{Graph, Writer};

/// Owns a download's progress, and publishes `None` when it goes away.
struct Download {
    percent: Writer<Option<u8>>,
}

impl Drop for Download {
    fn drop(&mut self) {
        self.percent.set(None);
    }
}

let graph = Graph::new();
let mut download = Download {
    percent: graph.value("download/percent", Some(0)),
};
let (_, mut cursor) = download.percent.live().subscribe();

let worker = thread::spawn(move || {
    download.percent.set(Some(50));
    // `download` is dropped at the end of this closure.
});

while cursor.wait().snapshot.is_some() {}
worker.join().unwrap();
```

## Inspect a graph

The inspector answers questions about a running graph: which values exist, who watches them, and what changed. It records identifiers, names, revisions, counts, and times. It never records the contents of a value or a delta. Reading from the inspector does not count as watching a value, so it starts no [demand](work.md#demand-and-leases).

`Graph::inspect` returns one `Inspection` for each value, source, and local value that is still alive, in the order of their creation. Derived values have no entry. Each `Inspection` has these fields:

| Field | Meaning |
| --- | --- |
| `id` | The value's number, the same as `Live::id` |
| `name` | The name given at creation |
| `revision` | The revision of the latest version |
| `observers` | The number of cursors and observations that watch the value |
| `retained` | The number of deltas held in history |
| `history_bytes` | The estimated size of those deltas |
| `resets` | How many times a cursor on this value got a reset |
| `location` | The source location that created the value, if capture was on |

A **scope** adds a prefix to names, so that related values group together. `Graph::scope` creates one, `Scope::child` nests another inside it, and `Scope::value` and `Scope::source` create values whose names start with the scope's path. `Graph::capture_locations(true)` makes later values record where they were created.

This example creates two values in scopes and inspects them:

```rust
use trellis::Graph;

let graph = Graph::new();
graph.capture_locations(true);
let build = graph.scope("build");
let mut errors = build.value("errors", 0u32);
let _log = build.child("log").source::<u32, String>("lines", 0, 8);

let (_, _cursor) = errors.live().subscribe();
errors.set(2);

let values = graph.inspect();
assert_eq!(values.len(), 2);
assert_eq!(&*values[0].name, "build/errors");
assert_eq!(values[0].observers, 1);
assert_eq!(values[0].revision, errors.snapshot().revision);
assert!(values[0].location.is_some());
assert_eq!(&*values[1].name, "build/log/lines");
assert_eq!(values[1].observers, 0);
```

### Trace changes

A trace is a bounded record of recent changes. `Graph::trace(limit)` starts recording and keeps the latest `limit` entries. `Graph::traces` returns them, `Graph::tracing` says whether a trace is on, and `Graph::trace(0)` stops recording and frees them. Each `Trace` names the value, the revision it reached, and the number of cursors at that moment.

`Graph::trace_target` restricts the trace to a `Target`:

- **`Target::Graph`** records every value. It is the default.
- **`Target::Scope`** records values under one scope path.
- **`Target::Node`** records one value, by its `id`.
- **`Target::Dependencies`** records a set of values. `Observation::dependencies` and `LocalObservation::dependencies` return the inputs that a watcher depends on, in this form.

A **span** times a piece of work that a change set off. `Live::span` or `Writer::span` starts one, and returns `None` when the trace is off or the value is outside the target, so a span costs almost nothing while the trace is off. Call `Span::running` when the work starts, and `Span::finish` when it ends, with the time that the work spent waiting on something else. The span adds a trace entry with the revision that caused the work and a `Timing`, which splits the total into `queue`, `execution`, and `waiting`.

This example traces one scope and times one piece of work:

```rust
use std::time::Duration;
use trellis::{Graph, Target};

let graph = Graph::new();
let mut errors = graph.scope("build").value("errors", 0u32);
let mut theme = graph.scope("settings").value("theme", "dark");

graph.trace_target(Target::Scope("build".into()), 16);
errors.set(1);
theme.set("light");

let traces = graph.traces();
assert_eq!(traces.len(), 1);
assert_eq!(traces[0].node, errors.live().id());
assert_eq!(traces[0].revision, errors.snapshot().revision);
assert!(theme.span().is_none());

let mut span = errors.span().unwrap();
span.running();
// The work that follows from the change goes here.
span.finish(Duration::ZERO);

let (cause, timing) = graph.traces()[1].span.unwrap();
assert_eq!(cause, errors.snapshot().revision);
assert_eq!(timing.total, timing.queue + timing.execution + timing.waiting);

graph.trace(0);
assert!(graph.traces().is_empty());
```

### Verify incremental results

An incremental consumer is correct only if every delta matches its value and every `apply` function matches its `rebuild` function. Verification checks this while the program runs. `Graph::verify_every(n)` makes each consumer compare its result with a full rebuild on every `n`th update. A value of 1 checks every update, and 0 turns verification off.

When a check fails, the consumer replaces its result with the rebuilt one, and the graph records a `Mismatch` with the value's `id`, the revision, and the name of the check. `Graph::mismatches` returns the latest 32.

This example publishes a delta that does not match its value:

```rust
use trellis::{Graph, Incremental};

let graph = Graph::new();
graph.verify_every(1);
let mut total = graph.source("cart/total", 0u64, 8);
let mut sum = Incremental::new(&total.live(), |total| *total, |sum, added: &u64| *sum += *added);

// The total grows by 5, and the delta claims 2.
total.publish(5, 2u64);
assert_eq!(*sum.get(), 5);

let mismatch = graph.mismatches()[0];
assert_eq!(mismatch.node, total.live().id());
assert_eq!(mismatch.check, "incremental result");
```

Verification covers [`Incremental`](history.md#keep-a-result-up-to-date-from-deltas), [`Computation`](history.md#compute-from-several-sources), and [`Cursor::route`](history.md#share-one-cursor-among-many-consumers) with a `collections::Index`. In version 0.1.0 it does not cover `MappedRows`. `Incremental::verify_every` sets an interval for one consumer. Each check costs a full rebuild, and the rebuild function must give the same result every time, so verification suits tests and debugging.

Incremental code of your own can take part. `Graph::verification_interval` returns the interval, `Writer::sample_verification` says whether the current update is one to check, and `Live::mismatch` records a failed check.

### Watch the whole graph

`Graph::monitor` returns a `Monitor`. Its `changed` future resolves after any value in the graph is published, after a mismatch is recorded, and after the trace settings change. A tool that displays the inspector's output can await the monitor and then call `Graph::inspect` again. A monitor has only the async form.
