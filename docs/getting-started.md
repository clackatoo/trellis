# Getting Started

This page adds Trellis to a project, creates a value, reads it from another part of the program, derives a second value from it, waits for changes on another thread, and changes two values in one step. Each Rust example is the body of a `main` function and runs on its own.

## Add the dependency

Trellis is not on crates.io. Add the package from GitHub to your `Cargo.toml`, and replace *commit* with the full ID of the commit you want to build against:

```toml
[dependencies]
trellis = { git = "https://github.com/clackatoo/trellis", rev = "<commit>" }
```

The repository pins its own compiler to Rust 1.100.0 and declares no minimum version. The code uses the 2024 edition. [Using Trellis from GPUI](gpui.md#add-the-dependencies) covers the second crate, `trellis-gpui`.

## Create a graph and a value

A **graph** is a group of values that can be read and changed together. A program usually has one graph, creates it at startup, and passes it to the parts that need it. Trellis has no global graph.

A **value** is one piece of state in a graph, of any Rust type. Creating a value gives you its **writer**. The writer is the only thing that can change the value, so keep it with the part of the program that owns the state.

This example is a build tool that publishes how many errors the last build found:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut errors = graph.value("build/errors", 0u32);

// `set` publishes a value if it differs from the current one.
assert!(errors.set(3));
assert!(!errors.set(3));

assert_eq!(*errors.snapshot(), 3);
```

The name `"build/errors"` is a label for the [inspector](observing.md#inspect-a-graph). It does not have to be unique.

## Read the value from elsewhere

A **reader** is a cheap handle that can look at a value and cannot change it. Its type is `Live`. Get one from the writer with `live()`, clone it as often as you like, and send it to any thread.

A **snapshot** is one version of a value. It is immutable, so it stays the same however long you hold it, and holding it does not stop the writer from publishing. Each snapshot carries a **revision**, the number of the change that produced it. Revisions count upward across the whole graph, and a value that has never changed has revision 0.

This example reads the count in two ways and shows that an old snapshot keeps its contents:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut errors = graph.value("build/errors", 0u32);
let reader = errors.live();

// A snapshot dereferences to the value.
let before = reader.snapshot();
assert_eq!(*before, 0);
assert_eq!(before.revision, 0);

errors.set(3);

// `read` borrows the current version for the length of one closure.
assert_eq!(reader.read(|count| count + 1), 4);

let after = reader.snapshot();
assert_eq!(*after, 3);
assert!(after.revision > before.revision);
assert_eq!(*before, 0);
```

## Derive one value from others

A **derived value** is computed from other values by a function that you supply. Trellis runs the function when somebody reads the result, keeps the answer, and runs the function again only after an input has changed.

Start from a reader with `input()`. Use `map` to compute from one value, and `join` to combine two. This example builds the text of a status line:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut errors = graph.value("build/errors", 0u32);
let warnings = graph.value("build/warnings", 2u32);

let status = errors
    .live()
    .input()
    .join(&warnings.live().input(), |errors, warnings| {
        if *errors == 0 {
            format!("passed, warnings: {warnings}")
        } else {
            format!("failed, errors: {errors}")
        }
    });

assert_eq!(*status.snapshot(&graph), "passed, warnings: 2");
errors.set(1);
assert_eq!(*status.snapshot(&graph), "failed, errors: 1");
```

[Derived Values](derived.md) covers `map`, `join`, and `switch`, and the rules for the functions you pass to them.

## Wait for changes

To be told when a value changes, subscribe to it. Subscribing to a reader returns the current snapshot and a **cursor**, which remembers the last version that this subscriber saw. `poll` returns at once, `wait` blocks the thread until a change arrives, and `changed` is the async form of `wait`.

In this example a worker thread owns the writer and the main thread waits. The main thread does not see every step. If the worker publishes several times before the main thread wakes, the cursor reports the latest version once:

```rust
use std::thread;
use trellis::Graph;

#[derive(Clone, Debug, PartialEq)]
enum Build {
    Running { finished_steps: u32 },
    Done,
}

let graph = Graph::new();
let mut build = graph.value("build/state", Build::Running { finished_steps: 0 });
let (first, mut cursor) = build.live().subscribe();
assert_eq!(*first, Build::Running { finished_steps: 0 });

let worker = thread::spawn(move || {
    for finished_steps in 1..=3 {
        build.set(Build::Running { finished_steps });
    }
    // Publish a final value, so that the waiting thread knows to stop.
    build.set(Build::Done);
});

loop {
    let change = cursor.wait();
    if *change.snapshot == Build::Done {
        break;
    }
}
worker.join().unwrap();
```

The worker publishes `Build::Done` because a cursor gets no signal when the writer is dropped. Without a final value, `wait` would block forever. [Watching for Changes](observing.md#the-writer-can-leave-without-a-signal) explains this limit.

## Change several values together

A **transaction** changes several values in one step. Every reader sees all of the changes or none of them. If another writer changed one of the values while the transaction was being prepared, the transaction fails with `Conflict` and changes nothing.

This example replaces both counts at the end of a build. The derived total never shows a mixture of the old and new builds:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut errors = graph.value("build/errors", 4u32);
let mut warnings = graph.value("build/warnings", 10u32);
let total = errors
    .live()
    .input()
    .join(&warnings.live().input(), |errors, warnings| errors + warnings);
let (first, mut watcher) = total.subscribe(&graph);
assert_eq!(*first, 14);

graph
    .transaction(|tx| {
        tx.set(&mut errors, 0);
        tx.set(&mut warnings, 1);
        Ok(())
    })
    .unwrap();

// One change arrives, with the final total.
assert_eq!(*watcher.poll().unwrap(), 1);
assert!(watcher.poll().is_none());
```

## Where to go next

Each of the other pages covers one part of the library:

- [Values, Snapshots, and Transactions](values.md): reading several values at one moment, the rules of transactions, and values that stay on one thread.
- [Derived Values](derived.md): `map`, `join`, `switch`, and derived collections.
- [History, Cursors, and Collections](history.md): sources that record what changed, and consumers that update from those records.
- [Watching for Changes](observing.md): every way to wait for a change, effects, and the inspector.
- [Demand and Work Helpers](work.md): starting work only while somebody watches, and the scheduler.
- [Using Trellis from GPUI](gpui.md): reading values in GPUI views.
- [Design Choices and Limits](design.md): why the API is the way it is, and what it cannot do in version 0.1.0.
