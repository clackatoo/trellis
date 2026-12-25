# Trellis

Trellis is a Rust library for reactive values: pieces of program state that other code can read at any time, combine into further values, and be told about when they change. One part of the program owns each value and publishes new versions of it. Any other part, on any thread, can hold a cheap reader.

It is for people who write long-running Rust programs in which several parts watch the same state, such as an editor, a build tool, or a daemon behind a user interface. Without a shared mechanism, each consumer tends to get its own callbacks, locks, and copies. Readers then see half of a change, results are computed that nobody looks at, and background work runs with nobody watching. Trellis gives readers consistent snapshots, changes several values in one transaction, computes derived values only when they are read, and starts work only while somebody watches. The core crate has no GUI code and starts no threads, so a daemon can use it. A second crate lets [GPUI](https://www.gpui.rs/) views read the same values.

Trellis was made for the Clackatoo developer tools.

## Example

This editor publishes a document's text and a word limit. A status line is derived from both, and a watcher is told when the status line changes:

```rust
use trellis::Graph;

fn main() {
    let graph = Graph::new();

    // The editor owns the writers. Everything else gets readers.
    let mut text = graph.value("document/text", String::from("one two"));
    let mut limit = graph.value("document/word-limit", 3usize);

    // Derived values are computed from other values when somebody reads them.
    let words = text
        .live()
        .input()
        .map(|text| text.split_whitespace().count());
    let status = words.join(&limit.live().input(), |words, limit| {
        if words > limit {
            format!("{words} words, {} over the limit", words - limit)
        } else {
            format!("{words} of {limit} words")
        }
    });

    // A status bar watches the result.
    let (first, mut watcher) = status.subscribe(&graph);
    assert_eq!(*first, "2 of 3 words");

    // One transaction changes both values. No reader sees one without the other.
    graph
        .transaction(|tx| {
            tx.set(&mut text, String::from("one two three four"));
            tx.set(&mut limit, 5);
            Ok(())
        })
        .unwrap();
    assert_eq!(*watcher.poll().unwrap(), "4 of 5 words");

    // An edit that leaves the status line the same reports no change.
    text.set(String::from("four three two one"));
    assert!(watcher.poll().is_none());
}
```

## Add it to a project

Trellis is not on crates.io, so add it from GitHub, and replace *commit* with the full ID of the commit you want:

```toml
[dependencies]
trellis = { git = "https://github.com/clackatoo/trellis", rev = "<commit>" }
```

The repository pins its own compiler to Rust 1.100.0 and declares no minimum version. [Using Trellis from GPUI](docs/gpui.md#add-the-dependencies) covers the dependencies of the adapter.

## Main ideas

These terms appear throughout the library:

- A **graph** is a group of values that can be read and changed together. You create it and pass it around. Trellis has no global graph.
- A **value** has one **writer**, held by the part of the program that owns the state, and any number of **readers**.
- A **snapshot** is one immutable version of a value. Its **revision** is the number of the change that produced it.
- A **transaction** changes several values in one step, or fails with a conflict and changes nothing.
- A **derived value** is computed from other values by a function. A **join** combines two values, and a **switch** uses one value to choose which other value to read.
- A **cursor** is one subscriber's place in the history of a value. A **delta** describes one change, and a source with history hands a cursor the deltas that it missed.
- **Demand** starts the work behind a value when the first watcher arrives and stops it when the last one leaves. A **lease** is an explicit claim of that kind.
- The **work helpers** are a priority queue with debouncing, cancellation tokens, and trackers for jobs in progress. They start no threads and no timers.
- The **inspector** lists the values in a graph, traces their changes, and checks incremental results, without recording the contents of any value.

## The two crates

The repository holds two crates, both at version 0.1.0:

- [`crates/trellis`](crates/trellis/README.md) is the core, with everything in the list of main ideas. It has no GUI code.
- [`crates/trellis-gpui`](crates/trellis-gpui/src/lib.rs) is a small adapter that lets GPUI views read Trellis values, and redraws a view when a value that it read changes.

## Documentation

Each page answers a different question:

- [Getting Started](docs/getting-started.md): create a value, read it, derive from it, wait for changes, and change two values together.
- [Values, Snapshots, and Transactions](docs/values.md): read several values at one moment, the rules of transactions, and values that stay on one thread.
- [Derived Values](docs/derived.md): `map`, `join`, `switch`, and derived collections.
- [History, Cursors, and Collections](docs/history.md): sources that record what changed, incremental consumers, and the list, map, and set types.
- [Watching for Changes](docs/observing.md): every way to wait for a change, effects, and the inspector.
- [Demand and Work Helpers](docs/work.md): demand, leases, the scheduler, debouncing, and the trackers for jobs in progress.
- [Using Trellis from GPUI](docs/gpui.md): read values in GPUI views.
- [Design Choices and Limits](docs/design.md): why the API is the way it is, and what it cannot do.

For the reference documentation of every type, run `cargo doc --no-deps -p trellis --open` in a copy of this repository. Most items have no description there, so the pages in `docs/` are the main documentation.

## Status and limits

Trellis is at version 0.1.0. The API is not stable, and a later version can change any part of it. These are the limits most likely to affect you:

- A watcher gets no signal when the writer of a value is dropped. Publish a final value before the writer goes away.
- A transaction can fail only with `Conflict`. It cannot carry an error type of your own, and `Conflict` does not implement `std::error::Error`.
- A transaction checks only the reads made through it. Calling `snapshot()` inside a transaction compiles and is not checked.
- Editing one entry of a collection copies the whole collection.
- A list of derived rows, or a set of cursors on one source with history, works well in the hundreds and is slow in the thousands.
- Trellis is tested on x86-64 Linux only.

[Design Choices and Limits](docs/design.md#limits) has the full list, with ways around the limits where they exist.

## Run the checks

The repository pins its compiler version. Run these commands from the root of the repository to check the core crate:

```sh
cargo fmt --check
cargo test --locked -p trellis
cargo clippy --locked --all-targets -p trellis -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps -p trellis
```

To include the adapter, leave out `-p trellis`. Cargo then builds GPUI, which takes much longer and needs the system libraries that GPUI needs. For these builds, the root `Cargo.toml` takes GPUI from a [fork of GPUI](https://github.com/clackatoo/gpui) at commit `9f9e70dc`.

To measure the cost of the main operations on your own machine, run `cargo run --locked --release -p trellis --example workload`. It prints one line of timings for each operation.

## License

Trellis is available under the terms of either the [MIT license](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE): MIT or Apache-2.0, at your option.
