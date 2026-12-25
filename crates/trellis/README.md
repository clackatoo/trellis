# Trellis

Trellis is a library of reactive values: pieces of program state that other code can read at any time, combine into further values, and be told about when they change. This crate is the core. It has no GUI code and starts no threads, so a daemon can use it as well as a desktop program. The [`trellis-gpui`](https://github.com/clackatoo/trellis/blob/main/docs/gpui.md) crate connects it to GPUI views.

The [repository's README](https://github.com/clackatoo/trellis#readme) introduces the library and shows how to add it to a project. This page is an overview of the core crate.

## Values, derived values, and transactions

A `Graph` holds values. Creating a value returns its `Writer`, which stays with the part of the program that owns the state. `Writer::live` returns a `Live`, a cheap reader that any other part can hold. A `Derived` value is computed from other values, when somebody reads it.

This example derives a total from a price and a quantity, and changes both in one transaction. The watcher sees one change, and never a total made from the new price and the old quantity:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut price = graph.value("order/price", 5u64);
let mut quantity = graph.value("order/quantity", 2u64);

let total = price
    .live()
    .input()
    .join(&quantity.live().input(), |price, quantity| price * quantity);
let (before, mut watcher) = total.subscribe(&graph);
assert_eq!(*before, 10);

graph
    .transaction(|tx| {
        tx.set(&mut price, 4);
        tx.set(&mut quantity, 3);
        Ok(())
    })
    .unwrap();

assert_eq!(*watcher.poll().unwrap(), 12);
assert!(watcher.poll().is_none());
```

## Deltas and cursors

A source created with `Graph::source` also records a description of each change, called a delta, up to a limit that you set. A `Cursor` is one subscriber's place in that record. Polling a cursor returns the latest snapshot, with either the deltas that the subscriber missed or `Changes::Reset`, which tells the subscriber to start again from the snapshot.

This example keeps two deltas. A cursor that reads in time gets them. A cursor that falls three changes behind gets a reset:

```rust
use trellis::{Changes, Graph};

let graph = Graph::new();
let mut frames = graph.source("preview/frames", 0u64, 2);
let (first, mut cursor) = frames.live().subscribe();
assert_eq!(*first, 0);

frames.publish(1, "first change");
frames.publish(2, "second change");
let change = cursor.poll().unwrap();
assert_eq!(*change.snapshot, 2);
assert!(matches!(change.changes, Changes::Batch(deltas) if deltas.len() == 2));

for frame in 3..=5 {
    frames.publish(frame, "another change");
}
let change = cursor.poll().unwrap();
assert_eq!(*change.snapshot, 5);
assert!(matches!(change.changes, Changes::Reset));
```

## What the crate contains

The table lists each part of the crate, its main items, and the page that explains it:

| Part | Main items | Guide |
| --- | --- | --- |
| Values and snapshots | `Graph`, `Writer`, `Live`, `Snapshot`, `Graph::read` | [Values, Snapshots, and Transactions](https://github.com/clackatoo/trellis/blob/main/docs/values.md) |
| Transactions | `Graph::transaction`, `Transaction`, `Conflict`, `Graph::retry` | [Transactions](https://github.com/clackatoo/trellis/blob/main/docs/values.md#transactions) |
| Values on one thread | `Graph::local`, `LocalWriter`, `Local`, `LocalCursor` | [Values that stay on one thread](https://github.com/clackatoo/trellis/blob/main/docs/values.md#values-that-stay-on-one-thread) |
| Derived values | `Derived`, with `map`, `join`, and `switch` | [Derived Values](https://github.com/clackatoo/trellis/blob/main/docs/derived.md) |
| History | `Graph::source`, `Graph::metered`, `Cursor`, `Change`, `Changes` | [History, Cursors, and Collections](https://github.com/clackatoo/trellis/blob/main/docs/history.md) |
| Incremental results | `Incremental`, `Graph::incremental`, `Computation`, `Cursor::route` | [Keep a result up to date from deltas](https://github.com/clackatoo/trellis/blob/main/docs/history.md#keep-a-result-up-to-date-from-deltas) |
| Collections | `collections::List`, `Map`, `Set`, `Batch`, `MappedRows`, `Pages` | [Collections](https://github.com/clackatoo/trellis/blob/main/docs/history.md#collections) |
| Watching | `Observation`, `LocalObservation`, `Effect`, `Monitor` | [Watching for Changes](https://github.com/clackatoo/trellis/blob/main/docs/observing.md) |
| Inspector | `Graph::inspect`, `Scope`, `Graph::trace`, `Span`, `Graph::verify_every` | [Inspect a graph](https://github.com/clackatoo/trellis/blob/main/docs/observing.md#inspect-a-graph) |
| Demand | `Demand`, `Lease`, `Writer::on_demand` | [Demand and leases](https://github.com/clackatoo/trellis/blob/main/docs/work.md#demand-and-leases) |
| Work helpers | `work::Scheduler`, `Cancel`, `Work`, `Flights`, `SerialLatest` | [Demand and Work Helpers](https://github.com/clackatoo/trellis/blob/main/docs/work.md#the-scheduler) |

[Getting Started](https://github.com/clackatoo/trellis/blob/main/docs/getting-started.md) is the place to begin.

## Status and license

The crate is at version 0.1.0 and is not on crates.io. Its API is not stable. [Design Choices and Limits](https://github.com/clackatoo/trellis/blob/main/docs/design.md#limits) lists what it cannot do in this version. It is tested on x86-64 Linux only.

Trellis is available under the terms of either the [MIT license](https://github.com/clackatoo/trellis/blob/main/LICENSE-MIT) or the [Apache License, Version 2.0](https://github.com/clackatoo/trellis/blob/main/LICENSE-APACHE): MIT or Apache-2.0, at your option.

## Design

The crate keeps to a few rules. A value changes only when its writer publishes, and the writer belongs to the part of the program that owns the state. Nothing is computed, and no background work starts, until somebody asks for the result. A graph is the boundary of consistency: reads and transactions are consistent within one graph. The crate has no global graph, no runtime, and no worker threads. [Design Choices and Limits](https://github.com/clackatoo/trellis/blob/main/docs/design.md) gives the reasons.
