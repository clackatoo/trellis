# Trellis

A graph is an explicit consistency boundary. Keep the writer with the domain owner. Pass a cheap reader to anything that needs to observe it. Cross-thread values must meet Rust's actual thread-safety bounds. `Graph::local` supports thread-affine values and can participate in the same transaction as shared data.

```rust
use trellis::Graph;
let graph = Graph::new();
let mut price = graph.value("price", 5u64);
let mut quantity = graph.value("quantity", 2u64);
let total = price.live().input().join(&quantity.live().input(), |p, q| p * q);
let (before, mut observer) = total.subscribe(&graph);
graph.transaction(|tx| {
    tx.set(&mut price, 4);
    tx.set(&mut quantity, 3);
    Ok(())
}).unwrap();
assert_eq!(*before, 10);
assert_eq!(*observer.poll().unwrap(), 12);
assert!(observer.poll().is_none());
```

`Live::read` pins a single version during a callback. `Graph::read` validates a dynamically selected set and can rerun the closure. Use `Graph::with` to run a callback once after validation. Use `snapshot_of` to retain selected roots. A `Snapshot` holds an owned root and revision. A cursor retains only its place in the change history.

Explicit transactions prepare private successors. `tx.before` reads the committed base and `tx.get` sees prior staged writes. `tx.publish` takes the final change relative to the committed base. Collection helpers compute this batch from the before and after collections. Validation covers the full roots read, including missing keys and order, so unrelated writes to one collection can conflict. Only retry a pure body. Use `after_commit` for successful-attempt side effects.

```rust
use trellis::{Graph, Changes};
let graph = Graph::new();
let mut frames = graph.source("preview", 0u64, 1);
let (first, mut cursor) = frames.live().subscribe();
frames.publish(1, "first change");
frames.publish(2, "second change");
let current = cursor.poll().unwrap();
assert!(matches!(current.changes, Changes::Reset));
assert_eq!((*first, *current.snapshot), (0, 2));
```

Cursor changes converge on the latest snapshot. `Reset` requires a rebuild. Meter deltas with owned heap data using `Graph::metered`. The soft graph budget excludes independently held snapshots. Use `Cursor::route` with `Predicates`, `collections::Index` or a domain-specific `DependencyIndex` to fan out a single subscription. Register order dependencies separately from keyed membership. A moving range index must transform anchors on every change and reconstruct them on reset.

`Derived::switch` follows only the selected branch. Shared observations and `Graph::observe_local` update subscriptions after a validated read. Use `Graph::incremental` with a cursor or nested pairs of cursors and an independent rebuild function. Refresh explicitly from the host. An effect owns its current resource until it reruns or drops. Run effects after publication and use a flush budget to diagnose cycles. Host code owns executors and timers. Priority changes apply to queued jobs. Use `pop_if` to enforce idle eligibility independently of numeric priority.

Inspection creates no graph demand. `trace_target` bounds metadata recording. `verify_every` enables sampled or full deterministic checks. Corrected incremental mismatches appear in `mismatches()`. Payloads stay outside diagnostics.
