# Derived Values

A **derived value** is computed from other values by a function that you supply. This page covers the three ways to build one, `map`, `join`, and `switch`, the rules for the functions you pass, and the helpers for derived collections. Each Rust example is the body of a `main` function and runs on its own.

## Start from a reader

`Live::input` turns a reader into a `Derived`, the type of every derived value. The result of `input` returns the source's own snapshots, and is the starting point for the other methods. The source's type must be `Send + Sync`, because a derived value can be read from any thread.

A `Derived` is a handle. Cloning it is cheap, and the clones share one cache. A derived value has no writer and no name, and it does not appear in the [inspector](observing.md#inspect-a-graph).

## Compute from one value with `map`

`map` applies a function to one input. Trellis does not run the function when you call `map`. It runs the function when somebody reads the result, keeps the answer, and returns the kept answer until the input changes.

When the function does run, `map` compares the new result with the old one. If they are equal, the derived value keeps its old snapshot, with the old revision. Everything that depends on it then sees no change, and does not run either.

This example counts the words of a document, and counts how often the function runs:

```rust
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use trellis::Graph;

let graph = Graph::new();
let mut text = graph.value("document/text", String::from("one two"));

let runs = Arc::new(AtomicUsize::new(0));
let counter = runs.clone();
let words = text.live().input().map(move |text| {
    counter.fetch_add(1, Relaxed);
    text.split_whitespace().count()
});
let label = words.map(|count| format!("{count} words"));

// Building the derived values ran nothing. Reading twice runs the function once.
assert_eq!(runs.load(Relaxed), 0);
assert_eq!(*label.snapshot(&graph), "2 words");
assert_eq!(*label.snapshot(&graph), "2 words");
assert_eq!(runs.load(Relaxed), 1);

// The text changes and the count does not, so `label` keeps its snapshot.
let before = label.snapshot(&graph);
text.set(String::from("three four"));
let after = label.snapshot(&graph);
assert_eq!(runs.load(Relaxed), 2);
assert_eq!(before.revision, after.revision);
```

`map` needs a result type that implements `PartialEq`. Two variants relax that:

- **`map_by`** takes your own comparison function. Use it to compare by an ID, or with `Arc::ptr_eq`, when a full comparison costs too much.
- **`map_always`** never compares. Every run of the function counts as a change.

## Combine two values with `join`

`join` applies a function to two inputs. The function always receives two versions that existed at the same moment, even while another thread changes both inputs in a transaction.

This example filters a list of files by a search text:

```rust
use trellis::Graph;

let graph = Graph::new();
let files = graph.value("files/all", vec!["main.rs", "lib.rs", "README.md"]);
let mut filter = graph.value("files/filter", String::from(".rs"));

let visible = files
    .live()
    .input()
    .join(&filter.live().input(), |files, filter| {
        files
            .iter()
            .filter(|name| name.contains(filter.as_str()))
            .copied()
            .collect::<Vec<_>>()
    });

assert_eq!(*visible.snapshot(&graph), ["main.rs", "lib.rs"]);
filter.set(String::from("README"));
assert_eq!(*visible.snapshot(&graph), ["README.md"]);
```

Like `map`, `join` compares each new result with the old one, and needs `PartialEq`. To combine three or more values, join the result of one `join` with the next input.

## Choose an input with `switch`

`switch` uses one value to choose which other derived value to read. You give it a function from the selecting value to a `Derived`. Every choice must have the same result type.

Only the chosen branch is an input. A change to a branch that is not chosen reports nothing to watchers, and does not run any function.

This example is a panel with two tabs, where the selected tab decides which list the panel shows:

```rust
use trellis::Graph;

#[derive(Clone, Copy, PartialEq)]
enum Tab {
    Errors,
    Warnings,
}

let graph = Graph::new();
let mut tab = graph.value("panel/tab", Tab::Errors);
let mut errors = graph.value("build/errors", vec!["missing semicolon"]);
let mut warnings = graph.value("build/warnings", vec!["unused import"]);
let (errors_input, warnings_input) = (errors.live().input(), warnings.live().input());

let shown = tab.live().input().switch(move |tab| match tab {
    Tab::Errors => errors_input.clone(),
    Tab::Warnings => warnings_input.clone(),
});
let (first, mut watcher) = shown.subscribe(&graph);
assert_eq!(*first, ["missing semicolon"]);

// The warnings are not selected, so this change reports nothing.
warnings.set(vec!["unused import", "dead code"]);
assert!(watcher.poll().is_none());

tab.set(Tab::Warnings);
assert_eq!(*watcher.poll().unwrap(), ["unused import", "dead code"]);

// The errors are no longer an input.
errors.set(vec![]);
assert!(watcher.poll().is_none());
```

## Read a derived value

A derived value can be read in three ways:

- **`Derived::snapshot`** takes the graph and returns the current snapshot.
- **`Derived::evaluate`** reads it inside `Graph::read`, at the same moment as everything else that the closure reads.
- **`Graph::snapshot_of`** and **`Graph::with`** accept derived values alongside readers.

This example reads a derived value and its source together:

```rust
use trellis::Graph;

let graph = Graph::new();
let text = graph.value("document/text", String::from("one two"));
let text = text.live();
let words = text.input().map(|text| text.split_whitespace().count());

let summary = graph.read(|r| format!("{:?} has {} words", *r.get(&text), *words.evaluate(r)));
assert_eq!(summary, "\"one two\" has 2 words");

let (count, text_now) = graph.snapshot_of((&words, &text));
assert_eq!((*count, text_now.as_str()), (2, "one two"));
```

A transaction cannot read a derived value in version 0.1.0. [Read only through the transaction](values.md#read-only-through-the-transaction) describes what to do instead.

To be told when a derived value changes, call `Derived::subscribe`. [Watching for Changes](observing.md#watch-a-derived-value) describes the result.

## Rules for the functions

The functions that you pass to `map`, `join`, and `switch` must follow these rules:

- **Use only the arguments.** A derived value knows its inputs from how you built it. If the function calls `snapshot()` on some other reader, Trellis does not treat that value as an input. The result is not recomputed when that value changes, and it can mix two moments.
- **Have no side effects.** Trellis can run a function more than once for the same inputs, for example when two threads read at the same time, or when a writer interrupts a read. It discards the results that it does not need.
- **Be `Send + Sync + 'static`.** The function runs on whichever thread reads the value.
- **Do not form a cycle.** A derived value that reads itself panics with `recursive Trellis derivation` or `recursive Trellis switch`.

Trellis holds none of its own locks while it runs your function. A panic in the function reaches the caller that was reading.

## Derived collections

The `trellis::collections` module has three collection types for values: `List`, an ordered list of rows with unique keys, `Map`, and `Set`. [History, Cursors, and Collections](history.md#collections) describes them. A `Derived` of one of those types has extra methods:

| Input | Method | Result |
| --- | --- | --- |
| `Map` | `key(key)` | The entry for one key, as an `Option` |
| `Set` | `contains(key)` | Whether the set holds one key |
| `Set` | `union(&other)` | The union of two sets |
| `List` | `count()` | The number of rows |
| `List` | `map_rows(f)` | A list with `f` applied to every row |
| `List` | `filter_by(&parameter, f)` | The rows for which `f(row, parameter)` is true |
| `List` of `List` | `flatten()` | One list, keyed by the outer and inner keys |
| `List` of `Derived` | `collect_live()` | A list of the rows' current values |

Each method is a `map` or a `join`, so each follows the same rules and compares its results in the same way. A watcher of `key("main.rs")` hears nothing when a different key changes.

This example uses several of them on a list of files:

```rust
use trellis::{
    Graph,
    collections::{List, Map, Set},
};

let graph = Graph::new();
let sizes = graph.value("files/sizes", Map::from([("main.rs", 120u64), ("lib.rs", 80)]));
let open = graph.value("files/open", Set::from(["main.rs"]));
let pinned = graph.value("files/pinned", Set::from(["lib.rs"]));
let files = graph.value(
    "files/list",
    List::keyed(vec![(1, "main.rs"), (2, "lib.rs"), (3, "notes.md")]).unwrap(),
);
let mut filter = graph.value("files/filter", String::from(".rs"));

let main_size = sizes.live().input().key("main.rs");
let tabs = open.live().input().union(&pinned.live().input());
let lib_has_tab = tabs.contains("lib.rs");
let files = files.live().input();
let visible = files.filter_by(&filter.live().input(), |name, filter| {
    name.contains(filter.as_str())
});
let name_lengths = visible.map_rows(|name| name.len());

assert_eq!(*main_size.snapshot(&graph), Some(120));
assert!(*lib_has_tab.snapshot(&graph));
assert_eq!(*files.count().snapshot(&graph), 3);
assert_eq!(visible.snapshot(&graph).rows(), &[(1, "main.rs"), (2, "lib.rs")]);
assert_eq!(name_lengths.snapshot(&graph).rows(), &[(1, 7), (2, 6)]);

filter.set(String::from("notes"));
assert_eq!(visible.snapshot(&graph).rows(), &[(3, "notes.md")]);
```

### Lists whose rows are derived values

`collect_live` is for a list where each row has its own source, such as one value for each open file. The list holds a `Derived` in each row, and `collect_live` produces a list of the rows' current values. Its inputs are the list and the rows that are in the list. When a row is removed, that row's value stops being an input.

This example lists the error count of each file:

```rust
use trellis::{Graph, collections::List};

let graph = Graph::new();
let mut main_errors = graph.value("files/main.rs/errors", 2u32);
let lib_errors = graph.value("files/lib.rs/errors", 0u32);
let mut rows = graph.value(
    "files/rows",
    List::keyed(vec![
        ("main.rs", main_errors.live().input()),
        ("lib.rs", lib_errors.live().input()),
    ])
    .unwrap(),
);

let errors = rows.live().input().collect_live();
let (first, mut watcher) = errors.subscribe(&graph);
assert_eq!(first.rows(), &[("main.rs", 2), ("lib.rs", 0)]);

main_errors.set(3);
assert_eq!(watcher.poll().unwrap().rows(), &[("main.rs", 3), ("lib.rs", 0)]);

// Remove the first row. Its value is no longer an input.
rows.publish(
    List::keyed(vec![("lib.rs", lib_errors.live().input())]).unwrap(),
    (),
);
assert_eq!(watcher.poll().unwrap().rows(), &[("lib.rs", 0)]);
main_errors.set(9);
assert!(watcher.poll().is_none());
```

### Cost of many derived rows

In version 0.1.0, one read that evaluates many `map` or `join` values over different sources takes time in proportion to the square of their number. A `collect_live` list whose rows are `map` or `join` values is the usual case. Rows that are plain `input()` values, as in the example, do not have this cost.

As a rough guide from one x86-64 Linux machine, a change to one row took about 4 ms in a list of 1,000 such rows, and about 50 ms in a list of 3,000. A few hundred rows are fine. Thousands are slow. For a long list, publish the rows as one [source with history](history.md#sources-with-history) and use [`MappedRows`](history.md#map-each-row-once), which does not have this cost.
