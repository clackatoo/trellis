# History, Cursors, and Collections

A plain value tells its watchers that it changed, and nothing about how. This page covers sources that also record what changed, the cursors that read those records, and the consumers that use them to update a result without starting over. It ends with the collection types, which compute their own change records. Each Rust example is the body of a `main` function and runs on its own.

## Sources with history

A **delta** is your description of one change: an edit to a text, a line added to a log, a set of keys that changed. A **source with history** is a value that keeps its most recent deltas, so that a subscriber who was busy can catch up from them.

`Graph::source` creates one. It takes a name, the first value, and the **history limit**, which is the largest number of deltas that the source keeps. Its writer has the type `Writer<T, D>`, where `D` is the type of the delta. Both types must be `Send + Sync`.

`Writer::publish` takes the new value and the delta that leads to it. Trellis does not check that the two agree. A delta that does not match its value gives subscribers wrong results, and [verification](observing.md#verify-incremental-results) is the tool for finding that.

## Cursors

A **cursor** is one subscriber's place in the history of one value. `Live::subscribe` returns the current snapshot and a cursor that starts there. Each call to `Cursor::poll` returns `None` if nothing has changed, or a `Change` that brings the subscriber up to date. A `Change` has two fields:

- **`snapshot`** is the latest version of the value.
- **`changes`** is either `Changes::Batch`, with every delta since the cursor's last look, oldest first, or `Changes::Reset`.

`Changes::Reset` means that the deltas are not available, and the subscriber must start again from `snapshot`. Every subscriber must handle it.

This example publishes two edits to a document, and reads both through a cursor:

```rust
use trellis::{Changes, Graph, Writer};

#[derive(Debug, PartialEq)]
enum Edit {
    Insert { at: usize, text: String },
    Delete { at: usize, len: usize },
}

let graph = Graph::new();
let mut text: Writer<String, Edit> = graph.source("document/text", String::from("hello"), 100);
let (first, mut cursor) = text.live().subscribe();
assert_eq!(*first, "hello");

text.publish(
    String::from("hello world"),
    Edit::Insert { at: 5, text: String::from(" world") },
);
text.publish(String::from("world"), Edit::Delete { at: 0, len: 6 });

let change = cursor.poll().unwrap();
assert_eq!(*change.snapshot, "world");
let Changes::Batch(edits) = change.changes else {
    unreachable!("the history holds both edits");
};
assert_eq!(edits.len(), 2);
assert_eq!(*edits[1], Edit::Delete { at: 0, len: 6 });
assert!(cursor.poll().is_none());
```

`Cursor::wait` blocks until a change arrives, and `Cursor::changed` is its async form. [Watching for Changes](observing.md) covers both. Dropping a cursor ends the subscription.

### When a cursor gets a reset

A cursor gets `Changes::Reset` in three cases:

- **The source keeps no history.** A plain value from `Graph::value`, or a source with a limit of 0, gives a reset for every change.
- **The cursor fell too far behind.** The source published more deltas than its limit since the cursor's last look.
- **The graph ran over its memory budget** for history and dropped deltas that the cursor had not read.

After a reset the cursor is up to date, and later changes arrive as deltas again. This example lets a cursor fall behind a source that keeps two deltas:

```rust
use trellis::{Changes, Graph};

let graph = Graph::new();
let mut ticks = graph.source("clock/ticks", 0u64, 2);
let (_, mut cursor) = ticks.live().subscribe();

for count in 1..=3 {
    ticks.publish(count, 1u64);
}
let change = cursor.poll().unwrap();
assert!(matches!(change.changes, Changes::Reset));
assert_eq!(*change.snapshot, 3);

ticks.publish(4, 1);
let change = cursor.poll().unwrap();
assert!(matches!(change.changes, Changes::Batch(deltas) if deltas.len() == 1));

// With no cursor, nobody needs a delta, and this closure does not run.
drop(cursor);
ticks.publish_with(5, || unreachable!("no subscriber"));
```

A source records deltas only while at least one cursor exists, and it drops each delta once every cursor has read it. `Writer::publish_with` takes a closure that builds the delta, and skips the closure when no cursor exists. Use it when a delta is costly to build.

### Limit the memory that history uses

Each graph has a budget for the estimated size of all the deltas that its sources hold. The budget starts at 16 MiB, `Graph::set_history_budget` changes it, and `Graph::history_bytes` returns the current total. When the total goes over the budget, Trellis drops the oldest deltas, starting with the sources that have the fewest cursors. The cursors that had not read those deltas get a reset.

`Graph::source` counts each delta as the size of its type, which leaves out anything the delta holds on the heap. `Graph::metered` takes a function that returns the size of one delta, so that you can count the heap storage too. This example counts the length of each log line, and shows a slow cursor losing its deltas:

```rust
use trellis::{Changes, Graph};

let graph = Graph::new();
graph.set_history_budget(64);
let mut line_count = graph.metered("build/log-lines", 0u32, 1000, String::len);
let (_, mut cursor) = line_count.live().subscribe();

for count in 1..=10 {
    line_count.publish(count, "x".repeat(10));
}
assert!(graph.history_bytes() <= 64);
assert!(matches!(cursor.poll().unwrap().changes, Changes::Reset));
assert_eq!(graph.history_bytes(), 0);
```

The budget covers deltas only. Snapshots that readers hold are not counted.

## Keep a result up to date from deltas

`Incremental` owns a cursor and a result. You give it two functions: `rebuild` computes the result from a whole snapshot, and `apply` updates the result from one delta. `Incremental::get` reads the cursor, applies the new deltas, and returns the result. It calls `rebuild` at the start and after every reset.

Both functions are plain function pointers, so they cannot capture variables. This example counts the error lines of a build log without reading the whole log again for each line:

```rust
use trellis::{Graph, Incremental};

fn is_error(line: &str) -> bool {
    line.starts_with("error")
}

let graph = Graph::new();
let mut log = graph.source("build/log", Vec::<String>::new(), 64);
let mut errors = Incremental::new(
    &log.live(),
    |lines| lines.iter().filter(|line| is_error(line)).count(),
    |count, line: &String| {
        if is_error(line) {
            *count += 1
        }
    },
);

let mut lines = vec![];
for line in ["compiling", "error: missing semicolon", "error: unknown name"] {
    lines.push(line.to_string());
    log.publish(lines.clone(), line.to_string());
}
assert_eq!(*errors.get(), 2);
```

The result is private to the `Incremental`. To publish a result that others can read and watch, use `Graph::incremental`.

## Compute from several sources

`Graph::incremental` builds a `Computation`, which reads one or more cursors and publishes its result as an ordinary value. Pass one cursor, or a pair of cursors, or nested pairs for more, which is what the `Inputs` trait describes. It takes two functions:

- **The rebuild function** computes the result from the snapshots of all the inputs.
- **The step function** receives the previous result, the snapshots, and one `Delta` for each input. `Delta` is `Unchanged`, `Changes` with the deltas, or `Reset`. The function returns `Advance::Replace` with a new result, `Advance::Unchanged`, or `Advance::Rebuild` to have the rebuild function run.

`Graph::incremental` runs the rebuild function once, for the first result. After that, nothing runs until you call `Computation::refresh`. It reads all the inputs at one moment, runs the step function if any input has changed, and returns `true` if it published a new result. `Computation::live` returns a reader of the result.

This example adds up two byte counters:

```rust
use trellis::{Advance, Delta, Graph};

let graph = Graph::new();
let mut sent = graph.source("transfer/sent", 0u64, 16);
let mut received = graph.source("transfer/received", 0u64, 16);

let inputs = (sent.live().subscribe().1, received.live().subscribe().1);
let mut total = graph.incremental(
    "transfer/total",
    inputs,
    |(sent, received)| **sent + **received,
    |previous, _snapshots, (sent, received)| {
        let mut total = *previous;
        for delta in [sent, received] {
            match delta {
                Delta::Unchanged => {}
                Delta::Changes(amounts) => total += amounts.iter().map(|n| **n).sum::<u64>(),
                Delta::Reset => return Advance::Rebuild,
            }
        }
        Advance::Replace(total)
    },
);
let reader = total.live();

sent.publish(10, 10u64);
received.publish(4, 4u64);
assert!(total.refresh());
assert_eq!(*reader.snapshot(), 14);
assert!(!total.refresh());
```

## Collections

The `trellis::collections` module has collection types that compute their own deltas:

- **`List<K, T>`** is an ordered list of rows, each with a unique key.
- **`Map<K, V>`** is the standard `BTreeMap`.
- **`Set<K>`** is the standard `BTreeSet`.
- **`Batch<K>`** is the delta for all three. It lists the keys that were `inserted`, `removed`, and `updated`, and has a `reordered` flag that is true when the rows that stayed changed their order.

Change a collection inside a transaction, with `edit_list`, `edit_map`, or `edit_set`. Each takes the writer and a function from the current collection to the next one, and works out the `Batch` by comparing the two. Several edits to one collection in one transaction produce one `Batch`, which describes the difference between the start and the end.

This example adds a file to a list and reverses the list:

```rust
use trellis::{
    Changes, Graph, Writer,
    collections::{Batch, List},
};

let graph = Graph::new();
let mut files: Writer<List<u32, &str>, Batch<u32>> = graph.source(
    "files/list",
    List::keyed(vec![(1, "main.rs"), (2, "lib.rs")]).unwrap(),
    16,
);
let (_, mut cursor) = files.live().subscribe();

graph
    .transaction(|tx| {
        tx.edit_list(&mut files, |list| {
            let mut rows = list.rows().to_vec();
            rows.push((3, "notes.md"));
            List::keyed(rows).unwrap()
        });
        tx.edit_list(&mut files, |list| list.clone().reverse());
        Ok(())
    })
    .unwrap();

let change = cursor.poll().unwrap();
assert_eq!(
    change.snapshot.rows(),
    &[(3, "notes.md"), (2, "lib.rs"), (1, "main.rs")]
);
let Changes::Batch(batches) = change.changes else {
    unreachable!("the history holds the change");
};
assert_eq!(batches.len(), 1);
assert_eq!(batches[0].inserted, [3]);
assert!(batches[0].reordered);
assert!(batches[0].updated.is_empty() && batches[0].removed.is_empty());
```

Maps and sets work the same way. This example changes one of each in a transaction:

```rust
use trellis::{
    Changes, Graph,
    collections::{Batch, Map, Set},
};

let graph = Graph::new();
let mut sizes = graph.source::<Map<&str, u64>, Batch<&str>>("files/sizes", Map::new(), 16);
let mut open = graph.source::<Set<&str>, Batch<&str>>("files/open", Set::new(), 16);
let (_, mut cursor) = sizes.live().subscribe();

graph
    .transaction(|tx| {
        tx.edit_map(&mut sizes, |sizes| {
            let mut next = sizes.clone();
            next.insert("main.rs", 120);
            next
        });
        tx.edit_set(&mut open, |_| Set::from(["main.rs"]));
        Ok(())
    })
    .unwrap();

let Changes::Batch(batches) = cursor.poll().unwrap().changes else {
    unreachable!("the history holds the change");
};
assert_eq!(batches[0].inserted, ["main.rs"]);
assert!(open.snapshot().contains("main.rs"));
```

A transaction that reads or edits a collection conflicts with any other change to that collection, even a change to a different key.

### Work with lists

`List::keyed` builds a list from rows, and returns a `Duplicate` error if a key repeats. `List::generated` builds a list from values alone, and takes each key from an `Ids` counter, which hands out `ItemId` keys that never repeat.

A `List` is an ordinary value, and the table shows its methods. They work the same inside and outside a derived value:

| Purpose | Methods |
| --- | --- |
| Look at the rows | `rows`, `len`, `is_empty` |
| Change every row and keep the keys | `map`, `filter`, `filter_map` |
| Combine each row with the map entry that has its key | `join` |
| Change the order | `order_by`, `reverse`, `move_to` |
| Keep the first rows | `take`, `top_by` |
| Regroup | `group_by`, `index_by`, `flatten`, `concat` |
| Fold the rows into one result | `reduce` |
| Compare two lists | `changes`, which returns a `Batch` |

`top_by(k, rank)` returns the `k` rows with the smallest rank, in order of rank. It gives the same result as `order_by(rank)` followed by `take(k)`, without sorting the whole list.

### Map each row once

`MappedRows` keeps one mapped result for each row of a list source. `MappedRows::read` brings the results up to date and returns them in the order of the source. It runs your function for rows that were inserted or updated. It does not run the function again for rows that only moved.

This example builds a label for each file, and counts how often the function runs:

```rust
use std::cell::Cell;
use trellis::{
    Graph,
    collections::{Ids, List, MappedRows},
};

let graph = Graph::new();
let mut ids = Ids::default();
let mut files = graph.source(
    "files/list",
    List::generated(&mut ids, ["main.rs", "lib.rs"]),
    16,
);

let runs = Cell::new(0);
let mut labels = MappedRows::new(&files.live(), |name: &&str| {
    runs.set(runs.get() + 1);
    name.to_uppercase()
});
let read = |labels: &mut MappedRows<_, _, String, _>| {
    labels.read().map(|(_, label)| label.clone()).collect::<Vec<_>>()
};
assert_eq!(read(&mut labels), ["MAIN.RS", "LIB.RS"]);
assert_eq!(runs.get(), 2);

// Add a file and reverse the list. The function runs for the added file only.
graph
    .transaction(|tx| {
        tx.edit_list(&mut files, |list| {
            let mut rows = list.rows().to_vec();
            rows.push((ids.fresh(), "notes.md"));
            List::keyed(rows).unwrap().reverse()
        });
        Ok(())
    })
    .unwrap();
assert_eq!(read(&mut labels), ["NOTES.MD", "LIB.RS", "MAIN.RS"]);
assert_eq!(runs.get(), 3);
```

## Share one cursor among many consumers

A screen with a thousand rows should not hold a thousand cursors on the list behind it. `Cursor::route` reads one cursor and tells you which consumers a change affects. You give each consumer a number, and you keep an index that says what each consumer depends on.

Trellis has two kinds of index:

- **`collections::Index`** maps keys to consumers. `observe(key, consumer)` registers an interest, and `forget` removes it. A change to a key marks the consumers of that key. Outside `route`, `Index::affected` returns the consumers of a range of keys, and `Batch::affected` returns the consumers that one batch touches.
- **`Predicates`** holds one test for each consumer. A delta marks every consumer whose test returns true for it.

`route` returns `None` when nothing has changed. Otherwise it returns an `Invalidation` with the latest `snapshot`, the set of consumers that are `dirty`, and a `reset` flag. After a reset, both kinds of index mark every consumer.

This example routes a change to the consumer that shows the changed row:

```rust
use trellis::{
    Graph, Predicates,
    collections::{Batch, Index, List, Set},
};

let graph = Graph::new();
let mut files = graph.source(
    "files/list",
    List::keyed(vec![(1, "main.rs"), (2, "lib.rs")]).unwrap(),
    16,
);
let (_, mut by_key) = files.live().subscribe();
let (_, mut by_test) = files.live().subscribe();

// Consumer 10 shows the row with key 1, and consumer 20 shows key 2.
let mut index = Index::default();
index.observe(1, 10);
index.observe(2, 20);

// Consumer 30 shows row numbers, so it cares about the order alone.
let mut predicates = Predicates::<Batch<i32>>::default();
predicates.observe(30, |batch| batch.reordered);

graph
    .transaction(|tx| {
        tx.edit_list(&mut files, |list| {
            list.map(|name| if *name == "lib.rs" { "library.rs" } else { *name })
        });
        Ok(())
    })
    .unwrap();

let invalidation = by_key.route(&mut index).unwrap();
assert_eq!(invalidation.dirty, Set::from([20]));
assert!(!invalidation.reset);
assert_eq!(invalidation.snapshot.rows()[1], (2, "library.rs"));
assert!(by_test.route(&mut predicates).unwrap().dirty.is_empty());
```

For other kinds of dependency, such as a range of positions in a text, implement the `DependencyIndex` trait. Its `advance` method receives each delta in order and adds the affected consumers to a set. Its `reset` method rebuilds the index from a snapshot.

## Tables that are costly to copy

`collections::Pages` is a growable array that stores its items in pages of a fixed size, 128 items unless you choose another. Cloning it copies the list of pages and none of the items. Changing an item afterward copies that item's page only. It suits a large table that is published often and changed a little each time.

This example changes one item and keeps the older version intact:

```rust
use trellis::collections::Pages;

let mut cells = Pages::<u32, 64>::default();
for n in 0..1000 {
    cells.push(n);
}
let older = cells.clone();
*cells.get_mut(99).unwrap() = 0;

assert_eq!(older.get(99), Some(&99));
assert_eq!(cells.get(99), Some(&0));
assert_eq!(cells.len(), 1000);
```

`Pages` has no edit helper of its own. Publish it through `Graph::source` with a delta type that you define.

## Limits

These limits apply to version 0.1.0. The measurements come from one x86-64 Linux machine, and are rough guides to the scale of each cost:

- **An edit copies the whole collection.** `edit_list`, `edit_map`, and `edit_set` build a complete new collection, and compare it with the old one, even to change one entry. Changing one entry of a map with 10,000 entries took about 0.6 ms, and with 100,000 entries about 6 ms. Lists took about three times as long. `Pages` avoids the copy for tables that fit its shape.
- **A panic in your function loses that change.** `Incremental`, `Computation`, `MappedRows`, and `Effect` move their cursor forward before they call your function. If the function panics, and the program catches the panic and continues, the consumer never applies that change. The result of an `Incremental`, a `Computation`, or a `MappedRows` stays wrong until the next reset. An `Effect` is left with no resource, and `Effect::resource` panics until a later flush succeeds. After such a panic, discard the consumer and create a new one.
- **Many cursors on one source with history are slow.** The cost of reading all of them after one change grows with the square of their number: about 1 ms for 1,000 cursors, and about 250 ms for 10,000. Hundreds are fine. For more, share one cursor with `Cursor::route`.
