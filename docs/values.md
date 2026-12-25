# Values, Snapshots, and Transactions

This page covers the base of Trellis: graphs, values, writers, readers, and snapshots. It then shows how to read several values at one moment, how to change several values in one transaction, and how to keep a value on one thread. Each Rust example is the body of a `main` function and runs on its own, unless it defines `main` itself.

## Graphs

A **graph** is a group of values that can be read and changed together. `Graph::new()` creates one. A `Graph` is a handle, so cloning it is cheap, and every clone refers to the same graph. Pass it to the parts of the program that need it. Trellis keeps no global graph and no per-thread state.

Consistency stops at the edge of a graph. A read or a transaction that names values from two graphs panics with the message `sources belong to different graphs`.

A graph starts no threads. Every function in Trellis runs on the thread that calls it.

## Writers and readers

`Graph::value` creates a **value** and returns its **writer**, of type `Writer`. The writer is the only handle that can change the value. `Writer` cannot be cloned, and its publishing methods take `&mut self`, so the part of the program that holds the writer owns the state.

`Writer::live` returns a **reader**, of type `Live`. A reader can look at the value and subscribe to it, and it cannot change it. Clone readers freely. A reader of a value whose type is `Send + Sync` can move to any thread.

This example publishes a document title in two ways:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut title = graph.value("document/title", String::from("Untitled"));

// `publish` always creates a new version. The second argument describes the
// change, and is `()` for a plain value.
let revision = title.publish(String::from("Notes"), ());
assert_eq!(title.snapshot().revision, revision);

// `set` compares first, and publishes only a value that differs.
assert!(!title.set(String::from("Notes")));
assert_eq!(title.snapshot().revision, revision);

let reader = title.live();
let second_reader = reader.clone();
assert_eq!(*second_reader.snapshot(), "Notes");
```

`set` needs the value's type to implement `PartialEq`. Prefer it to `publish` for plain values, because a value that did not change wakes nobody.

A value's name is a label for the [inspector](observing.md#inspect-a-graph). Names do not have to be unique. `Live::id` returns the number that the inspector uses for the value, of type `Id`, and `Live::graph` returns the graph that the value belongs to.

## Snapshots and revisions

A **snapshot** is one version of a value. `Snapshot` holds the value behind an `Arc`, so cloning a snapshot does not copy the value, and a snapshot dereferences to the value. A snapshot never changes. Holding one keeps that version in memory and does not delay the writer.

A **revision** is the number of the change that produced a version. Its type, `Revision`, is a `u64`. One counter serves the whole graph, so revisions order changes across values. Values that change in the same transaction get the same revision. A value that has never been published has revision 0.

`Live::snapshot` returns the current snapshot. `Live::read` passes the current value to a closure, which suits a short look at a large value.

## Read several values at one moment

Two calls to `snapshot` can straddle a change. If a writer replaces a document's text and its selection between your two calls, you get the old text with the new selection.

`Graph::read` prevents this. It runs your closure, and it returns only a result made from versions that all existed at the same moment. If a writer got in the way, `Graph::read` runs the closure again. The closure must therefore be free of side effects.

This example reads a document's text and selection together:

```rust
use trellis::Graph;

let graph = Graph::new();
let text = graph.value("document/text", String::from("hello world"));
let selection = graph.value("document/selection", 6..11usize);
let (text, selection) = (text.live(), selection.live());

let selected = graph.read(|r| {
    let text = r.get(&text);
    let range = r.get(&selection);
    text[(*range).clone()].to_string()
});
assert_eq!(selected, "world");

// `snapshot_of` returns the snapshots of a fixed set of values.
let (text_now, selection_now) = graph.snapshot_of((&text, &selection));
assert_eq!((text_now.len(), selection_now.end), (11, 11));

// `with` passes such a set to a closure, which it runs once.
let in_bounds = graph.with((&text, &selection), |(text, selection)| {
    selection.end <= text.len()
});
assert!(in_bounds);
```

Use `Graph::read` when the set of values depends on what you find, for example when one value says which other value to read. Use `snapshot_of` and `with` when you know the set in advance. They accept a reader, a [derived value](derived.md), or a pair of those, which is what the `Selection` trait describes. For three or more, nest the pairs: `((&a, &b), &c)`.

## Transactions

A **transaction** stages changes to several values and then commits them in one step. Readers see every change or none. All the values that a transaction changes get the same revision.

`Graph::transaction` runs a closure with a `Transaction`, and commits when the closure returns `Ok`. Inside the closure, use these methods:

- **`get`** returns the value as the transaction would leave it. It returns a staged value if the transaction has one, and the committed value otherwise.
- **`before`** returns the committed snapshot from the moment the transaction first touched the value.
- **`set`** stages a new value. Setting a value back to its committed value removes the staged change.
- **`publish`** stages a new value together with a description of the change, for a [source with history](history.md#sources-with-history).
- **`after_commit`** registers a closure to run once the commit has succeeded.

`set` and `publish` take the writer by `&mut`, so only the owner of a value can change it in a transaction.

This example deletes the selected text and collapses the selection:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut text = graph.value("document/text", String::from("hello world"));
let mut selection = graph.value("document/selection", 6..11usize);
let (text_reader, selection_reader) = (text.live(), selection.live());

let removed = graph
    .transaction(|tx| {
        let range = (*tx.get(&selection_reader)).clone();
        let mut shorter = (*tx.get(&text_reader)).clone();
        let removed: String = shorter.drain(range.clone()).collect();
        tx.set(&mut text, shorter);
        tx.set(&mut selection, range.start..range.start);
        Ok(removed)
    })
    .unwrap();

assert_eq!(removed, "world");
assert_eq!(*text.snapshot(), "hello ");
assert_eq!(*selection.snapshot(), 6..6);
assert_eq!(text.snapshot().revision, selection.snapshot().revision);
```

### Conflicts

A transaction remembers the revision of every value that it reads or stages. At the commit, Trellis checks those revisions. If any of the values has changed since the transaction first touched it, the commit fails with `Conflict` and nothing changes. Reads are checked as well as writes, so a decision that the transaction made from a value it only read cannot be committed after that value has changed.

`Graph::begin` and `Transaction::commit` are the two halves of `Graph::transaction`. Dropping a transaction without committing discards it. This example uses them to show a conflict:

```rust
use trellis::{Conflict, Graph};

let graph = Graph::new();
let mut free_workers = graph.value("jobs/free-workers", 1u32);
let mut running = graph.value("jobs/running", 0u32);
let free = free_workers.live();

let mut tx = graph.begin();
assert_eq!(*tx.get(&free), 1);
tx.set(&mut running, 1);
tx.after_commit(|| unreachable!("this transaction does not commit"));

// Another part of the program takes the last worker first.
free_workers.set(0);

assert_eq!(tx.commit(), Err(Conflict));
assert_eq!(*running.snapshot(), 0);
```

### Try again after a conflict

`Graph::retry` runs a transaction body up to a given number of times, until a commit succeeds. Because the body can run more than once, keep side effects out of it and register them with `after_commit`.

In this example the first attempt conflicts, and the second commits:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut visits = graph.value("site/visits", 10u32);
let mut limit = graph.value("site/limit", 100u32);
let (visits_reader, limit_reader) = (visits.live(), limit.live());

let mut attempts = 0;
let counted = graph.retry(3, |tx| {
    attempts += 1;
    let limit_now = *tx.get(&limit_reader);
    if attempts == 1 {
        // This stands in for another thread that changes the limit during
        // the first attempt.
        limit.set(50);
    }
    let next = (*tx.get(&visits_reader) + 1).min(limit_now);
    tx.set(&mut visits, next);
    Ok(next)
});

assert_eq!(counted, Ok(11));
assert_eq!(attempts, 2);
```

`retry` returns `Err(Conflict)` when every attempt conflicts. It also returns `Err(Conflict)` at once, without trying again, if the body itself returns `Err(Conflict)`.

### Report your own errors

In version 0.1.0, a transaction body can fail only with `Conflict`. It cannot return an error type of your own, and `Conflict` does not implement `std::error::Error`.

To refuse a change for your own reasons, use `Graph::begin`, return your error before the commit, and convert `Conflict` yourself. This function renames a document:

```rust
use trellis::{Graph, Writer};

#[derive(Debug, PartialEq)]
enum RenameError {
    Empty,
    Unchanged,
    Busy,
}

fn rename(
    graph: &Graph,
    title: &mut Writer<String>,
    renames: &mut Writer<u32>,
    name: &str,
) -> Result<(), RenameError> {
    if name.is_empty() {
        return Err(RenameError::Empty);
    }
    let mut tx = graph.begin();
    if *tx.get(&title.live()) == name {
        // Returning drops the transaction, which discards it.
        return Err(RenameError::Unchanged);
    }
    let count = *tx.get(&renames.live());
    tx.set(title, name.to_string());
    tx.set(renames, count + 1);
    tx.commit().map_err(|_| RenameError::Busy)
}

fn main() {
    let graph = Graph::new();
    let mut title = graph.value("document/title", String::from("Untitled"));
    let mut renames = graph.value("document/renames", 0u32);

    assert_eq!(rename(&graph, &mut title, &mut renames, "Notes"), Ok(()));
    assert_eq!(
        rename(&graph, &mut title, &mut renames, "Notes"),
        Err(RenameError::Unchanged)
    );
    assert_eq!(rename(&graph, &mut title, &mut renames, ""), Err(RenameError::Empty));
    assert_eq!((title.snapshot().as_str(), *renames.snapshot()), ("Notes", 1));
}
```

### Read only through the transaction

> [!WARNING]
> A transaction checks only the values that you read through it, with `get`, `before`, or `read_local`. If you call `snapshot()` on a reader or on a derived value inside a transaction, the code compiles, and the commit does not check that read. The transaction can then commit a result made from a version that has since changed.

In version 0.1.0 a transaction has no method that reads a derived value. Read the inputs with `get`, and compute from them with the same function that the derived value uses:

```rust
use trellis::Graph;

fn word_count(text: &str) -> usize {
    text.split_whitespace().count()
}

let graph = Graph::new();
let text = graph.value("document/text", String::from("one two three"));
let mut saved_count = graph.value("document/saved-word-count", 0usize);
let text_reader = text.live();

// Readers outside transactions use the derived value.
let words = text_reader.input().map(|text| word_count(text));

graph
    .transaction(|tx| {
        // The transaction reads the input, and the commit checks that read.
        let count = word_count(&tx.get(&text_reader));
        tx.set(&mut saved_count, count);
        Ok(())
    })
    .unwrap();

assert_eq!(*saved_count.snapshot(), *words.snapshot(&graph));
```

## Values that stay on one thread

Some state belongs to one thread and has a type that cannot cross threads, such as the focus and selection of a user interface. `Graph::local` creates a **local value** for this. Its type does not need to be `Send` or `Sync`, and its writer and readers, `LocalWriter` and `Local`, cannot leave the thread.

A local value joins in with the rest of the graph:

- A transaction changes it with `set_local` and reads it with `read_local`, alongside shared values.
- `Graph::read` reads it with `Read::local`, at the same moment as shared values.
- `Local::subscribe` returns a `LocalCursor`, with `poll` and the async `changed`.

`Local::snapshot` returns an `Rc` of the value, and `Local::revision` returns its revision. This example changes a local value and a shared value in one transaction:

```rust
use trellis::Graph;

let graph = Graph::new();
let mut focused = graph.local("window/focused-pane", String::from("editor"));
let mut open_panes = graph.value("window/open-panes", 1u32);
let (focus, panes) = (focused.live(), open_panes.live());
let (_, mut focus_changes) = focus.subscribe();

graph
    .transaction(|tx| {
        let count = *tx.get(&panes);
        tx.set(&mut open_panes, count + 1);
        tx.set_local(&mut focused, String::from("terminal"));
        Ok(())
    })
    .unwrap();

assert_eq!(*focus.snapshot(), "terminal");
assert_eq!(focus.revision(), panes.snapshot().revision);
assert_eq!(*focus_changes.poll().unwrap(), "terminal");

let label = graph.read(|r| format!("{}, pane 2 of {}", r.local(&focus), *r.get(&panes)));
assert_eq!(label, "terminal, pane 2 of 2");
```

Outside a transaction, `LocalWriter::publish` and `LocalWriter::set` change a local value directly.
