# Design Choices and Limits

This page explains the choices that shape Trellis and the reasons for them, and it lists the limits of version 0.1.0. You do not need it to use the library. Read it if you are deciding whether Trellis suits your program, or if you wonder why something is the way it is.

## The writer belongs to the owner of the state

Every value has exactly one writer. `Writer` cannot be cloned, and publishing takes `&mut self`. The part of the program that owns a piece of state holds the writer, and everything else gets readers. You can therefore find every place that changes a value by finding where its writer goes. A program that wants several publishers for one value must share the writer itself, for example behind a mutex or a channel, and that choice is visible in its code.

## The graph is an explicit object

Trellis has no global graph and keeps nothing in thread-local storage. You create a `Graph` and pass it to what needs it. A read or a transaction is consistent within one graph, and a program can have several graphs that know nothing of each other. A test can create a graph of its own, and a library can accept one from its caller.

## Readers get snapshots

A reader never holds a lock on a value. It gets an immutable snapshot behind an `Arc`, and the writer is free to publish the next version at once. A slow reader delays nobody, and it sees one unchanging version for as long as it holds the snapshot.

Trellis uses short internal locks, and it does not call your code while it holds one. The functions of derived values, the closures that build deltas, the start functions of demand, and the destructors of old values all run with no Trellis lock held. Such code can therefore read and publish without a deadlock inside Trellis.

## Reads are checked, not blocked

`Graph::read`, derived values, and transactions do not stop writers while they work. They note the revision of everything they read, and check at the end that those versions still belong together. If a writer got in the way, a read runs again, and a transaction fails with `Conflict`.

The cost is that your closures can run more than once. That is why the closures of `Graph::read`, `Graph::retry`, and derived values must have no side effects, and why transactions have `after_commit` for the effects of a successful attempt.

## A derived value names its inputs

A derived value's inputs are the values that you built it from, or the values that its closure reads through an explicit `Read` argument. Trellis does not track reads through hidden global state. A function cannot gain an input by accident, and you can see the inputs of a derived value where it is built.

Derived values are lazy. Nothing is computed until somebody reads the result, and a result is kept until an input changes. `map` and `join` compare each new result with the old one, so a change that makes no difference stops there.

## A notification is a hint

A watcher is told that something changed, and then looks at the latest version. Notifications carry no data, and several of them combine into one. A watcher that is slow, or that is not running at all, cannot build up a queue of pending messages. It also cannot rely on seeing every intermediate version.

## History is optional and bounded

Subscribers that need to know what changed, and not only that something did, use sources with history. History costs memory, so it has a limit for each source and a budget for each graph, and a source records deltas only while a cursor exists.

Every cursor can receive a reset in place of deltas, and every incremental consumer has a rebuild function. Trellis can therefore drop history at any time without making a result wrong. Dropping history costs a rebuild.

## Work follows demand

A value that is costly to maintain can start its work when the first watcher arrives and stop it when the last one leaves. Reading a snapshot is passive, so a tool that looks at values, such as the inspector, does not start anything.

## The program owns threads and time

Trellis starts no threads, tasks, or timers, and has no async runtime. Its futures run on any executor, and its blocking calls run on the thread that calls them. The scheduler and the other work helpers are data structures that take the current time as an argument. They fit any event loop, and they behave in a test exactly as they do in a running program.

## Diagnostics hold no contents

The inspector records identifiers, names, revisions, counts, and times. It never records a value or a delta, because those can be large or private. Turning diagnostics on does not copy your data anywhere.

## The core stays small and has no GUI code

The core crate depends on two other crates, `parking_lot` and `async-channel`, and it forbids unsafe code. It has no user interface code, so a daemon or a command-line tool can use it. Support for one user interface framework lives in a separate adapter crate, `trellis-gpui`, which also forbids unsafe code.

## Limits

These limits apply to version 0.1.0, and a later version might remove any of them:

- **A watcher gets no signal when a writer is dropped.** `wait` and `changed` never return once nothing can publish. [Publish a final value](observing.md#the-writer-can-leave-without-a-signal) before the writer goes away.
- **A transaction can fail only with `Conflict`.** The body cannot return an error type of your own, `Conflict` does not implement `std::error::Error`, and `Graph::retry` stops at once if the body itself returns `Err(Conflict)`. [Report your own errors](values.md#report-your-own-errors) shows a way around this.
- **A transaction does not check reads that bypass it.** Calling `snapshot()` on a reader or a derived value inside a transaction compiles, and the transaction can then commit a result made from an old version. A transaction has no method that reads a derived value. [Read only through the transaction](values.md#read-only-through-the-transaction).
- **Editing one entry of a collection copies the collection.** One entry of a map with 10,000 entries took about 0.6 ms on one machine. [The limits of collections](history.md#limits) have the other figures.
- **Some costs grow with the square of a count.** This applies to a [list of many derived rows](derived.md#cost-of-many-derived-rows), and to [many cursors on one source with history](history.md#limits). Hundreds are fine. Thousands are slow.
- **A panic in an incremental function loses that change**, if the program catches the panic and continues. [Discard the consumer](history.md#limits) after such a panic.
- **Verification does not cover `MappedRows`.** `Graph::verify_every` [checks the other incremental consumers](observing.md#verify-incremental-results).
- **A debounced job that is submitted again becomes ready 250 ms after its first submission at the latest.** A [`Debounced` delay](work.md#choose-how-repeated-submissions-combine) longer than 250 ms applies in full only to a job that is submitted once.
- **In the GPUI adapter, two separate reads in one view can show two halves of a change for one frame.** [Read related values through one derived value](gpui.md#read-related-values-through-one-derived-value).
- **In the GPUI adapter, a pass that is not committed leaves the view out of date**, with [no warning](gpui.md#limits).
- **Trellis is tested on x86-64 Linux only.**
- **The reference documentation is thin.** `cargo doc` lists every type and method, and most of them have no description yet. These pages are the main documentation.
- **The API is not stable.** A later version can change any of it. Trellis is not on crates.io, so pin the commit that you build against.
