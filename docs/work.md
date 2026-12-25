# Demand and Work Helpers

This page covers two things. **Demand** starts the work behind a value when the first watcher arrives, and stops it when the last one leaves. The **work helpers** in `trellis::work` are small data structures for deciding what to run next: a priority queue with debouncing, cancellation tokens, and trackers for jobs in progress. None of them starts a thread, a task, or a timer. Your program owns those, and it tells the helpers what time it is. Each Rust example is the body of a `main` function and runs on its own.

## Demand and leases

Some values cost something to keep up to date: a watcher on a directory, a connection to a server, a search that runs in the background. Demand ties that cost to interest. You supply a start function. Trellis calls it when interest in the value goes from none to some, and keeps whatever the function returns. When the last interest goes away, Trellis drops that returned resource, and the resource's `Drop` stops the work.

Three things count as interest:

- A cursor on the value, from `Live::subscribe`.
- An [observation](observing.md#watch-a-derived-value) whose inputs include the value.
- A **lease**, which is an explicit claim that you take with `Demand::acquire` and release by dropping it.

Reading a snapshot does not count, and neither does holding a reader.

`Writer::on_demand` attaches a start function to one value. Call it when you create the value, before you hand out readers. The call panics if a reader of the value already exists. This example stands a flag in for a directory watcher:

```rust
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use trellis::Graph;

/// Stands in for a directory watcher that runs for as long as it exists.
struct DirectoryWatcher(Arc<AtomicUsize>);

impl Drop for DirectoryWatcher {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

let graph = Graph::new();
let running = Arc::new(AtomicUsize::new(0));
let starts = Arc::new(AtomicUsize::new(0));

let files = graph.value("files/list", Vec::<String>::new()).on_demand({
    let (running, starts) = (running.clone(), starts.clone());
    move || {
        starts.fetch_add(1, Relaxed);
        running.fetch_add(1, Relaxed);
        DirectoryWatcher(running.clone())
    }
});
let reader = files.live();

// Looking at the value starts nothing.
assert!(reader.snapshot().is_empty());
assert_eq!(running.load(Relaxed), 0);

// The first watcher starts the work. A second one shares it.
let (_, cursor) = reader.subscribe();
let (_, observation) = reader.input().map(Vec::len).subscribe(&graph);
assert_eq!((running.load(Relaxed), starts.load(Relaxed)), (1, 1));

// The work stops when the last watcher leaves, and starts again on return.
drop(cursor);
assert_eq!(running.load(Relaxed), 1);
drop(observation);
assert_eq!(running.load(Relaxed), 0);
let (_, _cursor) = reader.subscribe();
assert_eq!((running.load(Relaxed), starts.load(Relaxed)), (1, 2));
```

The start function does not receive the writer. It usually tells the owner of the writer to begin, for example by sending a message, and returns a guard that tells the owner to stop. Trellis holds none of its locks while the start function or the guard's `Drop` runs, so both can publish values.

### Share one resource between several values

A `Demand` is the shared form. Create it with `Demand::new`, and attach it to each value with `Writer::with_demand`. Interest in any of the values keeps the one resource alive. `Demand::acquire` returns a `Lease`, which holds the resource without watching anything.

This example gives a search's results and its progress one shared demand:

```rust
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use trellis::{Demand, Graph};

/// Stands in for a search that runs for as long as it exists.
struct Search(Arc<AtomicBool>);

impl Drop for Search {
    fn drop(&mut self) {
        self.0.store(false, Relaxed);
    }
}

let graph = Graph::new();
let searching = Arc::new(AtomicBool::new(false));
let demand = Demand::new({
    let searching = searching.clone();
    move || {
        searching.store(true, Relaxed);
        Search(searching.clone())
    }
});
let results = graph.value("search/results", Vec::<String>::new()).with_demand(&demand);
let progress = graph.value("search/progress", 0u8).with_demand(&demand);

// A lease keeps the search alive before anybody watches.
let lease = demand.acquire();
assert!(searching.load(Relaxed));

let (_, progress_cursor) = progress.live().subscribe();
drop(lease);
assert!(searching.load(Relaxed));
drop(progress_cursor);
assert!(!searching.load(Relaxed));
assert!(results.snapshot().is_empty());
```

## The scheduler

`work::Scheduler` is a queue of jobs with keys, priorities, and delays. It holds the jobs and decides the order. It does not run them. Your program calls `submit` to add a job, and `pop` to take the best job that is ready. Every call that depends on time takes the current `Instant` as an argument, so the scheduler behaves the same in a test as in a running program.

A job has a **key**, which identifies what the job is for, and a **payload**, which is whatever your program needs to run it. `Scheduler::new` takes the capacity, the largest number of jobs that the queue holds.

### Choose how repeated submissions combine

The `Schedule` argument of `submit` says what happens when a job with the same key is already in the queue:

- **`Schedule::Every`** adds a separate job each time.
- **`Schedule::Latest`** replaces the payload of the waiting job, so that one job runs with the latest payload.
- **`Schedule::Debounced(delay)`** also replaces the payload, and makes the job wait until `delay` after the latest submission. A job that is submitted again and again waits until the submissions pause.

`submit` returns `Ok(None)` when it added a job, and `Ok(Some(old))` with the replaced payload when it combined two. It returns `Err` with your payload when the queue is full.

This example submits one job of each kind and takes them in order:

```rust
use std::time::{Duration, Instant};
use trellis::work::{Priority, Schedule, Scheduler};

let ms = Duration::from_millis;
let start = Instant::now();
let mut queue = Scheduler::new(64);

queue
    .submit("save", Schedule::Every, Priority::BACKGROUND, start, "save notes.md")
    .unwrap();

queue
    .submit("highlight", Schedule::Latest, Priority::VISIBLE, start, "highlight, version 1")
    .unwrap();
let replaced = queue.submit(
    "highlight",
    Schedule::Latest,
    Priority::VISIBLE,
    start,
    "highlight, version 2",
);
assert_eq!(replaced, Ok(Some("highlight, version 1")));

// The user types two letters, 50 ms apart.
let search = Schedule::Debounced(ms(100));
queue
    .submit("search", search, Priority::INTERACTIVE, start, "search for a")
    .unwrap();
queue
    .submit("search", search, Priority::INTERACTIVE, start + ms(50), "search for ab")
    .unwrap();

// At 50 ms the search is still waiting. The other jobs come out by priority.
let now = start + ms(50);
assert_eq!(queue.pop(now), Some(("highlight", "highlight, version 2")));
assert_eq!(queue.pop(now), Some(("save", "save notes.md")));
assert_eq!(queue.pop(now), None);

// `deadline` says when to look again.
assert_eq!(queue.deadline(), Some(start + ms(150)));
assert_eq!(queue.pop(start + ms(150)), Some(("search", "search for ab")));
assert_eq!(queue.deadline(), None);
```

`deadline` returns the time at which the next job is ready. That time is in the past if a job is ready already. Use it to set your own timer. `submit_with` takes one more argument, a function that receives the old payload and the new one before a replacement, so that the new payload can keep something from the old.

> [!NOTE]
> In version 0.1.0, a submission that replaces a waiting job cannot postpone the job beyond 250 ms after the job was first submitted. The 250 ms is fixed. A `Debounced` delay longer than 250 ms therefore applies in full only to a job that is submitted once. If the job is submitted again, it becomes ready 250 ms after the first submission.

### Priorities and waiting time

A `Priority` is a number, and a higher number runs first. Four constants name the usual levels: `Priority::IDLE` is -2000, `Priority::BACKGROUND` is -1000, `Priority::VISIBLE` is 0, and `Priority::INTERACTIVE` is 1000.

Waiting raises a job's rank, so that a steady flow of urgent jobs cannot hold back the others forever. Each 80 microseconds of waiting is worth one point of priority. A background job that was submitted more than 80 ms before a visible job therefore runs first, and an idle job outranks an interactive job once it has waited 240 ms longer. Between two jobs of equal rank, the earlier submission runs first.

When a submission replaces a waiting job, the job keeps the higher of the two priorities and its original place in time.

### Other queue operations

The scheduler has five more operations:

- **`pop_if`** takes the best ready job that passes a test of yours, and leaves the rest. Use it to hold back idle work while the program is busy, whatever rank the idle work has reached.
- **`inherit`** raises the priority of the waiting jobs with one key, on behalf of a consumer that you identify by a number. Call it with `Some(priority)` when a consumer starts to wait for the job, and with `None` when that consumer stops. The job runs at the highest priority among its own and its consumers'.
- **`take`** removes the oldest job with a key and returns its payload, ready or not. Use it when the user asks for a debounced job to run at once.
- **`cancel`** removes every job with a key.
- **`submit_with`** is `submit` with the function for combining payloads.

## Cancellation tokens

A `work::Cancel` is a flag that says nobody wants a job's result. Clone it, give one copy to the job, and keep the other. `cancel` sets the flag, and `cancelled` reads it. A token cannot stop a job by itself. The job must check the token at points where it can stop.

`should_yield` takes a deadline and returns true when the token is canceled or the deadline has passed. A long job on a shared thread can call it to decide when to give way.

## Track one result with `Work`

`work::Work` holds the state of one result that is computed in the background and computed again when its input changes, such as search results. It refuses results from jobs that are out of date.

`Work::start` begins a new job. It cancels the token of the previous job and returns a new token. `Work::accept` takes a token, a result, and a flag that says whether the job has finished. It returns false, and changes nothing, if the token does not belong to the latest job. `Work::status` returns one of five states:

| Status | Meaning |
| --- | --- |
| `Idle` | No job has started |
| `Pending` | A job is running, and no result exists |
| `Refreshing(value)` | A job is running, and `value` is an earlier or partial result |
| `Ready(value)` | The latest job finished with `value` |
| `Failed { previous, error }` | The latest job failed, and `previous` is the result before it, if one existed |

This example restarts a search, and refuses the result of the first run:

```rust
use trellis::work::{Status, Work};

let mut search = Work::<Vec<&str>, String>::default();
assert!(matches!(search.status(), Status::Idle));

let first = search.start();
assert!(matches!(search.status(), Status::Pending));

// The user types again, so the search starts over.
let second = search.start();
assert!(first.cancelled());
assert!(!search.accept(&first, Ok(vec!["out of date"]), true));

// The second job delivers part of its result, and then all of it.
assert!(search.accept(&second, Ok(vec!["main.rs"]), false));
assert!(matches!(search.status(), Status::Refreshing(found) if found.len() == 1));
assert!(search.accept(&second, Ok(vec!["main.rs", "lib.rs"]), true));
assert!(matches!(search.status(), Status::Ready(found) if found.len() == 2));

// A third job fails. The earlier result stays available.
let third = search.start();
assert!(matches!(search.status(), Status::Refreshing(_)));
assert!(search.accept(&third, Err(String::from("disk error")), true));
assert!(matches!(
    search.status(),
    Status::Failed { previous: Some(found), .. } if found.len() == 2
));
```

A `Work` belongs to one owner and is not a graph value. To show its state elsewhere, publish what you need from it into a value. Dropping a `Work` cancels its latest token.

## Share identical jobs with `Flights`

When two parts of a program ask for the same result at the same time, one job should serve both. `work::Flights` keeps the jobs in progress by key, with a list of the clients that wait for each.

`Flights::join` adds a client to the job for a key. For the first client it creates the job with your function and returns `Some(token)`, which tells you to launch the job and gives you its cancellation token. For later clients it returns `None`. `Flights::finish` removes a finished job, so that you can answer each of its clients.

`Flights::withdraw` removes the clients that match a test. A client that withdraws does not cancel the job for the others. When the last client of a job withdraws, `withdraw` cancels the job's token and passes the job to your `stop` function.

This example joins two clients to one job, and then withdraws them:

```rust
use trellis::work::{Flights, Priority};

let mut flights = Flights::new(16);

// The first client launches the job.
let token = flights
    .join("main.rs", "outline panel", Priority::BACKGROUND, || "parse main.rs")
    .unwrap()
    .expect("the first client gets the token");

// The second client shares it, and raises its priority.
let shared = flights
    .join("main.rs", "editor", Priority::INTERACTIVE, || unreachable!())
    .unwrap();
assert!(shared.is_none());
let flight = flights.get_mut(&"main.rs").unwrap();
assert_eq!(flight.priority(), Some(Priority::INTERACTIVE));
assert_eq!(flight.clients().count(), 2);

// The editor closes. The job continues for the outline panel.
flights.withdraw(|client| *client == "editor", |_| {}, |_| unreachable!());
assert!(!token.cancelled());

// The last client leaves, and the job is canceled.
flights.withdraw(|_| true, |_| {}, |job| assert_eq!(*job, "parse main.rs"));
assert!(token.cancelled());
assert!(flights.finish(&"main.rs").is_none());
```

The capacity that `Flights::new` takes is a limit on clients across all jobs. `join` returns `Err` with the client when the limit is reached. `Flight::priority` returns the highest priority among a job's clients, which you can pass to `Scheduler::inherit`.

## Run one job at a time with `SerialLatest`

`work::SerialLatest` suits work that cannot be interrupted and should not pile up, such as saving a file. It allows one running job, keeps only the latest input that arrived in the meantime, and enforces a shortest interval between two starts.

`submit` stores an input and returns the input that it replaced, if any. `start` returns a token and the input when a job can begin, and `None` otherwise. `finish` takes the token back. It returns true if the result is up to date, and false if a newer input is waiting or the job was canceled. `deadline` returns the earliest time at which `start` can succeed, or `None` when no input is waiting or a job is running.

This example saves three drafts, and the second is never written:

```rust
use std::time::{Duration, Instant};
use trellis::work::SerialLatest;

let second = Duration::from_secs(1);
let now = Instant::now();
let mut saves = SerialLatest::new(second);

saves.submit("draft 1");
let (token, input) = saves.start(now).unwrap();
assert_eq!(input, "draft 1");

// Two more drafts arrive during the save. Only the later one is kept.
saves.submit("draft 2");
assert_eq!(saves.submit("draft 3"), Some("draft 2"));
assert!(saves.start(now).is_none());

// The first save finishes. A newer draft is waiting, so `finish` is false.
assert!(!saves.finish(&token));

// The next save starts one interval after the previous start.
assert_eq!(saves.deadline(now), Some(now + second));
assert!(saves.start(now).is_none());
let (token, input) = saves.start(now + second).unwrap();
assert_eq!(input, "draft 3");
assert!(saves.finish(&token));
assert_eq!(saves.deadline(now + second), None);
```

`SerialLatest::cancel` discards the waiting input and cancels the running job's token. Dropping a `SerialLatest` does the same.

## Other helpers

Three more items complete the set:

- **`work::flush_budgeted`** runs a step function up to a set number of times, to bound a loop that could feed itself. [Run an effect when a value changes](observing.md#run-an-effect-when-a-value-changes) shows it in use.
- **`Graph::retry`** runs a transaction again after a conflict, up to a set number of attempts. [Try again after a conflict](values.md#try-again-after-a-conflict) covers it.
- **`work::Host` and `work::LocalHost`** are traits through which code can ask an application to run a task, run a blocking job, or wait for a delay. The core crate defines them and never calls them. They give libraries built on Trellis one common way to ask for these services, and `trellis-gpui` [implements them for GPUI](gpui.md#run-tasks-on-gpui-executors).
