# Using Trellis from GPUI

`trellis-gpui` is a small adapter between Trellis and [GPUI](https://www.gpui.rs/), a user interface framework for Rust. It lets a GPUI view read Trellis values while it renders, and redraws the view when one of those values changes. This page covers the dependencies, reading values in a view, running tasks on GPUI's executors, and the adapter's limits.

## Add the dependencies

Add both crates from GitHub, with the same commit for each, and add GPUI itself. Replace *commit* with the full ID of the commit you want to build against:

```toml
[dependencies]
trellis = { git = "https://github.com/clackatoo/trellis", rev = "<commit>" }
trellis-gpui = { git = "https://github.com/clackatoo/trellis", rev = "<commit>" }
gpui = "0.3.0"
```

The adapter asks for `gpui = "0.3.0"` by version and does not say where GPUI comes from. Your application decides that. With nothing more in your `Cargo.toml`, Cargo takes GPUI from crates.io. To use a fork, or a commit that is not released, name it under `[patch.crates-io]` in the `Cargo.toml` at the root of your workspace. Your application and the adapter then build against that one copy:

```toml
[patch.crates-io]
gpui = { git = "<repository-url>", rev = "<commit>" }
```

Replace *repository-url* with the address of the GPUI repository to use.

The Trellis repository has such a patch in its own root `Cargo.toml`. It names a [fork of GPUI](https://github.com/clackatoo/gpui) at commit `9f9e70dc`, and it is there for building and testing the adapter inside the Trellis repository. Cargo applies a patch only in the workspace that declares it, so that patch does not affect your application.

The Trellis repository pins Rust 1.100.0 and declares no minimum version.

## Get a graph

Create a `Graph` yourself and pass it to your views, or call `trellis_gpui::graph`. That function takes the GPUI `App` and returns one graph for the whole application. It creates the graph on the first call, and keeps it as a GPUI global.

## Read values in a view

A view that reads Trellis values needs one extra field, of type `Reads`. It holds the view's subscriptions. In `render`, follow three steps:

1. Call `Reads::begin` to start a **pass**, which records what one render reads.
2. Read each value through the pass, with a method of the `LiveContext` trait. The adapter implements the trait for GPUI's `Context`.
3. Call `Pass::commit`.

`LiveContext` has one reading method for each kind of source:

| Method | Reads | Returns |
| --- | --- | --- |
| `read_live` | A reader, `Live` | `Snapshot` |
| `read_derived` | A [derived value](derived.md), `Derived`, with its graph | `Snapshot` |
| `read_local` | A [local value](values.md#values-that-stay-on-one-thread), `Local` | `Rc` of the value |

When a pass reads a source that the view does not watch yet, the adapter subscribes to it and starts a GPUI task that belongs to the view. The task calls `cx.notify()` whenever the source changes, and GPUI then renders the view again. `commit` keeps the subscriptions for the sources that this pass read, and ends the subscriptions for sources that the pass did not read. The view therefore watches exactly what its last render used. When GPUI drops the view, every subscription ends, and any [demand](work.md#demand-and-leases) that the view held is released.

This view shows a count of errors with a label. The count is a shared value, and the label is a local value:

<!-- Not compiled: needs GPUI. -->
```rust,ignore
use gpui::{Context, IntoElement, Render, Window, div, prelude::*};
use trellis::{Live, Local};
use trellis_gpui::{LiveContext, Reads};

struct ErrorCount {
    reads: Reads,
    errors: Live<u32>,
    label: Local<String>,
}

impl ErrorCount {
    fn new(errors: Live<u32>, label: Local<String>) -> Self {
        Self {
            reads: Reads::default(),
            errors,
            label,
        }
    }
}

impl Render for ErrorCount {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let mut pass = self.reads.begin();
        let errors = cx.read_live(&mut pass, &self.errors);
        let label = cx.read_local(&mut pass, &self.label);
        pass.commit();
        div().child(format!("{label}: {}", *errors))
    }
}
```

### Read related values through one derived value

Each `read_live` call returns the latest version of its own value. Two calls in one render are two separate reads, and a transaction on another thread can commit between them. The view then draws one frame with the first value from before the change and the second from after it. The next frame is correct.

When two values must agree on screen, combine them with [`join`](derived.md#combine-two-values-with-join) and read the result with one `read_derived` call. A join always sees its inputs at one moment.

Build the derived value once and keep it in the view. The adapter recognizes a source by its identity, the number that `Derived::identity`, `Live::identity`, and `Local::identity` return. Clones of one source share an identity, and a derived value that is built again in every render is a different source each time. The view would then subscribe again, and compute the value again, on every render.

This view shows two counts that a build publishes in one transaction:

<!-- Not compiled: needs GPUI. -->
```rust,ignore
use gpui::{Context, IntoElement, Render, Window, div, prelude::*};
use trellis::{Derived, Graph, Live};
use trellis_gpui::{LiveContext, Reads};

struct BuildSummary {
    reads: Reads,
    graph: Graph,
    summary: Derived<String>,
}

impl BuildSummary {
    fn new(graph: Graph, errors: &Live<u32>, warnings: &Live<u32>) -> Self {
        let summary = errors.input().join(&warnings.input(), |errors, warnings| {
            format!("errors: {errors}, warnings: {warnings}")
        });
        Self {
            reads: Reads::default(),
            graph,
            summary,
        }
    }
}

impl Render for BuildSummary {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let mut pass = self.reads.begin();
        let summary = cx.read_derived(&mut pass, &self.graph, &self.summary);
        pass.commit();
        div().child((*summary).clone())
    }
}
```

### Hold a subscription yourself

`LiveContext` also has `observe_live`, `observe_derived`, and `observe_local`, which the reading methods are built on. Each subscribes to one source, and returns its current version and a GPUI `Task`. The task notifies the view on every change for as long as you keep it. Dropping the task ends the subscription. Use these methods when a subscription should not depend on what the last render read.

## Run tasks on GPUI executors

The core crate defines two traits, `work::Host` and `work::LocalHost`, through which code can ask an application to run tasks. The adapter implements them with GPUI's executors:

- **`Foreground`** wraps a `gpui::ForegroundExecutor` and implements `LocalHost`. Its tasks run on the user interface thread.
- **`Background`** holds a `gpui::BackgroundExecutor` and a function of yours that runs one blocking job. It implements `Host`. Tasks and timers go to the executor, and blocking jobs go to your function, so that a slow job does not occupy one of GPUI's worker threads.

This function builds both from executors that you pass in. It runs each blocking job on a new thread, which stands in for a pool of your own:

<!-- Not compiled: needs GPUI. -->
```rust,ignore
use gpui::{BackgroundExecutor, ForegroundExecutor};
use trellis_gpui::{Background, Foreground};

fn hosts(
    foreground: ForegroundExecutor,
    background: BackgroundExecutor,
) -> (Foreground, Background<impl Fn(Box<dyn FnOnce() + Send>)>) {
    let blocking = |job: Box<dyn FnOnce() + Send>| {
        std::thread::spawn(job);
    };
    let background = Background {
        executor: background,
        blocking,
    };
    (Foreground(foreground), background)
}
```

## Limits

These limits apply to version 0.1.0:

- **Two reads in one render are not one moment.** Two `read_live` calls can return the two halves of one change for a single frame. [Read related values through one derived value](#read-related-values-through-one-derived-value).
- **A pass that is not committed leaves the view out of date.** If `render` returns without calling `Pass::commit`, the subscriptions that the pass started are dropped. The view is not redrawn when those values change, and the compiler gives no warning. Call `commit` on every path through `render`.
