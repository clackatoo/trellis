//! Writers on one thread against readers on another. Every reader must agree
//! with its source once writing stops, and no read may mix two commits.
use std::{
    hint::spin_loop,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake},
    time::{Duration, Instant},
};
use trellis::{
    collections::{Batch, List, MappedRows},
    *,
};

/// How long a reader may wait for one wake, or for another thread's step.
const LIMIT: Duration = Duration::from_secs(10);

/// Round counts keep the suite fast. Multiply them for a soak:
/// `TRELLIS_STRESS=100 cargo test --release -p trellis --test concurrency`.
fn scale() -> u32 {
    let scale = std::env::var("TRELLIS_STRESS").ok();
    scale.and_then(|v| v.parse().ok()).unwrap_or(1)
}
fn rounds(base: u64) -> u64 {
    base * u64::from(scale())
}
/// Spin until the condition holds, and give way if that takes long. A step
/// that never comes fails the test, not hangs it.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let limit = Instant::now() + LIMIT;
    let mut spins = 0;
    while !done() {
        assert!(Instant::now() < limit, "timed out waiting for {what}");
        if spins < 1_000 {
            spins += 1;
            spin_loop()
        } else {
            std::thread::yield_now()
        }
    }
}
/// Sleep on a future as a host would, and fail if nothing wakes it.
fn woken<T>(what: &str, future: impl Future<Output = T>) -> T {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark()
        }
    }
    let waker = Arc::new(Unpark(std::thread::current())).into();
    let mut future = std::pin::pin!(future);
    let limit = Instant::now() + LIMIT;
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        let now = Instant::now();
        assert!(now < limit, "nothing woke {what}");
        std::thread::park_timeout(limit - now);
    }
}
fn total(n: u64) -> u64 {
    n * (n + 1) / 2
}
/// Follow a source asleep between changes, until it reaches its last value.
/// What each change says must add up to the snapshot that comes with it.
fn follow(source: &Live<u64, u64>, last: u64) {
    let (first, mut cursor) = source.subscribe();
    let mut sum = *first;
    while sum != last {
        let change = woken("a cursor", cursor.changed());
        match change.changes {
            Changes::Reset => sum = *change.snapshot,
            Changes::Batch(deltas) => sum += deltas.iter().map(|d| **d).sum::<u64>(),
        }
        assert_eq!(sum, *change.snapshot, "a cursor's changes missed some");
    }
}
/// Change a row, sometimes replace one, and sometimes reorder.
fn edit(list: &List<u64, u64>, n: u64) -> List<u64, u64> {
    let mut rows = list.rows().to_vec();
    let at = (n % 8) as usize;
    rows[at].1 = n;
    if n.is_multiple_of(5) {
        rows.remove(at);
        rows.push((100 + n, n));
    }
    let mut next = List::keyed(rows).unwrap();
    if n.is_multiple_of(3) {
        next.move_to(0, 7)
    }
    next
}

/// One thread commits transactions and another publishes directly, against
/// one reader of every kind. Readers that sleep must be woken for the last
/// change. Readers that are asked must give the sources' last values.
#[test]
fn every_reader_agrees_with_its_source_once_writing_stops() {
    let commits = rounds(4_000);
    let solos = 4 * commits;
    let g = Graph::new();
    // Room for three changes to `log`. The graph sheds from the sources with
    // fewer readers first, so `rows` and `solo` keep losing all their history
    // and `log`, which has the most, loses what a slow reader still needed.
    g.set_history_budget(24);
    // One transaction writes these. `low` lands first and `high` last.
    let mut low = g.value("low", 0u64);
    let mut pads: Vec<_> = (0..24).map(|i| g.value(format!("pad/{i}"), 0u64)).collect();
    let mut log = g.source::<u64, u64>("log", 0, 8);
    let start = List::keyed((0..8).map(|key| (key, 0u64)).collect()).unwrap();
    let mut rows = g.source::<_, Batch<u64>>("rows", start, 2);
    let mut high = g.value("high", 0u64);
    // The other writer publishes this one.
    let mut solo = g.source::<u64, u64>("solo", 0, 4);
    let (lo, hi, lg, rw, so) = (
        low.live(),
        high.live(),
        log.live(),
        rows.live(),
        solo.live(),
    );
    let sum = lo.input().join(&hi.input(), |a, b| {
        assert_eq!(a, b, "a join mixed two commits");
        a + b
    });
    let (x, y) = (hi.input(), so.input());
    let picked = lo
        .input()
        .map(|n| n.is_multiple_of(3))
        .switch(move |third| if *third { x.clone() } else { y.clone() });
    let view = sum.join(&picked, |s, p| (*s, *p));
    let last = (
        2 * commits,
        if commits.is_multiple_of(3) {
            commits
        } else {
            solos
        },
    );
    // A wake follows its change, so only a writer that has returned has
    // sent them all. The sources hold their last values a moment sooner.
    let (returned, limit) = (AtomicU64::new(0), Instant::now() + LIMIT * scale());
    let writing = || {
        assert!(Instant::now() < limit, "the writers never finished");
        returned.load(SeqCst) < 2
    };
    let behind = || *lo.snapshot() != commits || *so.snapshot() != solos;
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for n in 1..=commits {
                g.transaction(|tx| {
                    tx.set(&mut low, n);
                    for pad in &mut pads {
                        tx.set(pad, n)
                    }
                    tx.publish(&mut log, total(n), n);
                    tx.edit_list(&mut rows, |list| edit(list, n));
                    tx.set(&mut high, n);
                    Ok(())
                })
                .unwrap()
            }
            returned.fetch_add(1, SeqCst);
        });
        // Four direct publications for each commit, and in step with them.
        scope.spawn(|| {
            for n in 1..=solos {
                until("the commits", || 4 * *lo.snapshot() + 4 >= n);
                solo.publish(n, 1);
            }
            returned.fetch_add(1, SeqCst);
        });
        // Snapshots, cuts and derived values, asked as fast as possible.
        scope.spawn(|| {
            loop {
                let more = writing();
                let (a, b) = g.read(|r| (r.get(&lo), r.get(&hi)));
                assert_eq!(
                    (*a, a.revision),
                    (*b, b.revision),
                    "a read mixed two commits"
                );
                let (a, twice) = g.snapshot_of((&lo, &sum));
                assert_eq!(2 * *a, *twice, "a cut mixed two commits");
                let seen = (*sum.snapshot(&g), *picked.snapshot(&g));
                if !more {
                    assert_eq!((*lo.snapshot(), *hi.snapshot()), (commits, commits));
                    assert_eq!((seen, *view.snapshot(&g)), (last, last));
                    break;
                }
            }
        });
        // Cursors with history, asleep between changes.
        scope.spawn(|| follow(&lg, total(commits)));
        scope.spawn(|| follow(&so, solos));
        // An observation of derived values, asleep between changes.
        scope.spawn(|| {
            let (first, mut observation) = view.subscribe(&g);
            let mut seen = *first;
            while seen != last {
                seen = *woken("the observation", observation.changed());
            }
        });
        // A monitor, which says only that something changed.
        scope.spawn(|| {
            let monitor = g.monitor();
            while behind() {
                woken("the monitor", monitor.changed())
            }
        });
        // The readers that keep state of their own, asked in turn.
        scope.spawn(|| {
            let mut running = Incremental::new(&lg, |v| *v, |sum, d| *sum += d);
            let mut doubled = MappedRows::new(&rw, |v| v * 2);
            let mut effect = Effect::new(&lg, |v| *v);
            let mut both = g.incremental(
                "both",
                (lg.subscribe().1, so.subscribe().1),
                |(l, s)| **l + **s,
                |prior, _, (l, s)| {
                    let mut next = *prior;
                    for delta in [l, s] {
                        match delta {
                            Delta::Unchanged => (),
                            Delta::Changes(d) => next += d.iter().map(|d| **d).sum::<u64>(),
                            Delta::Reset => return Advance::Rebuild,
                        }
                    }
                    Advance::Replace(next)
                },
            );
            let mut local = g.observe_local(|r| (*r.get(&lo), *sum.evaluate(r)));
            loop {
                let more = writing();
                let (n, twice) = *local.snapshot();
                assert_eq!(2 * n, twice, "a local observation mixed two commits");
                let rows: Vec<_> = doubled.read().map(|(k, v)| (*k, *v)).collect();
                both.refresh();
                effect.flush();
                if !more {
                    assert_eq!(*running.get(), total(commits));
                    assert_eq!(rows, rw.snapshot().map(|v| v * 2).rows());
                    assert_eq!(*both.live().snapshot(), total(commits) + solos);
                    assert_eq!(*effect.resource(), total(commits));
                    assert_eq!(n, commits);
                    break;
                }
                running.get();
            }
        });
    });
    assert!(g.inspect().iter().all(|node| node.observers == 0));
}

/// Each round the writer publishes while a new observation is being set up,
/// a little earlier or later each round. The observation must give the new
/// value, either at once or when asked afterwards.
#[test]
fn an_observation_made_during_a_write_still_hears_of_it() {
    const STEPS: u64 = 64;
    let rounds = rounds(2_000);
    let g = Graph::new();
    // Read too, and registered first: they lengthen the setting up.
    let pads: Vec<_> = (0..16).map(|i| g.value(format!("pad/{i}"), 0u64)).collect();
    let mut target = g.value("target", 0u64);
    let chain = pads.iter().fold(target.live().input(), |inner, pad| {
        inner.join(&pad.live().input(), |v, _| *v)
    });
    let (begun, span, written) = (AtomicU64::new(0), AtomicU64::new(2_000), AtomicU64::new(0));
    let mut misses = Vec::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for round in 1..=rounds {
                until("the observer", || begun.load(SeqCst) == round);
                let pause = span.load(SeqCst) * (round % STEPS) / STEPS;
                let end = Instant::now() + Duration::from_nanos(pause);
                while Instant::now() < end {}
                target.set(round);
                written.store(round, SeqCst);
            }
        });
        for round in 1..=rounds {
            begun.store(round, SeqCst);
            let start = Instant::now();
            let (first, mut observer) = chain.subscribe(&g);
            span.store(start.elapsed().as_nanos() as u64, SeqCst);
            until("the writer", || written.load(SeqCst) == round);
            let told = observer.poll().map_or(*first, |v| *v);
            if told != round {
                misses.push((round, told));
            }
        }
    });
    assert!(
        misses.is_empty(),
        "{} of {rounds} observations never heard, first (round, told): {:?}",
        misses.len(),
        misses[0]
    );
}

/// The selector and both branches change in one commit. The first commit of
/// a round changes the selector's answer, and the second only the branch's.
/// The second starts while the observer computes the selector from the first,
/// and the observer then waits for a different part of that commit each round.
#[test]
fn switch_tells_its_observer_of_the_last_commit() {
    const STEPS: u64 = 64;
    let rounds = rounds(5_000);
    let g = Graph::new();
    // Created first, so installed first: they lengthen every commit.
    let mut pads: Vec<_> = (0..48).map(|i| g.value(format!("pad/{i}"), 0u64)).collect();
    let mut a = g.value("a", 0u64);
    let mut b = g.value("b", 0u64);
    let (x, y) = (a.live().input(), b.live().input());
    // The writer's next value once prepared, the value the selector last
    // read, and how long a commit takes in nanoseconds.
    let state = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(2_000)]);
    let [ready, reading, span] = &*state;
    let shared = state.clone();
    let shown = a
        .live()
        .input()
        .map(move |n| {
            let [ready, reading, span] = &*shared;
            if n % 2 == 1 {
                until("the writer to prepare", || ready.load(SeqCst) > *n);
                reading.store(*n, SeqCst);
                let pause = span.load(SeqCst) * (n / 2 % STEPS) / STEPS;
                let end = Instant::now() + Duration::from_nanos(pause);
                while Instant::now() < end {}
            }
            n.div_ceil(2).is_multiple_of(2)
        })
        .switch(move |even| if *even { x.clone() } else { y.clone() });
    let copy = shown.map(|n| *n);
    let (written, checked) = (AtomicU64::new(0), AtomicU64::new(0));
    let mut misses = Vec::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for round in 1..=rounds {
                for n in [2 * round - 1, 2 * round] {
                    let mut tx = g.begin();
                    for pad in &mut pads {
                        tx.set(pad, n)
                    }
                    tx.set(&mut a, n);
                    tx.set(&mut b, n);
                    ready.store(n, SeqCst);
                    if n.is_multiple_of(2) {
                        until("the observer to read", || reading.load(SeqCst) == n - 1);
                    }
                    let start = Instant::now();
                    tx.commit().unwrap();
                    span.store(start.elapsed().as_nanos() as u64, SeqCst);
                }
                written.store(round, SeqCst);
                until("the observer's check", || checked.load(SeqCst) == round);
            }
        });
        let (first, mut observer) = copy.subscribe(&g);
        let mut told = *first;
        for round in 1..=rounds {
            until("the writer", || {
                if let Some(v) = observer.poll() {
                    told = *v
                }
                written.load(SeqCst) == round
            });
            while let Some(v) = observer.poll() {
                told = *v
            }
            let fresh = *copy.snapshot(&g);
            if (told, fresh) != (2 * round, 2 * round) {
                misses.push((round, told, fresh));
            }
            checked.store(round, SeqCst);
        }
    });
    assert!(
        misses.is_empty(),
        "{} of {rounds} rounds ended stale, first (round, told, fresh): {:?}",
        misses.len(),
        misses[0]
    );
}
