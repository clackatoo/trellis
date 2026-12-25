//! Writers on one thread against readers on another.
use std::{
    hint::spin_loop,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use trellis::*;

/// How long one thread may wait for another's step.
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
