//! Production graph and queue costs on one thread. Report batch-normalised
//! time. Waiting for a task, actual client work and rendering are separate.
use std::{cell::RefCell, hint::black_box, rc::Rc, time::Instant};
use trellis::{
    Graph,
    work::{Priority, Schedule, Scheduler},
};

fn sample(name: &str, n: usize, mut batch: impl FnMut(usize)) {
    let mut times = Vec::new();
    for i in 0..131 {
        let start = Instant::now();
        for j in 0..n {
            batch(black_box(i * n + j))
        }
        if i >= 3 {
            times.push(start.elapsed().as_secs_f64() * 1e9 / n as f64)
        }
    }
    times.sort_by(f64::total_cmp);
    println!(
        "{name},{n},{:.2},{:.2},{:.2}",
        times[64], times[121], times[126]
    );
}
fn main() {
    println!("operation,batch,p50_ns,p95_ns,p99_ns");
    let control = RefCell::new(Rc::new(0usize));
    sample("rc_replace_read", 1024, |i| {
        control.replace(Rc::new(i));
        black_box(**control.borrow());
    });
    let g = Graph::new();
    let mut local = g.local("local", 0);
    let l = local.live();
    sample("local_replace_read", 1024, |i| {
        local.publish(i);
        black_box(l.read(|v| *v));
    });
    let mut w = g.value("shared", 0);
    let v = w.live();
    sample("shared_replace_read", 1024, |i| {
        w.publish(i, ());
        black_box(v.read(|v| *v));
    });
    let mut out = g.value("out", 0);
    sample("two_source_commit", 256, |i| {
        g.transaction(|tx| {
            tx.set(&mut w, i);
            tx.set(&mut out, !i);
            Ok(())
        })
        .unwrap()
    });
    let source = v.input();
    let left = source.map(|v| v / 4);
    let right = source.map(|v| v % 8);
    let diamond = left.join(&right, |a, b| a + b);
    sample("cached_diamond", 128, |_| {
        black_box(*diamond.snapshot(&g));
    });
    let (_, mut observed) = diamond.subscribe(&g);
    sample("publish_diamond_poll", 128, |i| {
        w.set(i);
        assert_eq!(*observed.poll().unwrap(), i / 4 + i % 8);
    });
    drop(observed);
    for depth in [32, 1024, 16384] {
        let mut q = Scheduler::new(depth);
        let now = Instant::now();
        for i in 0..depth {
            q.submit(i, Schedule::Every, Priority((i % 13) as i32), now, ())
                .unwrap();
        }
        sample(&format!("cycle_{depth}"), 512, |i| {
            let (k, ()) = q.pop(now).unwrap();
            q.submit(k, Schedule::Every, Priority((i % 13) as i32), now, ())
                .unwrap();
        });
        sample(&format!("boost_revoke_{depth}"), 512, |i| {
            let k = i % depth;
            q.inherit(&k, 1, Some(Priority::INTERACTIVE));
            q.inherit(&k, 1, None);
        });
    }
}
