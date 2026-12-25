use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use trellis::*;
#[test]
fn coherent_selected_reads_and_no_torn_writes() {
    let g = Graph::new();
    let mut a = g.value("a", 0);
    let mut b = g.value("b", 0);
    let (x, y) = (a.live(), b.live());
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for v in 1..4000 {
                g.transaction(|tx| {
                    tx.set(&mut a, v);
                    tx.set(&mut b, -v);
                    Ok(())
                })
                .unwrap()
            }
        });
        for _ in 0..4000 {
            let (p, q) = g.read(|r| (r.get(&x), r.get(&y)));
            assert_eq!(*p, -*q);
            assert_eq!(p.revision, q.revision);
        }
    });
}
#[test]
fn no_write_skew_or_intermediate_values() {
    let g = Graph::new();
    let mut a = g.value("A", 1);
    let mut b = g.value("B", 2);
    let mut tx = g.begin();
    tx.before(&a.live());
    tx.set(&mut b, 8);
    assert_eq!(*tx.get(&b.live()), 8);
    tx.after_commit(|| panic!("failed commit"));
    a.set(3);
    assert_eq!(tx.commit(), Err(Conflict));
    assert_eq!(*b.snapshot(), 2);
    let prior = a.snapshot();
    let observe = a.live();
    g.transaction(|tx| {
        tx.set(&mut a, 7);
        tx.set(&mut a, 3);
        tx.after_commit(move || assert_eq!(*observe.snapshot(), 3));
        Ok(())
    })
    .unwrap();
    assert_eq!(prior.revision, a.snapshot().revision);
}
#[test]
fn history_is_shared_reclaimed_and_reset_lazily() {
    let g = Graph::new();
    g.trace(2);
    let mut s = g.source("screen", 0, 2);
    let live = s.live();
    let (pin, mut fast) = live.subscribe();
    let (_, mut slow) = live.subscribe();
    for i in 1..=3 {
        s.publish(i, i);
        assert!(matches!(fast.wait().changes,Changes::Batch(d) if d.len()==1&&*d[0]==i));
    }
    assert_eq!(g.inspect()[0].retained, 2);
    assert_eq!(g.inspect()[0].resets, 0);
    assert!(matches!(slow.wait().changes, Changes::Reset));
    assert_eq!(g.inspect()[0].retained, 0);
    assert_eq!(*pin, 0);
    assert_eq!(g.traces().len(), 2);
    drop((slow, fast));
    s.publish(4, 4);
    assert_eq!(g.inspect()[0].retained, 0);
    drop((s, live));
    assert!(g.inspect().is_empty());
}
#[test]
fn effects_and_incremental_rebuild() {
    let g = Graph::new();
    let mut s = g.source("counter", 0, 2);
    let mut d = Incremental::new(&s.live(), |v| v * 2, |v, by| *v += by * 2);
    d.verify_every(1);
    let mut effect = Effect::new(&s.live(), |v| v * 2);
    s.publish(2, 2);
    assert_eq!(*d.get(), 4);
    for i in 3..=5 {
        s.publish(i, 1);
    }
    assert_eq!(*d.get(), 10);
    assert!(effect.flush());
    assert!(!effect.flush());
    assert_eq!(*effect.resource(), 10)
}
#[test]
fn diamond_switch_and_equality() {
    let g = Graph::new();
    let mut a = g.value("a", 1);
    let b = g.value("b", 4);
    let mut select = g.value("select", true);
    let (x, y) = (a.live().input(), b.live().input());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let source = select
        .live()
        .input()
        .switch(move |p| if *p { x.clone() } else { y.clone() })
        .map(|n| n % 2)
        .map(move |n| {
            count.fetch_add(1, Relaxed);
            n + 1
        });
    let total = source.join(&source, |a, b| a + b);
    assert_eq!(*total.snapshot(&g), 4);
    a.set(3);
    assert_eq!(*total.snapshot(&g), 4);
    assert_eq!(calls.load(Relaxed), 1);
    select.set(false);
    assert_eq!(*total.snapshot(&g), 2);
    a.set(6);
    assert_eq!(*total.snapshot(&g), 2);
    assert_eq!(calls.load(Relaxed), 2);
}
#[test]
fn collections_coalesce_and_retain_identity() {
    use trellis::collections::*;
    let graph = Graph::new();
    let mut w = graph.source("rows", List::keyed(vec![("a", 1), ("b", 2)]).unwrap(), 4);
    let (_, mut changes) = w.live().subscribe();
    graph
        .transaction(|tx| {
            tx.edit_list(&mut w, |l| l.clone().reverse());
            tx.edit_list(&mut w, |l| l.filter_map(|n| Some(n + 2)));
            Ok(())
        })
        .unwrap();
    let change = changes.poll().unwrap();
    assert_eq!(change.snapshot.rows(), &[("b", 4), ("a", 3)]);
    assert!(
        matches!(change.changes,Changes::Batch(b) if b.len()==1&&b[0].reordered&&b[0].updated.len()==2)
    );
    let joined = change.snapshot.join(&Map::from([("a", 7)]), |a, b| a + b);
    assert_eq!(joined.rows(), &[("a", 10)]);
    let mut index = Index::default();
    index.observe(12, 1);
    index.observe(13, 2);
    index.forget(&12, 1);
    assert_eq!(index.affected(10..14), Set::from([2]));
    let mut pages = Pages::<_, 64>::default();
    for i in 0..10000 {
        pages.push(i)
    }
    let old = pages.clone();
    *pages.get_mut(99).unwrap() = 2;
    assert_eq!(old.get(99), Some(&99));
    assert_eq!(pages.get(99), Some(&2));
}
#[test]
fn priority_boost_is_revocable_and_work_is_fenced() {
    use trellis::work::*;
    let mut q = Scheduler::new(30);
    let t = std::time::Instant::now();
    for i in 0..30 {
        q.submit(i, Schedule::Latest, Priority(i), t, i).unwrap();
    }
    q.inherit(&2, 0, Some(Priority(42)));
    q.inherit(&3, 0, Some(Priority(100)));
    q.inherit(&3, 0, None);
    assert_eq!(q.pop(t), Some((2, 2)));
    for i in (0..30).rev().filter(|n| *n != 2) {
        assert_eq!(q.pop(t), Some((i, i)))
    }
    let mut w = Work::<u32, ()>::default();
    let first = w.start();
    let second = w.start();
    assert!(!w.accept(&first, Ok(1), true));
    assert!(w.accept(&second, Ok(2), false));
    assert!(w.accept(&second, Ok(3), true));
    assert!(!w.accept(&second, Ok(4), true));
}

#[test]
fn active_derived_dependencies_are_exact_and_disposable() {
    let g = Graph::new();
    let mut key = g.value("switch", false);
    let mut x = g.value("x", 1);
    let mut y = g.value("y", 2);
    let (a, b) = (x.live().input(), y.live().input());
    let derived = key
        .live()
        .input()
        .switch(move |v| if *v { a.clone() } else { b.clone() })
        .map(|v| v % 2);
    let (first, mut cursor) = derived.subscribe(&g);
    assert_eq!(*first, 0);
    let demands = || g.inspect().iter().map(|n| n.observers).collect::<Vec<_>>();
    assert_eq!(demands(), [1, 0, 1]);
    y.set(4);
    assert!(cursor.poll().is_none());
    key.set(true);
    assert_eq!(*cursor.wait(), 1);
    assert_eq!(demands(), [1, 1, 0]);
    y.set(7);
    assert!(cursor.poll().is_none());
    x.set(8);
    assert_eq!(*cursor.wait(), 0);
    drop(cursor);
    assert_eq!(demands(), [0, 0, 0]);
}
#[test]
fn soft_retention_ignores_pins_and_never_replays_a_gap() {
    let g = Graph::new();
    g.set_history_budget(12);
    let mut a = g.metered("a", 1, 32, Vec::<u8>::len);
    let mut b = g.metered("b", 1, 32, Vec::<u8>::len);
    let (p, mut first) = a.live().subscribe();
    let (_, mut second) = b.live().subscribe();
    a.publish(2, vec![0; 8]);
    b.publish(3, vec![0; 8]);
    assert_eq!(g.history_bytes(), 8);
    assert!(matches!(first.wait().changes, Changes::Reset));
    assert!(matches!(second.wait().changes, Changes::Batch(_)));
    assert_eq!(g.history_bytes(), 0);
    assert_eq!(*p, 1);
    let (p, q) = g.snapshot_of((&a.live(), &b.live()));
    assert_eq!((*p, *q), (2, 3));
    drop(first);
    a.publish_with(3, || panic!("no subscribers"));
    assert_eq!(*p, 2);
}
#[test]
fn retired_payload_can_read_its_own_source() {
    struct Reenter(Option<Box<dyn Fn()>>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            if let Some(f) = self.0.take() {
                f()
            }
        }
    }
    let graph = Graph::new();
    let mut owner = graph.value("reentry", Reenter(None));
    let live = owner.live();
    let callback = Reenter(Some(Box::new(move || assert!(live.snapshot().0.is_none()))));
    owner.publish(callback, ());
    owner.publish(Reenter(None), ());
}
#[test]
#[should_panic(expected = "recursive Trellis switch")]
fn switch_detects_recursion_before_exhausting_the_stack() {
    let g = Graph::new();
    let a = g.value("selector", true);
    let holder = Arc::new(std::sync::OnceLock::<Derived<bool>>::new());
    let weak = Arc::downgrade(&holder);
    let result = a
        .live()
        .input()
        .switch(move |_| weak.upgrade().unwrap().get().unwrap().clone());
    holder.set(result.clone()).ok().unwrap();
    result.snapshot(&g);
}
#[test]
fn shared_demand_releases_boost_and_cancels_only_the_last_client() {
    use trellis::work::*;
    let mut active = Flights::new(3);
    let cancel = active
        .join(1, "slow", Priority::BACKGROUND, || 42)
        .unwrap()
        .unwrap();
    assert!(
        active
            .join(1, "fast", Priority::INTERACTIVE, || panic!())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        active.get_mut(&1).unwrap().priority(),
        Some(Priority::INTERACTIVE)
    );
    active.withdraw(|c| *c == "fast", |_| {}, |_| panic!());
    assert!(!cancel.cancelled());
    assert_eq!(
        active.get_mut(&1).unwrap().priority(),
        Some(Priority::BACKGROUND)
    );
    active.withdraw(|_| true, |_| {}, |j| assert_eq!(*j, 42));
    assert!(cancel.cancelled());
}
#[test]
fn changing_membership_and_incremental_order_match_reconstruction() {
    use trellis::collections::*;
    let graph = Graph::new();
    let mut ids = Ids::default();
    let mut source = graph.source("list", List::generated(&mut ids, 0..80), 5);
    let mut cache = MappedRows::new(&source.live(), |x| x * 2);
    for step in 0..500 {
        graph
            .transaction(|tx| {
                tx.edit_list(&mut source, |l| {
                    let mut rows = l.rows().to_vec();
                    if step % 3 == 0 {
                        rows.remove(step % 80);
                        rows.push((ids.fresh(), step));
                    }
                    rows[(step * 13) % 80].1 += 1;
                    let mut next = List::keyed(rows).unwrap();
                    next.move_to(step % 80, 79 - step % 80);
                    next
                });
                Ok(())
            })
            .unwrap();
        if step % 19 < 8 {
            let current = source.snapshot();
            assert_eq!(
                cache.read().map(|(k, v)| (*k, *v)).collect::<Vec<_>>(),
                current.map(|v| v * 2).rows()
            );
            assert_eq!(
                current.top_by(5, |v| v % 5),
                current
                    .clone()
                    .value
                    .as_ref()
                    .clone()
                    .order_by(|v| v % 5)
                    .take(5)
            );
        }
    }
}
#[test]
fn maps_sets_and_dynamic_children_publish_one_batch() {
    use trellis::collections::*;
    let g = Graph::new();
    let mut map = g.source::<_, Batch<u8>>("map", Map::new(), 3);
    let mut set = g.source::<_, Batch<u8>>("set", Set::new(), 3);
    let (_, mut selected) = map.live().input().key(4).subscribe(&g);
    let (_, mut events) = set.live().subscribe();
    g.transaction(|tx| {
        tx.edit_map(&mut map, |_| Map::from([(4, 5)]));
        tx.edit_map(&mut map, |_| Map::from([(4, 8)]));
        tx.edit_set(&mut set, |_| Set::from([1, 2]));
        tx.edit_set(&mut set, |_| Set::from([1]));
        Ok(())
    })
    .unwrap();
    assert_eq!(*selected.wait(), Some(8));
    assert!(matches!(events.wait().changes,Changes::Batch(b)if b.len()==1&&b[0].inserted==[1]));
    let mut x = g.value("x", 1);
    let y = g.value("y", 2);
    let mut children = g.value(
        "children",
        List::keyed(vec![(1, x.live().input()), (2, y.live().input())]).unwrap(),
    );
    let (_, mut parent) = children.live().input().collect_live().subscribe(&g);
    x.set(8);
    assert_eq!(parent.wait().rows(), &[(1, 8), (2, 2)]);
    children.publish(List::keyed(vec![(2, y.live().input())]).unwrap(), ());
    assert_eq!(parent.wait().rows(), &[(2, 2)]);
    x.set(4);
    assert!(parent.poll().is_none());
}

#[test]
fn bounded_diagnostics_inspect_only_selected_sources_and_record_no_payloads() {
    let g = Graph::new();
    g.capture_locations(true);
    let mut a = g.scope("project").child("language").value("regions", 1);
    let mut b = g.scope("project-extra").value("regions", 0);
    g.trace_target(Target::Scope("project".into()), 2);
    let mut span = a.live().span().unwrap();
    span.running();
    assert!(b.live().span().is_none());
    a.set(2);
    b.set(1);
    span.finish(std::time::Duration::ZERO);
    let traces = g.traces();
    assert_eq!(traces.len(), 2);
    let (cause, timing) = traces[1].span.unwrap();
    assert_eq!(cause, 0);
    assert_eq!(
        timing.total,
        timing.queue + timing.execution + timing.waiting
    );
    assert!(
        g.inspect()
            .iter()
            .all(|s| s.location.unwrap().file().ends_with("publication.rs"))
    );
    let (_, obs) = b.live().input().subscribe(&g);
    g.trace_target(obs.dependencies(), 8);
    a.set(3);
    b.set(3);
    assert_eq!(g.traces().len(), 1);
    assert_eq!(g.traces()[0].node, b.live().id());
    assert_eq!(g.with((&a.live(), &b.live()), |(a, b)| **a + **b), 6);
}

#[test]
fn multi_input_incremental_cut_excludes_later_writes_and_detects_gaps() {
    let g = Graph::new();
    g.verify_every(1);
    let mut a = g.source("a", 0i32, 2);
    let mut b = g.source("b", 0i32, 1);
    let inputs = (a.live().subscribe().1, b.live().subscribe().1);
    let mut sum = g.incremental(
        "sum",
        inputs,
        |(l, r)| **l + **r,
        |prior, _, (x, y)| {
            let mut n = *prior;
            for batch in [x, y] {
                match batch {
                    Delta::Unchanged => (),
                    Delta::Changes(v) => n += v.iter().map(|v| **v).sum::<i32>(),
                    Delta::Reset => return Advance::Rebuild,
                }
            }
            Advance::Replace(n)
        },
    );
    let mut tx = g.begin();
    tx.publish(&mut a, 2, 2);
    tx.publish(&mut b, -2, -2);
    tx.commit().unwrap();
    assert!(!sum.refresh());
    assert_eq!(sum.live().snapshot().revision, 0);
    a.publish(3, 1);
    assert!(sum.refresh());
    assert_eq!(*sum.live().snapshot(), 1);
    b.publish(0, 2);
    b.publish(6, 6);
    assert!(sum.refresh());
    assert_eq!(*sum.live().snapshot(), 9);
}

#[test]
fn eligibility_survives_aging_inherited_boosts_and_heap_reordering() {
    use std::time::{Duration, Instant};
    use trellis::work::*;
    let start = Instant::now();
    let mut q = Scheduler::new(128);
    let mut reference = Vec::new();
    for i in 0..128 {
        let priority = (i * 37) % 17;
        let when = start + Duration::from_micros(20 * i as u64);
        q.submit(i, Schedule::Every, Priority(priority), when, i % 3 == 0)
            .unwrap();
        q.inherit(&i, 1, Some(Priority(999)));
        if i % 5 != 0 {
            q.inherit(&i, 1, None)
        }
        let score = if i % 5 == 0 { 999 } else { priority };
        reference.push((i, score * 80 - i * 20));
    }
    let now = start + Duration::from_secs(5);
    reference.sort_by_key(|(_, score)| -score);
    for &(expected, _) in reference.iter().filter(|(k, _)| k % 3 != 0) {
        assert_eq!(q.pop_if(now, |_, idle| !*idle), Some((expected, false)));
    }
    assert_eq!(q.pop_if(now, |_, idle| !*idle), None);
    for &(expected, _) in reference.iter().filter(|(k, _)| k % 3 == 0) {
        assert_eq!(q.pop(now), Some((expected, true)));
    }
    assert!(q.pop(now).is_none());
}

#[test]
fn local_computations_track_shared_inputs_without_making_ui_state_send() {
    use std::{cell::Cell, rc::Rc};
    let g = Graph::new();
    let mut choose = g.local("focus", Rc::new(false));
    let mut first = g.value("first", 1);
    let mut second = g.value("second", 2);
    let focus = choose.live();
    let a = first.live();
    let b = second.live().input().map(|v| v * 2);
    let calls = Cell::new(0);
    let mut observed = g.observe_local(|r| {
        calls.set(calls.get() + 1);
        if **r.local(&focus) {
            *b.evaluate(r)
        } else {
            *r.get(&a)
        }
    });
    assert_eq!(*observed.snapshot(), 1);
    second.set(4);
    assert!(observed.poll().is_none());
    assert_eq!(calls.get(), 1);
    g.transaction(|tx| {
        tx.set_local(&mut choose, Rc::new(true));
        tx.set(&mut second, 5);
        Ok(())
    })
    .unwrap();
    assert_eq!(observed.poll().as_deref(), Some(&10));
    first.set(10);
    assert!(observed.poll().is_none());
    assert_eq!(calls.get(), 2);
}

#[test]
fn verification_recovers_from_an_incorrect_delta_without_leaking_the_value() {
    let g = Graph::new();
    let mut w = g.source("counter", 0u64, 4);
    let mut total = Incremental::new(&w.live(), |n| *n, |sum, d: &u64| *sum += *d);
    assert!(!w.sample_verification());
    g.verify_every(1);
    for n in 1..=40 {
        assert!(w.sample_verification());
        w.publish(n, 2);
        assert_eq!(*total.get(), n);
    }
    let errors = g.mismatches();
    assert_eq!(errors.len(), 32);
    assert_eq!(errors.last().unwrap().revision, w.snapshot().revision);
    assert_eq!(errors.last().unwrap().node, w.live().id());
}

#[test]
fn one_subscription_routes_key_changes_order_observations_and_history_loss() {
    use trellis::collections::*;
    let g = Graph::new();
    g.verify_every(1);
    let mut w = g.source("devices", List::keyed(vec![(8, 0)]).unwrap(), 1);
    let (_, mut sparse) = w.live().subscribe();
    let (_, mut broad) = w.live().subscribe();
    let mut index = Index::default();
    index.observe(3, 1);
    index.observe(8, 2);
    let mut predicates = Predicates::<Batch<i32>>::default();
    predicates.observe(4, |b| b.reordered);
    g.transaction(|tx| {
        tx.edit_list(&mut w, |_| List::keyed(vec![(3, 2), (8, 0)]).unwrap());
        Ok(())
    })
    .unwrap();
    assert_eq!(sparse.route(&mut index).unwrap().dirty, Set::from([1]));
    assert!(broad.route(&mut predicates).unwrap().dirty.is_empty());
    for _ in 0..2 {
        g.transaction(|tx| {
            tx.edit_list(&mut w, |v| v.clone().reverse());
            Ok(())
        })
        .unwrap();
        assert_eq!(broad.route(&mut predicates).unwrap().dirty, Set::from([4]));
    }
    index.forget(&8, 2);
    let lost = sparse.route(&mut index).unwrap();
    assert!(lost.reset);
    assert_eq!(lost.dirty, Set::from([1]));
    assert!(g.mismatches().is_empty());
}

#[test]
fn a_join_never_presents_a_torn_index_to_its_callback() {
    use std::sync::{Barrier, Once};
    let graph = Graph::new();
    let mut index = graph.value("index", 4usize);
    let mut list = graph.value("list", vec![0, 1, 2, 3, 4]);
    let barrier = Arc::new(Barrier::new(2));
    let gate = barrier.clone();
    let first = Once::new();
    let selected = index
        .live()
        .input()
        .map(move |v| {
            first.call_once(|| {
                gate.wait();
                gate.wait();
            });
            *v
        })
        .join(&list.live().input(), |i, items| items[*i]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            graph
                .transaction(|tx| {
                    tx.set(&mut index, 1);
                    tx.set(&mut list, vec![0, 1]);
                    Ok(())
                })
                .unwrap();
            barrier.wait()
        });
        assert_eq!(*selected.snapshot(&graph), 1);
    });
}

#[test]
fn a_read_makes_progress_when_every_computation_is_invalidated() {
    let g = Graph::new();
    let mut v = g.value("busy", 0);
    let live = v.live();
    let mut passes = 0;
    let value = g.read(|r| {
        passes += 1;
        assert!(passes <= 2);
        let result = *r.get(&live);
        v.set(result + 1);
        result
    });
    assert_eq!(value, 1);
}

#[test]
fn a_monitor_hears_once_of_any_number_of_changes_and_wakes_its_task() {
    use std::{
        pin::pin,
        sync::atomic::AtomicBool,
        task::{Context, Wake, Waker},
    };
    fn ready(monitor: &Monitor, waker: &Waker) -> bool {
        pin!(monitor.changed())
            .poll(&mut Context::from_waker(waker))
            .is_ready()
    }
    let idle = Waker::noop();
    let g = Graph::new();
    let mut a = g.value("a", 0);
    let mut b = g.local("b", 0);
    let monitor = g.monitor();
    assert!(!ready(&monitor, idle));
    a.set(1);
    assert!(ready(&monitor, idle));
    assert!(!ready(&monitor, idle));
    // Changes of every kind arrive, and any number of them as one.
    a.publish(2, ());
    b.set(1);
    g.transaction(|tx| {
        tx.set(&mut a, 3);
        Ok(())
    })
    .unwrap();
    assert!(ready(&monitor, idle));
    assert!(!ready(&monitor, idle));
    // A write that changes nothing is not a change.
    assert!(!a.set(3));
    g.transaction(|tx| {
        tx.set(&mut a, 3);
        Ok(())
    })
    .unwrap();
    assert!(!ready(&monitor, idle));
    // The inspector's own settings and findings are changes too.
    g.trace(4);
    assert!(ready(&monitor, idle));
    a.live().mismatch(0, "test");
    assert!(ready(&monitor, idle));
    // A task that is waiting is woken, from another thread too.
    struct Woken(AtomicBool);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Relaxed)
        }
    }
    let woken = Arc::new(Woken(AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let mut waiting = pin!(monitor.changed());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(!woken.0.load(Relaxed));
    std::thread::scope(|scope| {
        scope.spawn(|| a.set(4));
    });
    assert!(woken.0.load(Relaxed));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
    // Each monitor hears for itself, and a dropped one costs nothing.
    let other = g.monitor();
    a.set(5);
    assert!(ready(&monitor, idle) && ready(&other, idle));
    drop(other);
    a.set(6);
    assert!(ready(&monitor, idle));
}

#[test]
fn retry_runs_the_body_again_after_a_conflict_and_stops_at_its_limit() {
    use std::cell::Cell;
    let g = Graph::new();
    let mut stock = g.value("stock", 5);
    let mut order = g.value("order", 0);
    let available = stock.live();
    let (attempts, commits) = (Cell::new(0), Cell::new(0));
    let taken = g.retry(3, |tx| {
        attempts.set(attempts.get() + 1);
        let have = *tx.get(&available);
        // Somebody else takes one before the first attempt commits.
        if attempts.get() == 1 {
            stock.set(have - 1);
        }
        tx.set(&mut order, have);
        tx.after_commit(|| commits.set(commits.get() + 1));
        Ok(have)
    });
    assert_eq!(taken, Ok(4));
    assert_eq!((attempts.get(), commits.get()), (2, 1));
    assert_eq!(*order.snapshot(), 4);
    // When every attempt loses, nothing is written and no hook runs.
    attempts.set(0);
    let lost = g.retry(3, |tx| {
        attempts.set(attempts.get() + 1);
        let have = *tx.get(&available);
        stock.set(have + 1);
        tx.set(&mut order, have);
        tx.after_commit(|| commits.set(commits.get() + 1));
        Ok(())
    });
    assert_eq!(lost, Err(Conflict));
    assert_eq!((attempts.get(), commits.get()), (3, 1));
    assert_eq!((*order.snapshot(), *stock.snapshot()), (4, 7));
}
