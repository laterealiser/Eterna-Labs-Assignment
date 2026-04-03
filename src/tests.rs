use crate::{BoundedQueue, MpmcQueue};
use std::collections::HashSet;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

// ── Helpers ──────────────────────────────────────────────────────────────

fn make_queue(cap: usize) -> Arc<MpmcQueue<i64>> {
    Arc::new(MpmcQueue::new(cap))
}

// ── Basic single-threaded correctness ────────────────────────────────────

#[test]
fn fifo_order() {
    let q = MpmcQueue::new(4);
    q.push(1);
    q.push(2);
    q.push(3);
    assert_eq!(q.pop(), 1);
    assert_eq!(q.pop(), 2);
    assert_eq!(q.pop(), 3);
}

#[test]
fn capacity_one() {
    let q = MpmcQueue::new(1);
    q.push(42);
    assert!(q.try_push(99).is_err(), "should be full");
    assert_eq!(q.pop(), 42);
    assert!(q.try_pop().is_none(), "should be empty");
}

#[test]
fn try_push_when_full_returns_item() {
    let q: MpmcQueue<i32> = MpmcQueue::new(2);
    assert!(q.try_push(1).is_ok());
    assert!(q.try_push(2).is_ok());
    let rejected = q.try_push(3);
    assert_eq!(rejected, Err(3), "item must be returned on failure");
}

#[test]
fn try_pop_when_empty_returns_none() {
    let q: MpmcQueue<i32> = MpmcQueue::new(4);
    assert_eq!(q.try_pop(), None);
    q.push(7);
    assert_eq!(q.try_pop(), Some(7));
    assert_eq!(q.try_pop(), None);
}

#[test]
fn wrap_around_circular_buffer() {
    // Fill, drain halfway, fill again to exercise wrap-around.
    let q = MpmcQueue::new(4);
    for i in 0..4 {
        q.push(i);
    }
    for _ in 0..2 {
        q.pop();
    }
    for i in 4..6 {
        q.push(i);
    }
    // Remaining order: 2, 3, 4, 5
    assert_eq!(q.pop(), 2);
    assert_eq!(q.pop(), 3);
    assert_eq!(q.pop(), 4);
    assert_eq!(q.pop(), 5);
}

// ── Blocking behaviour ───────────────────────────────────────────────────

#[test]
fn push_blocks_until_space_available() {
    let q = make_queue(1);
    q.push(1); // fill it

    let q2 = Arc::clone(&q);
    let handle = thread::spawn(move || {
        let start = Instant::now();
        q2.push(2); // must block
        start.elapsed()
    });

    thread::sleep(Duration::from_millis(50));
    q.pop(); // create space

    let waited = handle.join().unwrap();
    assert!(
        waited >= Duration::from_millis(40),
        "producer should have waited at least 40 ms, waited {:?}",
        waited
    );
}

#[test]
fn pop_blocks_until_item_available() {
    let q = make_queue(4); // empty

    let q2 = Arc::clone(&q);
    let handle = thread::spawn(move || {
        let start = Instant::now();
        let v = q2.pop(); // must block
        (v, start.elapsed())
    });

    thread::sleep(Duration::from_millis(50));
    q.push(99);

    let (v, waited) = handle.join().unwrap();
    assert_eq!(v, 99);
    assert!(
        waited >= Duration::from_millis(40),
        "consumer should have waited at least 40 ms, waited {:?}",
        waited
    );
}

// ── Concurrent correctness (no lost / duplicate items) ───────────────────

fn mpmc_stress(producers: usize, consumers: usize, items_per_producer: usize, cap: usize) {
    let total = producers * items_per_producer;
    let q = make_queue(cap);
    let barrier = Arc::new(Barrier::new(producers + consumers));

    // Producers
    let mut prod_handles = Vec::new();
    for p in 0..producers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let start = p * items_per_producer;
        let handle = thread::spawn(move || {
            b.wait(); // all threads start together
            for i in start..(start + items_per_producer) {
                q.push(i as i64);
            }
        });
        prod_handles.push(handle);
    }

    // Consumers
    let received = Arc::new(Mutex::new(Vec::with_capacity(total)));
    let mut cons_handles = Vec::new();
    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let recv = Arc::clone(&received);
        // Each consumer pops total/consumers items.
        let items_to_consume = total / consumers;
        let handle = thread::spawn(move || {
            b.wait();
            let mut local = Vec::with_capacity(items_to_consume);
            for _ in 0..items_to_consume {
                local.push(q.pop());
            }
            recv.lock().unwrap().extend(local);
        });
        cons_handles.push(handle);
    }

    for h in prod_handles {
        h.join().unwrap();
    }
    for h in cons_handles {
        h.join().unwrap();
    }

    let mut results = received.lock().unwrap();
    results.sort();

    assert_eq!(results.len(), total, "no items should be lost");
    let unique: HashSet<_> = results.iter().collect();
    assert_eq!(unique.len(), total, "no item should appear twice");
    // Every value 0..total must be present.
    for i in 0..total as i64 {
        assert!(unique.contains(&i), "missing item {}", i);
    }
}

#[test]
fn stress_1p_1c() {
    mpmc_stress(1, 1, 10_000, 64);
}

#[test]
fn stress_2p_2c() {
    mpmc_stress(2, 2, 5_000, 64);
}

#[test]
fn stress_4p_4c() {
    mpmc_stress(4, 4, 2_500, 256);
}

#[test]
fn stress_8p_8c() {
    mpmc_stress(8, 8, 1_250, 1024);
}

#[test]
fn stress_16p_16c() {
    mpmc_stress(16, 16, 625, 1024);
}

#[test]
fn stress_asymmetric_many_prod_few_cons() {
    // 16 producers, 2 consumers – asymmetric load
    mpmc_stress(16, 2, 1_000, 256);
}

#[test]
fn stress_asymmetric_few_prod_many_cons() {
    // 2 producers, 16 consumers
    mpmc_stress(2, 16, 8_000, 256);
}
