use mpmc_queue::{BoundedQueue, MpmcQueue};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const BENCH_DURATION: Duration = Duration::from_secs(2);

/// Returns (total_pushes, total_pops, ops_per_sec)
fn run_bench(producers: usize, consumers: usize, capacity: usize) -> (u64, u64, u64) {
    let q: Arc<MpmcQueue<u64>> = Arc::new(MpmcQueue::new(capacity));
    let barrier = Arc::new(Barrier::new(producers + consumers + 1));

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Producers
    let mut prod_handles = Vec::new();
    for _ in 0..producers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let stop = Arc::clone(&stop);
        prod_handles.push(thread::spawn(move || {
            b.wait();
            let mut count = 0u64;
            let mut item = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                // If the queue is full, we might block here.
                // This is fine during the bench, but we need to unblock this for shutdown.
                q.push(item);
                item = item.wrapping_add(1);
                count += 1;
            }
            count
        }));
    }

    // Consumers
    let mut cons_handles = Vec::new();
    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let stop = Arc::clone(&stop);
        cons_handles.push(thread::spawn(move || {
            b.wait();
            let mut count = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                // If the queue is empty, we might block here.
                q.pop();
                count += 1;
            }
            count
        }));
    }

    barrier.wait();
    let start = Instant::now();
    thread::sleep(BENCH_DURATION);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let elapsed = start.elapsed().as_secs_f64();

    // --- DEADLOCK-FREE SHUTDOWN SEQUENCE ---

    // 1. Unblock producers: keep popping until all producers have exited.
    // Producers check 'stop' after push() returns. So we just need to make space.
    while prod_handles.iter().any(|h| !h.is_finished()) {
        let _ = q.try_pop();
        thread::yield_now();
    }
    let total_pushes: u64 = prod_handles.into_iter().map(|h| h.join().unwrap()).sum();

    // 2. Unblock consumers: keep pushing until all consumers have exited.
    // Consumers check 'stop' after pop() returns.
    while cons_handles.iter().any(|h| !h.is_finished()) {
        let _ = q.try_push(0);
        thread::yield_now();
    }
    let total_pops: u64 = cons_handles.into_iter().map(|h| h.join().unwrap()).sum();

    let ops = (total_pushes + total_pops) as f64 / elapsed;
    (total_pushes, total_pops, ops as u64)
}

fn print_header() {
    println!(
        "\n{:<10} {:<10} {:<10} {:<14} {:<14} {:<14}",
        "Producers", "Consumers", "Capacity", "Pushes", "Pops", "Ops/sec"
    );
    println!("{}", "-".repeat(74));
}

fn main() {
    println!("=== Bounded MPMC Queue Benchmark ===");
    println!("Bench duration per scenario: {:?}\n", BENCH_DURATION);

    // ── Symmetric workloads ──────────────────────────────────────────────────
    println!("[ Symmetric: equal producers and consumers ]");
    print_header();
    for &pairs in &[1usize, 2, 4, 8, 16] {
        for &cap in &[64usize, 256, 1024] {
            let (pushes, pops, ops) = run_bench(pairs, pairs, cap);
            println!(
                "{:<10} {:<10} {:<10} {:<14} {:<14} {:<14}",
                pairs, pairs, cap, pushes, pops, ops
            );
        }
    }

    // ── Asymmetric: many producers, few consumers ────────────────────────────
    println!("\n[ Asymmetric: 16 producers, 2 consumers ]");
    print_header();
    for &cap in &[64usize, 256, 1024] {
        let (pushes, pops, ops) = run_bench(16, 2, cap);
        println!(
            "{:<10} {:<10} {:<10} {:<14} {:<14} {:<14}",
            16, 2, cap, pushes, pops, ops
        );
    }

    // ── Asymmetric: few producers, many consumers ────────────────────────────
    println!("\n[ Asymmetric: 2 producers, 16 consumers ]");
    print_header();
    for &cap in &[64usize, 256, 1024] {
        let (pushes, pops, ops) = run_bench(2, 16, cap);
        println!(
            "{:<10} {:<10} {:<10} {:<14} {:<14} {:<14}",
            2, 16, cap, pushes, pops, ops
        );
    }

    println!("\nDone.");
}
