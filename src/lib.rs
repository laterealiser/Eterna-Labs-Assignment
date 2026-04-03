use std::sync::{Condvar, Mutex};

// ─── Trait (as specified) ────────────────────────────────────────────────────

pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    /// Push an item into the queue. Blocks if the queue is full.
    fn push(&self, item: T);

    /// Pop an item from the queue. Blocks if the queue is empty.
    fn pop(&self) -> T;

    /// Try to push without blocking. Returns Err(item) if full.
    fn try_push(&self, item: T) -> Result<(), T>;

    /// Try to pop without blocking. Returns None if empty.
    fn try_pop(&self) -> Option<T>;
}

// ─── Internal State ──────────────────────────────────────────────────────────

struct Inner<T> {
    buffer: Vec<Option<T>>, // circular buffer; slots are None when empty
    head: usize,            // next index to pop from
    tail: usize,            // next index to push into
    count: usize,           // current number of items
    capacity: usize,
}

impl<T> Inner<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be >= 1");
        Inner {
            buffer: (0..capacity).map(|_| None).collect(),
            head: 0,
            tail: 0,
            count: 0,
            capacity,
        }
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.count == self.capacity
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Caller must ensure !is_full().
    #[inline]
    fn enqueue(&mut self, item: T) {
        self.buffer[self.tail] = Some(item);
        self.tail = (self.tail + 1) % self.capacity;
        self.count += 1;
    }

    /// Caller must ensure !is_empty().
    #[inline]
    fn dequeue(&mut self) -> T {
        let item = self.buffer[self.head].take().unwrap();
        self.head = (self.head + 1) % self.capacity;
        self.count -= 1;
        item
    }
}

// ─── MpmcQueue ───────────────────────────────────────────────────────────────

/// Bounded, blocking, multi-producer multi-consumer queue.
///
/// Design:
///   - A single `Mutex<Inner>` protects the circular buffer, head/tail indices,
///     and item count. This keeps the synchronisation surface small and
///     eliminates the possibility of ABA problems.
///   - Two `Condvar`s (`not_empty`, `not_full`) allow producers and consumers
///     to sleep efficiently instead of spinning, satisfying the blocking
///     contract of `push` / `pop` without burning CPU.
///
/// Trade-off vs. lock-free:
///   A single mutex limits parallelism on extremely hot paths (millions of
///   ops/sec from dozens of cores). For the workloads described in this task
///   (realistic thread counts, variable capacity) it is more than sufficient
///   and provably correct.
pub struct MpmcQueue<T> {
    inner: Mutex<Inner<T>>,
    not_empty: Condvar, // signalled by producers after enqueue
    not_full: Condvar,  // signalled by consumers after dequeue
}

impl<T: Send> BoundedQueue<T> for MpmcQueue<T> {
    fn new(capacity: usize) -> Self {
        MpmcQueue {
            inner: Mutex::new(Inner::new(capacity)),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    fn push(&self, item: T) {
        let mut guard = self.inner.lock().unwrap();
        // Block until there is space.
        while guard.is_full() {
            guard = self.not_full.wait(guard).unwrap();
        }
        guard.enqueue(item);
        // Wake exactly one sleeping consumer.
        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut guard = self.inner.lock().unwrap();
        // Block until there is an item.
        while guard.is_empty() {
            guard = self.not_empty.wait(guard).unwrap();
        }
        let item = guard.dequeue();
        // Wake exactly one sleeping producer.
        self.not_full.notify_one();
        item
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();
        if guard.is_full() {
            return Err(item);
        }
        guard.enqueue(item);
        self.not_empty.notify_one();
        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        if guard.is_empty() {
            return None;
        }
        let item = guard.dequeue();
        self.not_full.notify_one();
        Some(item)
    }
}

// SAFETY: The Mutex guarantees exclusive access to the inner buffer.
// The Condvars are also Send + Sync. T: Send is required by the trait.
unsafe impl<T: Send> Send for MpmcQueue<T> {}
unsafe impl<T: Send> Sync for MpmcQueue<T> {}

#[cfg(test)]
mod tests;
