use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[repr(align(64))]
struct CachePadded<T>(T);

struct SpscRingInner {
    buf: Box<[UnsafeCell<f32>]>,
    cap: usize,
    mask: usize,
    write_idx: CachePadded<AtomicUsize>,
    read_idx: CachePadded<AtomicUsize>,
}

// Safety: SpscRingInner is only accessed through single-producer (AudioRingProducer)
// and single-consumer (AudioRingConsumer) handles, which enforce disjoint slot access
// via Acquire/Release ordering on `write_idx` and `read_idx`.
unsafe impl Send for SpscRingInner {}
unsafe impl Sync for SpscRingInner {}

/// Producer half of a lock-free single-producer single-consumer `f32` ring buffer.
pub struct AudioRingProducer {
    inner: Arc<SpscRingInner>,
}

/// Consumer half of a lock-free single-producer single-consumer `f32` ring buffer.
pub struct AudioRingConsumer {
    inner: Arc<SpscRingInner>,
}

/// Create a lock-free SPSC ring buffer with capacity rounded up to a power of two.
pub fn spsc_ring(min_capacity: usize) -> (AudioRingProducer, AudioRingConsumer) {
    let cap = min_capacity.max(2).next_power_of_two();
    let mut vec = Vec::with_capacity(cap);
    for _ in 0..cap {
        vec.push(UnsafeCell::new(0.0));
    }
    let inner = Arc::new(SpscRingInner {
        buf: vec.into_boxed_slice(),
        cap,
        mask: cap - 1,
        write_idx: CachePadded(AtomicUsize::new(0)),
        read_idx: CachePadded(AtomicUsize::new(0)),
    });
    (
        AudioRingProducer {
            inner: Arc::clone(&inner),
        },
        AudioRingConsumer { inner },
    )
}

impl AudioRingProducer {
    pub fn capacity(&self) -> usize {
        self.inner.cap
    }

    pub fn available_read(&self) -> usize {
        let w = self.inner.write_idx.0.load(Ordering::Relaxed);
        let r = self.inner.read_idx.0.load(Ordering::Acquire);
        w.wrapping_sub(r)
    }

    pub fn available_write(&self) -> usize {
        self.inner.cap - self.available_read()
    }

    /// Push as many samples from `src` as fit without blocking or allocating.
    /// Returns the number of samples written.
    pub fn push_slice(&mut self, src: &[f32]) -> usize {
        let w = self.inner.write_idx.0.load(Ordering::Relaxed);
        let r = self.inner.read_idx.0.load(Ordering::Acquire);
        let free = self.inner.cap - w.wrapping_sub(r);
        let n = src.len().min(free);
        if n == 0 {
            return 0;
        }

        let start = w & self.inner.mask;
        let first = n.min(self.inner.cap - start);
        let second = n - first;

        // Safety: `n <= free`, so slots `[w .. w + n)` are exclusively owned by the producer
        // until `write_idx` is published with `Ordering::Release`.
        unsafe {
            let base = self.inner.buf.as_ptr() as *mut f32;
            std::ptr::copy_nonoverlapping(src.as_ptr(), base.add(start), first);
            if second > 0 {
                std::ptr::copy_nonoverlapping(src.as_ptr().add(first), base, second);
            }
        }

        self.inner.write_idx.0.store(w.wrapping_add(n), Ordering::Release);
        n
    }
}

impl AudioRingConsumer {
    pub fn capacity(&self) -> usize {
        self.inner.cap
    }

    pub fn available_read(&self) -> usize {
        let r = self.inner.read_idx.0.load(Ordering::Relaxed);
        let w = self.inner.write_idx.0.load(Ordering::Acquire);
        w.wrapping_sub(r)
    }

    /// Peek a single sample at `offset` from the current read position without advancing.
    pub fn peek(&self, offset: usize) -> Option<f32> {
        let r = self.inner.read_idx.0.load(Ordering::Relaxed);
        let w = self.inner.write_idx.0.load(Ordering::Acquire);
        if offset >= w.wrapping_sub(r) {
            return None;
        }
        let idx = r.wrapping_add(offset) & self.inner.mask;
        // Safety: `offset < avail`, so `idx` was published by the producer before `w`.
        Some(unsafe { *self.inner.buf[idx].get() })
    }

    /// Pop up to `dst.len()` samples into `dst`. Returns the number of samples read.
    pub fn pop_slice(&mut self, dst: &mut [f32]) -> usize {
        let r = self.inner.read_idx.0.load(Ordering::Relaxed);
        let w = self.inner.write_idx.0.load(Ordering::Acquire);
        let avail = w.wrapping_sub(r);
        let n = dst.len().min(avail);
        if n == 0 {
            return 0;
        }

        let start = r & self.inner.mask;
        let first = n.min(self.inner.cap - start);
        let second = n - first;

        // Safety: `n <= avail`, so slots `[r .. r + n)` are exclusively owned by the consumer
        // until `read_idx` is advanced with `Ordering::Release`.
        unsafe {
            let base = self.inner.buf.as_ptr() as *const f32;
            std::ptr::copy_nonoverlapping(base.add(start), dst.as_mut_ptr(), first);
            if second > 0 {
                std::ptr::copy_nonoverlapping(base, dst.as_mut_ptr().add(first), second);
            }
        }

        self.inner.read_idx.0.store(r.wrapping_add(n), Ordering::Release);
        n
    }

    /// Pop `dst.len()` samples only if all `dst.len()` samples are available.
    pub fn pop_exact(&mut self, dst: &mut [f32]) -> bool {
        let r = self.inner.read_idx.0.load(Ordering::Relaxed);
        let w = self.inner.write_idx.0.load(Ordering::Acquire);
        let avail = w.wrapping_sub(r);
        if avail < dst.len() {
            return false;
        }
        self.pop_slice(dst) == dst.len()
    }

    /// Discard up to `count` samples from the read end. Returns the number discarded.
    pub fn skip(&mut self, count: usize) -> usize {
        let r = self.inner.read_idx.0.load(Ordering::Relaxed);
        let w = self.inner.write_idx.0.load(Ordering::Acquire);
        let avail = w.wrapping_sub(r);
        let n = count.min(avail);
        if n > 0 {
            self.inner.read_idx.0.store(r.wrapping_add(n), Ordering::Release);
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraparound_and_exact_pop() {
        let (mut prod, mut cons) = spsc_ring(8);
        assert_eq!(prod.capacity(), 8);

        let a = [1.0, 2.0, 3.0, 4.0, 5.0];
        assert_eq!(prod.push_slice(&a), 5);
        assert_eq!(cons.available_read(), 5);

        let mut out = [0.0; 3];
        assert!(cons.pop_exact(&mut out));
        assert_eq!(out, [1.0, 2.0, 3.0]);

        let b = [6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0];
        assert_eq!(prod.push_slice(&b), 6); // 2 already in ring, cap 8 -> 6 fit
        assert_eq!(cons.available_read(), 8);

        let mut all = [0.0; 8];
        assert_eq!(cons.pop_slice(&mut all), 8);
        assert_eq!(all, [4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0]);
        assert_eq!(cons.available_read(), 0);
    }

    #[test]
    fn multithreaded_spsc_integrity() {
        const TOTAL: usize = 200_000;
        let (mut prod, mut cons) = spsc_ring(1024);

        let t = std::thread::spawn(move || {
            let mut sent = 0usize;
            let mut batch = [0.0f32; 137];
            while sent < TOTAL {
                let n = (TOTAL - sent).min(batch.len());
                for (i, slot) in batch[..n].iter_mut().enumerate() {
                    *slot = (sent + i) as f32;
                }
                let pushed = prod.push_slice(&batch[..n]);
                sent += pushed;
                if pushed == 0 {
                    std::thread::yield_now();
                }
            }
        });

        let mut recvd = 0usize;
        let mut buf = [0.0f32; 97];
        while recvd < TOTAL {
            let n = cons.pop_slice(&mut buf);
            for (i, &val) in buf[..n].iter().enumerate() {
                assert_eq!(val, (recvd + i) as f32);
            }
            recvd += n;
            if n == 0 {
                std::thread::yield_now();
            }
        }
        t.join().unwrap();
    }
}
