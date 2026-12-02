//! A counting global allocator — Velox's equivalent of Redis' zmalloc.
//!
//! Every allocation and deallocation adjusts a counter, so `used_memory()` is
//! exact and automatically reflects frees made by eviction or DEL. A single
//! global atomic would be a contended cacheline at multi-million ops/s, so
//! the count is sharded over 64 cacheline-padded slots picked from the
//! pointer's bits: an allocation and its matching free land in the same slot
//! (the sum stays exact), while concurrent threads scatter across slots.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

const SLOTS: usize = 64;

#[repr(align(64))]
struct Slot(AtomicIsize);

#[allow(clippy::declare_interior_mutable_const)]
const ZERO: Slot = Slot(AtomicIsize::new(0));
static COUNTS: [Slot; SLOTS] = [ZERO; SLOTS];

#[inline]
fn slot(ptr: *mut u8) -> &'static AtomicIsize {
    // Bits 6.. of the address: same pointer -> same slot; neighboring
    // allocations spread over slots.
    &COUNTS[(ptr as usize >> 6) & (SLOTS - 1)].0
}

pub struct CountingAlloc;

/// Bytes currently allocated on the heap, process-wide.
pub fn used_memory() -> usize {
    let sum: isize = COUNTS.iter().map(|s| s.0.load(Ordering::Relaxed)).sum();
    sum.max(0) as usize
}

// SAFETY: delegates every operation to the system allocator unchanged; the
// counters are advisory and never affect allocation behavior.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc(layout);
        if !p.is_null() {
            slot(p).fetch_add(layout.size() as isize, Ordering::Relaxed);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc_zeroed(layout);
        if !p.is_null() {
            slot(p).fetch_add(layout.size() as isize, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        slot(ptr).fetch_sub(layout.size() as isize, Ordering::Relaxed);
        System.dealloc(ptr, layout);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = System.realloc(ptr, layout, new_size);
        if !p.is_null() {
            slot(ptr).fetch_sub(layout.size() as isize, Ordering::Relaxed);
            slot(p).fetch_add(new_size as isize, Ordering::Relaxed);
        }
        p
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counter_counts_live_allocations() {
        // The counter is process-global and other tests allocate in parallel,
        // so only one direction is assertable: while this 8 MB buffer lives,
        // the count of live bytes can never be below 8 MB.
        let v: Vec<u8> = Vec::with_capacity(8 << 20);
        assert!(used_memory() >= 8 << 20);
        drop(v);
    }
}
