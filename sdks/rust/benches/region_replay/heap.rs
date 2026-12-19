//! Single-threaded replay only. Keep allocator instrumentation out of CPU runs.
use mimalloc_safe::MiMalloc;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

thread_local! {
    static CALLS: Cell<usize> = const { Cell::new(0) };
    static REQUESTED: Cell<usize> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

fn request(size: usize) {
    CALLS.set(CALLS.get() + 1);
    REQUESTED.set(REQUESTED.get() + size);
    LIVE.set(LIVE.get() + size as isize);
}

#[global_allocator]
static GLOBAL: Counter = Counter;
struct Counter;

// SAFETY: all pointers, layouts and sizes are forwarded unchanged to MiMalloc.
// The counters are const-initialized thread-local integers and never allocate.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        request(layout.size());
        unsafe { MiMalloc.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        request(layout.size());
        unsafe { MiMalloc.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.set(LIVE.get() - layout.size() as isize);
        unsafe { MiMalloc.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        request(size);
        LIVE.set(LIVE.get() - layout.size() as isize);
        unsafe { MiMalloc.realloc(ptr, layout, size) }
    }
}

pub fn count(run: impl FnOnce()) {
    CALLS.set(0);
    REQUESTED.set(0);
    let start = LIVE.get();
    run();
    let (calls, bytes, remaining) = (CALLS.get(), REQUESTED.get(), LIVE.get() - start);
    println!("allocs={calls} requested={bytes} remaining={remaining}");
}

pub fn backlog<T>(frames: &[bytes::Bytes], mut decode: impl FnMut(&bytes::Bytes) -> (bool, T)) {
    // Exclude the storage for the queue slots and the resident input.
    let mut held = Vec::with_capacity(frames.len());
    let mut direct = 0;
    let start = LIVE.get();
    for frame in frames {
        let (typed, message) = decode(frame);
        direct += usize::from(typed);
        held.push(message);
    }
    let bytes = LIVE.get() - start;
    held.clear();
    let remaining = LIVE.get() - start;
    println!(
        "direct={direct} retained_heap={bytes} slot_size={} after_drop={remaining}",
        size_of::<T>()
    );
}
