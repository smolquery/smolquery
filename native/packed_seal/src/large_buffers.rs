//! The allocator of this crate. A large buffer comes from the system and goes
//! back to it at once.
//!
//! The buffers of a seal are megabytes large and live for one row group. The
//! allocator of macOS keeps such a buffer when it is freed, and does not use it
//! for the next one: a seal of 5.3 million rows left 180 MB behind that nothing
//! held, and the next seal another 120 MB.
//!
//! A buffer is reserved, not promised: `MAP_NORESERVE`. The reader of a footer
//! reserves room for as many entries as the footer names, and a damaged one can
//! name two billion. Linux refuses to promise more memory than there is, and Rust
//! ends the whole node when it gets none. With this flag the reader goes on, finds
//! that the entries are not there, and answers an error.

use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::{copy_nonoverlapping, null_mut};

const LARGE_BYTES: usize = 256 << 10;
/// The smallest page of any system, and so the alignment of every mapping.
const PAGE_BYTES: usize = 4096;

pub struct Allocator;

fn is_large(layout: Layout) -> bool {
    layout.size() >= LARGE_BYTES && layout.align() <= PAGE_BYTES
}

// SAFETY: a layout alone decides who holds its memory, `System` or a mapping of
// its own, so memory goes back to where it came from. A new mapping is private,
// zeroed and aligned to a page.
unsafe impl GlobalAlloc for Allocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !is_large(layout) {
            return unsafe { System.alloc(layout) };
        }
        let protection = libc::PROT_READ | libc::PROT_WRITE;
        let kind = libc::MAP_PRIVATE | libc::MAP_ANON | libc::MAP_NORESERVE;
        let mapped = unsafe { libc::mmap(null_mut(), layout.size(), protection, kind, -1, 0) };
        if mapped == libc::MAP_FAILED {
            null_mut()
        } else {
            mapped.cast()
        }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if is_large(layout) {
            unsafe { self.alloc(layout) }
        } else {
            unsafe { System.alloc_zeroed(layout) }
        }
    }

    unsafe fn dealloc(&self, memory: *mut u8, layout: Layout) {
        if is_large(layout) {
            unsafe { libc::munmap(memory.cast(), layout.size()) };
        } else {
            unsafe { System.dealloc(memory, layout) }
        }
    }

    unsafe fn realloc(&self, memory: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let wanted = unsafe { Layout::from_size_align_unchecked(size, layout.align()) };
        if !is_large(layout) && !is_large(wanted) {
            return unsafe { System.realloc(memory, layout, size) };
        }
        let moved = unsafe { self.alloc(wanted) };
        if !moved.is_null() {
            unsafe { copy_nonoverlapping(memory, moved, layout.size().min(size)) };
            unsafe { self.dealloc(memory, layout) };
        }
        moved
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_buffer_keeps_its_bytes_when_it_becomes_large_and_small_again() {
        let mut bytes: Vec<u8> = Vec::new();
        for byte in 0..1_000_000u32 {
            bytes.push(byte as u8);
        }
        bytes.truncate(1000);
        bytes.shrink_to_fit();
        assert!(bytes.iter().zip(0u32..).all(|(&byte, at)| byte == at as u8));
        assert!(vec![0u8; 1_000_000].iter().all(|&byte| byte == 0));
    }
}
