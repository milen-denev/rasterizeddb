//! The process's allocator: the system's, but every block is wiped before it
//! goes back.
//!
//! Key material lives in `SecretBuf` pages, and the buffers this crate
//! fills with secrets are `Zeroizing`. That still leaves copies nobody here
//! controls: the TLS library's record buffers (a wrap's plaintext, an
//! unwrap's answer), the store client's reply buffers, `serde_json`'s
//! scratch, a `Vec` that grew and left its old block behind. Freed heap is
//! where those copies would linger, readable by the next bug that reads
//! memory it should not. Wiping every block on free (and the old block on a
//! move) closes that for all of them at once. A key service allocates
//! little, so the cost does not show.
//!
//! `explicit_bzero` is used because a plain `memset` before `free` is a dead
//! store the compiler may remove.

use std::alloc::{GlobalAlloc, Layout, System};

pub struct Zeroing;

#[inline]
unsafe fn wipe(p: *mut u8, n: usize) {
    if n == 0 {
        return;
    }
    #[cfg(target_os = "linux")]
    unsafe {
        libc::explicit_bzero(p.cast(), n)
    };
    #[cfg(not(target_os = "linux"))]
    unsafe {
        for i in 0..n {
            std::ptr::write_volatile(p.add(i), 0);
        }
        std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
    }
}

unsafe impl GlobalAlloc for Zeroing {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe {
            wipe(p, layout.size());
            System.dealloc(p, layout)
        }
    }

    /// Always a new block: `realloc` in place could hand a shrunk tail back
    /// to the allocator unwiped, and a move would leave the old block as it
    /// was.
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        unsafe {
            let new_layout = Layout::from_size_align_unchecked(new_size, layout.align());
            let q = System.alloc(new_layout);
            if !q.is_null() {
                std::ptr::copy_nonoverlapping(p, q, layout.size().min(new_size));
                wipe(p, layout.size());
                System.dealloc(p, layout);
            }
            q
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn blocks_still_work_through_moves() {
        let mut v: Vec<u8> = Vec::new();
        for i in 0..100_000u32 {
            v.push((i % 251) as u8);
        }
        assert!(v.iter().enumerate().all(|(i, b)| *b == (i as u32 % 251) as u8));
        v.truncate(10);
        v.shrink_to_fit();
        assert_eq!(v, (0..10u8).collect::<Vec<_>>());
    }
}
