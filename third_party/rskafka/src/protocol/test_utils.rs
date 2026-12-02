macro_rules! test_roundtrip {
    ($t:ty, $name:ident) => {
        #[allow(unused_imports)]
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig{fork: false, ..Default::default()})]
            #[test]
            fn $name(orig: $t) {
                #[allow(unused_imports)]
                use std::io::Cursor;

                let mut buf = Cursor::new(Vec::<u8>::new());
                match orig.write(&mut buf) {
                    Err(_) => {
                        // skip
                    }
                    Ok(()) => {
                        let l = buf.position();
                        buf.set_position(0);

                        let restored = <$t>::read(&mut buf).unwrap();
                        assert_eq!(orig, restored);

                        assert_eq!(buf.position(), l);
                    }
                }
            }
        }
    };
}

pub(crate) use test_roundtrip;

/// Vejas patch (ADR-0044): the heap of the tests, counted for each thread
/// while a measure runs, for the tests that bound what a decode takes.
#[allow(unsafe_code)]
pub mod heap {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    struct Counting;

    thread_local! {
        /// What this thread allocated less what it freed since its measure
        /// began, and the peak of that; none when no measure runs.
        static HELD: Cell<Option<(isize, isize)>> = const { Cell::new(None) };
    }

    fn count(bytes: isize) {
        // a thread being torn down counts nothing
        let _ = HELD.try_with(|held| {
            if let Some((now, peak)) = held.get() {
                let now = now + bytes;
                held.set(Some((now, peak.max(now))));
            }
        });
    }

    fn signed(n: usize) -> isize {
        isize::try_from(n).unwrap_or(isize::MAX)
    }

    // SAFETY: each call is the system allocator's, with the same arguments
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc(layout) };
            if !p.is_null() {
                count(signed(layout.size()));
            }
            p
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc_zeroed(layout) };
            if !p.is_null() {
                count(signed(layout.size()));
            }
            p
        }

        unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
            unsafe { System.dealloc(p, layout) };
            count(-signed(layout.size()));
        }

        unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let q = unsafe { System.realloc(p, layout, new_size) };
            if !q.is_null() {
                count(signed(new_size) - signed(layout.size()));
            }
            q
        }
    }

    #[global_allocator]
    static COUNTING: Counting = Counting;

    /// Runs `f`, and gives what it returned and the most the heap held, on
    /// this thread, above what it held before.
    pub fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
        HELD.with(|held| held.set(Some((0, 0))));
        let out = f();
        let (_, peak) = HELD.with(|held| held.take()).expect("a measure runs");
        (out, usize::try_from(peak).unwrap_or(0))
    }
}
