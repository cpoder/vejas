//! The one door of the log: what the process writes on its standard error.
//! The `eprintln!` of the runtime and of this crate both end here, so that a
//! line goes through the masks of its process, whoever writes it.

use std::borrow::Cow;
use std::cell::Cell;
use std::io::Write as _;
use std::sync::OnceLock;

type Mask = fn(&str) -> String;

static MASK: OnceLock<Mask> = OnceLock::new();

thread_local!(static MASKING: Cell<bool> = const { Cell::new(false) });

/// What is written for a line that the masks would have to read while they are
/// being read or renewed on the same thread: it would wait for itself.
const WITHHELD: &str = "[vejas] a line written while the masks were being read is withheld";

/// The masks of this process. The runtime sets them before its first line; a
/// bridge sets none, and its lines are written as they are.
pub fn mask_with(mask: Mask) {
    let _ = MASK.set(mask);
}

/// `text` as this process shows it: masked when a mask is set.
pub fn masked(text: &str) -> Cow<'_, str> {
    MASK.get().map_or(Cow::Borrowed(text), |mask| Cow::Owned(through(*mask, text)))
}

fn through(mask: Mask, text: &str) -> String {
    let masking = Masking::raise();
    if masking.0 == Some(true) {
        return WITHHELD.to_string();
    }
    mask(text)
}

/// The thread's flag, up while this lives, then as it was found, after a panic
/// too. A thread that is ending has no flag left, and nothing of the masks to
/// wait for.
struct Masking(Option<bool>);

impl Masking {
    fn raise() -> Masking {
        Masking(MASKING.try_with(|masking| masking.replace(true)).ok())
    }
}

impl Drop for Masking {
    fn drop(&mut self) {
        if let Some(found) = self.0 {
            let _ = MASKING.try_with(|masking| masking.set(found));
        }
    }
}

/// Run `renew`, the masks' own work: a line it writes is withheld, never
/// waited for.
pub fn masking<T>(renew: impl FnOnce() -> T) -> T {
    let _masking = Masking::raise();
    renew()
}

/// Write a line of the log.
pub fn line(args: std::fmt::Arguments) {
    match MASK.get() {
        Some(mask) => write(through(*mask, &args.to_string())),
        None => write(args.to_string()),
    }
}

/// Write a line as it is, also while the masks are renewed: for what the masks
/// say of themselves, which holds no value.
pub fn unmasked(args: std::fmt::Arguments) {
    write(args.to_string());
}

/// In one write, so that no line is cut by another.
fn write(mut line: String) {
    line.push('\n');
    let _ = std::io::stderr().write_all(line.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mask_that_writes_a_line_does_not_wait_for_itself() {
        fn writes(text: &str) -> String {
            format!("{}|{text}", through(writes, "inner"))
        }
        assert_eq!(through(writes, "outer"), format!("{WITHHELD}|outer"));
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    #[test]
    fn a_line_written_while_the_masks_are_renewed_is_withheld() {
        // a renewal inside another one leaves the flag up
        let said = masking(|| {
            masking(|| ());
            through(str::to_uppercase, "inside")
        });
        assert_eq!(said, WITHHELD);
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    #[test]
    fn a_panic_inside_the_masks_leaves_the_flag_down() {
        assert!(std::panic::catch_unwind(|| masking(|| panic!("of the masks"))).is_err());
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    #[test]
    fn every_line_of_the_crate_goes_through_the_door() {
        // written in two halves, so that this file is not one that names them
        let doors = [concat!("std::", "eprintln"), concat!("std", "err()")];
        let mut others = Vec::new();
        for entry in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src")).unwrap() {
            let path = entry.unwrap().path();
            let text = std::fs::read_to_string(&path).unwrap();
            if !path.ends_with("said.rs") && doors.iter().any(|door| text.contains(door)) {
                others.push(path);
            }
        }
        assert!(others.is_empty(), "{others:?} write beside said.rs");
    }
}
