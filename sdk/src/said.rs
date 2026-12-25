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
/// reading one on the same thread: it would wait for itself.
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
    // a thread that is ending has no flag left, and nothing of the masks to wait for
    if MASKING.try_with(|masking| masking.replace(true)) == Ok(true) {
        return WITHHELD.to_string();
    }
    let shown = mask(text);
    let _ = MASKING.try_with(|masking| masking.set(false));
    shown
}

/// Write a line of the log.
pub fn line(args: std::fmt::Arguments) {
    let Some(mask) = MASK.get() else {
        return std::eprintln!("{args}");
    };
    let mut line = through(*mask, &args.to_string());
    line.push('\n');
    // in one write, so that no line is cut by another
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
