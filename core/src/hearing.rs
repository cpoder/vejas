//! Whether a watch of a bucket still hears it. The server that carries a watch
//! can stop following the bucket's stream and go on saying that the watch is
//! there: its heartbeats come, and nothing else. What the watch gave is held
//! against what the bucket holds.

/// What one look says.
#[derive(Debug, PartialEq)]
pub(crate) enum Heard {
    /// Nothing says that the watch misses a write.
    Well,
    /// The bucket held, a second ago, a write that the watch has not given.
    Suspect,
    /// So it was at two looks in a row: the watch is to be opened again. `say`
    /// for the first time since a watch gave something new.
    Deaf { say: bool },
}

/// What is known of the watches of one bucket, from one opening to the next.
#[derive(Default)]
pub(crate) struct Hearing {
    /// The highest revision that a watch gave.
    given: u64,
    /// The bucket's last sequence at the look before.
    before: u64,
    /// The bucket holds nothing after `given` up to this sequence.
    nothing_to: u64,
    /// What `given` was at the look before, if that look was suspect.
    suspect: Option<u64>,
    /// Said, and nothing new given since.
    said: bool,
}

impl Hearing {
    /// A watch was opened: its first look has no look before it.
    pub(crate) fn opened(&mut self) {
        self.before = 0;
        self.suspect = None;
    }

    /// The watch gave a write of this revision.
    pub(crate) fn gave(&mut self, revision: u64) {
        if revision > self.given {
            self.given = revision;
            self.suspect = None;
            self.said = false;
        }
    }

    /// One look, a second after the one before: `last` is the bucket's last
    /// sequence now, and `after` asks the revision of the first write that the
    /// bucket holds after one. It is asked only when the bucket went past what
    /// the watch gave. A write that was purged or aged out is not held, and an
    /// error changes nothing.
    pub(crate) fn look(&mut self, last: u64, after: impl FnOnce(u64) -> Result<Option<u64>, String>) -> Heard {
        let before = std::mem::replace(&mut self.before, last);
        if before <= self.given.max(self.nothing_to) {
            return Heard::Well;
        }
        match after(self.given) {
            Err(_) => Heard::Well,
            Ok(Some(written)) if written <= before => {
                if self.suspect.replace(self.given) != Some(self.given) {
                    return Heard::Suspect;
                }
                self.suspect = None;
                Heard::Deaf { say: !std::mem::replace(&mut self.said, true) }
            }
            Ok(_) => {
                self.nothing_to = before;
                self.suspect = None;
                Heard::Well
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/hearing.rs"]
mod tests;
