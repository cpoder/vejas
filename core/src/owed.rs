//! The dead letters the queue refused, kept until it takes them: a rule's
//! and a flow's.

use super::*;

/// How long a letter refused `tries` times waits for the next: 1 s, then 2,
/// 4 and so on up to 30, as a flow's.
pub(crate) fn refusal_pause(tries: u32) -> Duration {
    Duration::from_secs(1u64 << tries.saturating_sub(1).min(5)).min(Duration::from_secs(30))
}

/// The letters that wait, each a `K`, in the stream's order.
pub(crate) struct Letters<K> {
    kept: BTreeMap<MessageMark, K>,
    /// The tries the queue refused in a row, and when the next one is.
    tries: u32,
    next: Option<Instant>,
}

impl<K> Default for Letters<K> {
    fn default() -> Self {
        Letters { kept: BTreeMap::new(), tries: 0, next: None }
    }
}

impl<K> Letters<K> {
    pub(crate) fn is_empty(&self) -> bool {
        self.kept.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.kept.len()
    }

    pub(crate) fn has(&self, mark: MessageMark) -> bool {
        self.kept.contains_key(&mark)
    }

    /// The oldest.
    pub(crate) fn first(&self) -> Option<(&MessageMark, &K)> {
        self.kept.first_key_value()
    }

    /// The pause that the last refusal began.
    pub(crate) fn pause(&self) -> Duration {
        refusal_pause(self.tries)
    }

    /// How long until the next try, when letters wait.
    pub(crate) fn wait(&self) -> Option<Duration> {
        self.next.map(|at| at.saturating_duration_since(Instant::now()))
    }

    /// Whether letters wait and their next try has come.
    pub(crate) fn due(&self) -> bool {
        self.next.is_some_and(|at| at <= Instant::now())
    }

    /// Keep a letter behind those that wait already. The first one says when
    /// they are tried again.
    pub(crate) fn keep(&mut self, mark: MessageMark, letter: K) {
        self.kept.insert(mark, letter);
        if self.next.is_none() {
            self.put_off();
        }
    }

    fn put_off(&mut self) {
        self.tries = self.tries.saturating_add(1);
        self.next = Some(Instant::now() + refusal_pause(self.tries));
    }

    /// Give each letter that waits to `write`, in the stream's order: one that
    /// it takes is kept no longer. It stops at the first the queue refuses,
    /// with its words.
    pub(crate) fn write_each(&mut self, mut write: impl FnMut(MessageMark, &mut K) -> Result<(), String>) -> Result<(), String> {
        while let Some(mut first) = self.kept.first_entry() {
            let mark = *first.key();
            if let Err(refusal) = write(mark, first.get_mut()) {
                self.put_off();
                return Err(refusal);
            }
            first.remove();
        }
        self.tries = 0;
        self.next = None;
        Ok(())
    }

    /// Every letter that waits, the oldest first.
    pub(crate) fn each_mut(&mut self) -> impl Iterator<Item = &mut K> {
        self.kept.values_mut()
    }

    pub(crate) fn get_mut(&mut self, mark: MessageMark) -> Option<&mut K> {
        self.kept.get_mut(&mark)
    }

    /// Keep nothing any more.
    pub(crate) fn clear(&mut self) {
        *self = Letters::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_letter_waits_longer_each_time_up_to_thirty_seconds() {
        let pauses: Vec<u64> = (0..9).map(|tries| refusal_pause(tries).as_secs()).collect();
        assert_eq!(pauses, [1, 1, 2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(refusal_pause(u32::MAX).as_secs(), 30);
    }

    #[test]
    fn letters_are_written_first_to_last_up_to_the_first_refused() {
        let mark = |seq| MessageMark { seq, stored: None };
        let mut letters = Letters::default();
        for seq in [3, 1, 2] {
            letters.keep(mark(seq), seq);
        }
        assert!(!letters.due() && letters.wait().is_some());
        let mut written = Vec::new();
        let refused = letters.write_each(|_, &mut seq| {
            if seq == 3 {
                return Err("full".to_string());
            }
            written.push(seq);
            Ok(())
        });
        assert_eq!((refused, written, letters.len()), (Err("full".to_string()), vec![1, 2], 1));
        assert_eq!(letters.pause().as_secs(), 2);
        assert_eq!(letters.write_each(|_, _| Ok(())), Ok(()));
        assert!(letters.is_empty() && letters.wait().is_none());
        assert_eq!(letters.pause().as_secs(), 1);
    }
}
