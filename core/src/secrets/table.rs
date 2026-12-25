// The one table of secret values (ADR-0008, amended 2026-12-24).
//
// Every reader of a reference reads it here: a flow's `secret()`, a unit's
// manifest, a service's declaration, `/secrets`. The store is asked at the
// first read, then once every [`EVERY`] by one thread for the process, so no
// run waits for a refresh and a value changed in the store is used within that
// time, or at once when a system refuses a credential ([`Table::soon`]). A
// store that gives no answer changes nothing: the last value stands.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{remember, Missing, SecretStore, SetNote, Stamp};

/// How long a value is taken as it stands before the store is asked again.
pub(super) const EVERY: Duration = Duration::from_secs(30);
/// How long after a turn that asked the store a refused credential asks for
/// no other.
pub(super) const SOONEST: Duration = Duration::from_secs(5);
/// An entry that no unit names and no run read for this long goes.
const IDLE: Duration = Duration::from_secs(3600);
/// The paths of a Vault read at once in the first round; as many of them in a
/// row without an answer end the round.
const READERS: usize = 16;

struct Entry {
    /// The store's last answer: the value, or why it has none. Empty until it
    /// gave one.
    answer: Option<Result<String, String>>,
    /// Why the store gives no answer, from its first failed read to the next
    /// answer.
    trouble: Option<String>,
    /// The last read was refused this path ([`Missing::refused`]).
    refused: bool,
    read_at: Instant,
    used_at: Instant,
    /// The secrets file as it stood when the entry was read.
    stamp: Option<Stamp>,
    /// A read is under way: the others wait for it, or take what stands.
    asking: bool,
    /// The reads that landed: a reader that waited learns that one did.
    flights: u64,
    /// The sets made: a read begun before a set says nothing after it.
    sets: u64,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, Entry>,
    /// The references the workspace's files name: they stay in the table, so
    /// that a unit that read one at its start learns of its change.
    declared: BTreeSet<String>,
    /// Those that share an environment variable with another, with the error.
    clashes: HashMap<String, String>,
    /// The references whose value changed, until the thread takes them.
    changed: BTreeSet<String>,
    /// When the last turn that asked the store began.
    began: Option<Instant>,
    /// The next turn reads every entry, due or not.
    hurried: bool,
    /// The threads of a first round still reading.
    readers: usize,
    /// What the log has yet to say, until the thread's turn: for each cause
    /// (none: they are read again), with whether a value stands, the
    /// references.
    unsaid: BTreeMap<(Option<String>, bool), BTreeSet<String>>,
}

/// A store's error without the path it was reading, so that one cause reads
/// as one whatever the reference.
fn cause(why: &str) -> String {
    match why.split_once(" reading \"").and_then(|(before, path)| Some((before, path.split_once('"')?.1))) {
        Some((before, after)) => format!("{before}{after}"),
        None => why.to_string(),
    }
}

/// The lines of a turn: one for each cause, whatever the number of references.
/// Those read again come last: a read that failed and the turn that found the
/// value again may both be of one turn, and the log ends on how it stands.
fn lines(unsaid: BTreeMap<(Option<String>, bool), BTreeSet<String>>) -> Vec<String> {
    let (again, unreadable): (Vec<_>, Vec<_>) = unsaid.into_iter().partition(|((why, _), _)| why.is_none());
    unreadable
        .into_iter()
        .chain(again)
        .map(|((why, stands), references)| {
            let count = references.len();
            let mut named: Vec<String> = references.iter().take(5).map(|reference| format!("{reference:?}")).collect();
            if count > 5 {
                named.push(format!("… and {} others", count - 5));
            }
            let named = named.join(", ");
            let (secrets, are, values, stand) = match count {
                1 => ("secret", "is", "value", "stands"),
                _ => ("secrets", "are", "values", "stand"),
            };
            match why {
                None => format!("[vejas] {count} {secrets} {are} read again ({named})"),
                Some(why) if stands => format!("[vejas] {count} {secrets} {are} unreadable, the {values} read last {stand}: {why} ({named})"),
                Some(why) => format!("[vejas] {count} {secrets} {are} unreadable: {why} ({named})"),
            }
        })
        .collect()
}

/// The entries a read of the store is under way for. Dropped at the end of
/// the read, one that panicked included: none stays asked for, and whoever
/// waited goes on.
struct Asking<'a> {
    table: &'a Table,
    /// Those not landed, each with its count of sets when the read began.
    due: Vec<(String, u64)>,
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        let mut state = self.table.state();
        for (reference, sets) in &self.due {
            if let Some(entry) = state.entries.get_mut(reference).filter(|entry| entry.sets == *sets) {
                entry.asking = false;
            }
        }
        self.table.landed.notify_all();
    }
}

pub struct Table {
    store: Arc<dyn SecretStore>,
    state: Mutex<State>,
    /// Signalled when a read lands.
    landed: Condvar,
    /// Signalled when a turn is asked for before its time.
    rung: Condvar,
}

fn entry<'a>(state: &'a mut State, reference: &str) -> &'a mut Entry {
    if !state.entries.contains_key(reference) {
        let now = Instant::now();
        let new = Entry { answer: None, trouble: None, refused: false, read_at: now, used_at: now, stamp: None, asking: false, flights: 0, sets: 0 };
        state.entries.insert(reference.to_string(), new);
    }
    state.entries.get_mut(reference).expect("just put there")
}

/// What an entry gives a reader.
fn given(entry: &Entry) -> Result<String, Missing> {
    match &entry.answer {
        Some(Ok(value)) => Ok(value.clone()),
        Some(Err(why)) => Err(Missing { error: why.clone(), later: false, refused: false }),
        None => Err(Missing { error: entry.trouble.clone().unwrap_or_default(), later: true, refused: entry.refused }),
    }
}

/// A read that lands: an answer is taken, a failure to answer changes nothing
/// but the entry's trouble. `sets` is the entry's count when the read began.
fn land(state: &mut State, reference: &str, sets: u64, stamp: Option<Stamp>, got: Result<String, Missing>) {
    let Some(entry) = state.entries.get_mut(reference).filter(|entry| entry.sets == sets) else { return };
    entry.asking = false;
    entry.flights += 1;
    entry.read_at = Instant::now();
    entry.stamp = stamp;
    entry.refused = got.as_ref().is_err_and(|missing| missing.refused);
    let answer = match got {
        Ok(value) => Ok(value),
        Err(missing) if !missing.later => Err(missing.error),
        Err(missing) => {
            if entry.trouble.is_none() {
                let stands = matches!(entry.answer, Some(Ok(_)));
                let said = (Some(cause(&missing.error)), stands);
                state.unsaid.entry(said).or_default().insert(reference.to_string());
            }
            entry.trouble = Some(missing.error);
            return;
        }
    };
    if entry.trouble.take().is_some() {
        state.unsaid.entry((None, false)).or_default().insert(reference.to_string());
    }
    if let Ok(value) = &answer {
        remember(value);
    }
    if entry.answer.as_ref().is_some_and(|old| old.as_ref().ok() != answer.as_ref().ok()) {
        state.changed.insert(reference.to_string());
    }
    entry.answer = Some(answer);
}

impl Table {
    pub(super) fn new(store: Arc<dyn SecretStore>) -> Self {
        Table { store, state: Default::default(), landed: Condvar::new(), rung: Condvar::new() }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A system refused a credential: the next turn reads every entry, and the
    /// thread is woken for it, unless a turn asked the store less than
    /// [`SOONEST`] ago. Nothing is waited for.
    pub(super) fn soon(&self, now: Instant) {
        let mut state = self.state();
        if state.began.is_none_or(|began| now.saturating_duration_since(began) >= SOONEST) {
            state.hurried = true;
            self.rung.notify_all();
        }
    }

    /// The thread's rest between two turns: `time`, or until [`Table::soon`].
    pub(super) fn nap(&self, time: Duration) {
        let state = self.state();
        drop(self.rung.wait_timeout_while(state, time, |state| !state.hurried));
    }

    /// The references the workspace names, from its inventory, at load and at
    /// each reload. Two that read one environment variable are both an error.
    pub(super) fn declare(&self, references: BTreeSet<String>) {
        let mut readers: BTreeMap<String, Vec<&String>> = BTreeMap::new();
        for reference in &references {
            if let Some(variable) = self.store.variable(reference) {
                readers.entry(variable).or_default().push(reference);
            }
        }
        let mut clashes = HashMap::new();
        for (variable, sharing) in readers.iter().filter(|(_, sharing)| sharing.len() > 1) {
            for reference in sharing {
                let others: Vec<String> = sharing.iter().filter(|other| *other != reference).map(|other| format!("{other:?}")).collect();
                let why = format!(
                    "secret {reference:?} and {} read one environment variable, {variable}, and must be written the same way",
                    others.join(", ")
                );
                clashes.insert((*reference).clone(), why);
            }
        }
        let mut state = self.state();
        for (reference, why) in &clashes {
            if state.clashes.get(reference) != Some(why) {
                eprintln!("[vejas] {why}");
            }
        }
        state.clashes = clashes;
        state.declared = references;
    }

    /// Read the declared references the store was never asked for, and wait
    /// `wait` at most for it: what a reference holds is then among the values
    /// the masks know. A file and the environment answer all at once, a Vault
    /// one path after the other, [`READERS`] of them at a time. A round not
    /// over by then goes on by itself, and what it leaves is the turns'.
    pub(super) fn first_round(self: &Arc<Self>, wait: Duration) {
        let together = self.store.kind() != "vault";
        let mut groups: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        let mut state = self.state();
        let named: Vec<String> = state.declared.iter().filter(|reference| !state.clashes.contains_key(*reference)).cloned().collect();
        for reference in &named {
            let entry = entry(&mut state, reference);
            if entry.flights == 0 && !entry.asking {
                let group = if together { "" } else { self.store.shared(reference) };
                groups.entry(group).or_default().push(reference.clone());
            }
        }
        let readers = groups.len().min(READERS);
        // the groups not taken yet, and those in a row without an answer
        let queue = Arc::new(Mutex::new((groups.into_values().collect::<VecDeque<_>>(), 0)));
        for _ in 0..readers {
            let (table, queue) = (self.clone(), queue.clone());
            let read = move || {
                table.read_groups(&queue);
                table.state().readers -= 1;
                table.landed.notify_all();
            };
            if std::thread::Builder::new().name("secrets-first".into()).spawn(read).is_ok() {
                state.readers += 1;
            }
        }
        // another caller's round is waited for too: what it reads is as new
        drop(self.landed.wait_timeout_while(state, wait, |state| state.readers > 0));
    }

    fn read_groups(&self, queue: &Mutex<(VecDeque<Vec<String>>, usize)>) {
        let locked = || queue.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let Some(group) = locked().0.pop_front() else { return };
            let stamp = self.store.stamp();
            let due: Vec<(String, u64)> = {
                let mut state = self.state();
                group
                    .into_iter()
                    .filter_map(|reference| {
                        let entry = entry(&mut state, &reference);
                        // a run may have asked for it meanwhile
                        (entry.flights == 0 && !entry.asking).then(|| {
                            entry.asking = true;
                            (reference, entry.sets)
                        })
                    })
                    .collect()
            };
            if due.is_empty() {
                continue;
            }
            let mut asking = Asking { table: self, due };
            let references: Vec<&str> = asking.due.iter().map(|(reference, _)| reference.as_str()).collect();
            let got = self.store.read_many(&references);
            let unanswered = got.iter().all(|got| matches!(got, Err(missing) if missing.later && !missing.refused));
            let mut state = self.state();
            for ((reference, sets), got) in asking.due.iter().zip(got) {
                land(&mut state, reference, *sets, stamp, got);
            }
            drop(state);
            asking.due.clear();
            let mut queue = locked();
            queue.1 = if unanswered { queue.1 + 1 } else { 0 };
            if queue.1 >= READERS {
                queue.0.clear();
            }
        }
    }

    /// Why a declared reference has had no answer yet, neither a value nor
    /// that there is none: the store's words for one of them, empty when it
    /// has said nothing. None once each had an answer, those aside whose path
    /// the store refuses while it answers another: the token is good, and what
    /// such a path holds was given to no run of this process.
    pub(super) fn unanswered(&self) -> Option<String> {
        let state = self.state();
        let declared = || {
            state
                .declared
                .iter()
                .filter(|reference| !state.clashes.contains_key(*reference))
                .map(|reference| (reference, state.entries.get(reference)))
        };
        // a reference that names no path is answered without asking the store
        let answered = declared().any(|(reference, entry)| {
            self.store.shared(reference) != reference && entry.is_some_and(|entry| entry.answer.is_some())
        });
        let mut waiting = declared()
            .map(|(_, entry)| entry)
            .filter(|entry| entry.is_none_or(|entry| entry.answer.is_none() && !(answered && entry.refused)));
        let first = waiting.next()?;
        let why = std::iter::once(first).chain(waiting).find_map(|entry| entry?.trouble.as_deref().map(cause));
        Some(why.unwrap_or_default())
    }

    /// The references due to be read again, read, and those whose value
    /// changed since the last call (when `take` says someone acts on them).
    /// One is due [`EVERY`] after its last read, when the secrets file moved,
    /// or after [`Table::soon`]; those the store answers together go together.
    pub(super) fn turn(&self, now: Instant, take: bool) -> Vec<String> {
        let stamp = self.store.stamp();
        let due: Vec<(String, u64)> = {
            let mut state = self.state();
            let State { entries, declared, hurried, began, .. } = &mut *state;
            let hurried = std::mem::take(hurried);
            entries.retain(|reference, entry| {
                entry.asking || declared.contains(reference) || now.saturating_duration_since(entry.used_at) < IDLE
            });
            let shared: BTreeSet<String> = entries
                .iter()
                .filter(|(_, entry)| hurried || now.saturating_duration_since(entry.read_at) >= EVERY || entry.stamp != stamp)
                .map(|(reference, _)| self.store.shared(reference).to_string())
                .collect();
            let due: Vec<_> = entries
                .iter_mut()
                .filter(|(reference, entry)| !entry.asking && shared.contains(self.store.shared(reference)))
                .map(|(reference, entry)| {
                    entry.asking = true;
                    (reference.clone(), entry.sets)
                })
                .collect();
            if !due.is_empty() {
                *began = Some(now);
            }
            due
        };
        if !due.is_empty() {
            let mut asking = Asking { table: self, due };
            let references: Vec<&str> = asking.due.iter().map(|(reference, _)| reference.as_str()).collect();
            let got = self.store.read_many(&references);
            let mut state = self.state();
            for ((reference, sets), got) in asking.due.iter().zip(got) {
                land(&mut state, reference, *sets, stamp, got);
            }
            drop(state);
            asking.due.clear();
        }
        // one line for a turn and a cause, the reads of the runs included
        let unsaid = std::mem::take(&mut self.state().unsaid);
        for line in lines(unsaid) {
            eprintln!("{line}");
        }
        match take {
            true => std::mem::take(&mut self.state().changed).into_iter().collect(),
            false => Vec::new(),
        }
    }
}

impl SecretStore for Table {
    fn kind(&self) -> &'static str {
        self.store.kind()
    }

    fn get(&self, reference: &str) -> Result<String, String> {
        self.read(reference).map_err(|missing| missing.error)
    }

    fn read(&self, reference: &str) -> Result<String, Missing> {
        let stamp = self.store.stamp();
        let mut state = self.state();
        if let Some(why) = state.clashes.get(reference) {
            return Err(Missing { error: why.clone(), later: false, refused: false });
        }
        let mut waited = None;
        let sets = loop {
            let entry = entry(&mut state, reference);
            entry.used_at = Instant::now();
            let landed = waited.is_some_and(|flights| entry.flights != flights);
            if landed || (entry.answer.is_some() && entry.stamp == stamp) {
                return given(entry);
            }
            if !entry.asking {
                entry.asking = true;
                break entry.sets;
            }
            waited = Some(entry.flights);
            state = self.landed.wait(state).unwrap_or_else(PoisonError::into_inner);
        };
        drop(state);
        let mut asking = Asking { table: self, due: vec![(reference.to_string(), sets)] };
        let got = self.store.read(reference);
        let mut state = self.state();
        land(&mut state, reference, sets, stamp, got);
        let given = given(entry(&mut state, reference));
        drop(state);
        asking.due.clear();
        given
    }

    /// A set is in the table at once: whoever sets restarts the units itself.
    fn set(&self, reference: &str, value: &str) -> Result<SetNote, String> {
        let note = self.store.set(reference, value)?;
        remember(value);
        let mut state = self.state();
        state.changed.remove(reference);
        let entry = entry(&mut state, reference);
        entry.sets += 1;
        entry.flights += 1;
        entry.asking = false;
        entry.trouble = None;
        entry.read_at = Instant::now();
        // the file is read again at the next read: another hand may have
        // written it since
        entry.stamp = None;
        entry.answer = Some(match value.is_empty() {
            false => Ok(value.to_string()),
            true => Err(format!("secret {reference:?} is empty")),
        });
        self.landed.notify_all();
        Ok(note)
    }

    fn standing(&self, reference: &str) -> Option<String> {
        self.state().entries.get(reference)?.trouble.clone()
    }
}

#[cfg(test)]
#[path = "table_tests.rs"]
mod tests;
