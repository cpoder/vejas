//! A folder of this machine that does not answer, as a network share whose
//! server is gone: its system calls do not return, and nothing can end them.
//!
//! [`Timed`] notes when each operation on such a folder begins, and forgets it
//! as it returns. The thread that looks at what waits asks [`silent`] what has
//! begun too long ago. The test of a connector runs on a thread of its own
//! ([`answered`]), which stays with the folder when the test gives it up.

use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::io;
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use vejas_connector::clock::iso8601_utc;

use super::folder::{At, Folder, Seen};

/// A mutex of this file: what it guards is whole after each change.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// When something began: to measure from, and to say.
#[derive(Clone, Copy)]
struct Began {
    at: Instant,
    /// Seconds since 1970.
    ts: u64,
}

impl Began {
    fn now() -> Began {
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs());
        Began { at: Instant::now(), ts }
    }
}

/// The operations of one folder that have not returned.
struct Watched {
    unit: String,
    path: String,
    /// By a number that grows: the first one is the oldest.
    begun: Mutex<(u64, BTreeMap<u64, Began>)>,
}

/// The folders that live.
static FOLDERS: Mutex<Vec<Weak<Watched>>> = Mutex::new(Vec::new());

/// A folder whose operations are timed.
pub(super) struct Timed {
    inner: Box<dyn Folder>,
    watched: Arc<Watched>,
}

/// One operation under way, forgotten as it ends, however it ends.
struct Operation<'a>(&'a Watched, u64);

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        lock(&self.0.begun).1.remove(&self.1);
    }
}

impl Timed {
    /// `path` of `unit`, as its file writes it.
    pub(super) fn new(inner: Box<dyn Folder>, unit: &str, path: &str) -> Timed {
        let watched = Arc::new(Watched { unit: unit.into(), path: path.into(), begun: Mutex::default() });
        let mut folders = lock(&FOLDERS);
        folders.retain(|folder| folder.strong_count() > 0);
        folders.push(Arc::downgrade(&watched));
        Timed { inner, watched }
    }

    fn begin(&self) -> Operation<'_> {
        let mut begun = lock(&self.watched.begun);
        begun.0 += 1;
        let number = begun.0;
        begun.1.insert(number, Began::now());
        Operation(&self.watched, number)
    }
}

impl Folder for Timed {
    fn is_at(&self, path: &str) -> io::Result<bool> {
        let _timed = self.begin();
        self.inner.is_at(path)
    }

    fn list(&self, takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
        let _timed = self.begin();
        self.inner.list(takes)
    }

    fn look(&self, at: At) -> io::Result<Option<Seen>> {
        let _timed = self.begin();
        self.inner.look(at)
    }

    fn looks(&self, names: [At; 2]) -> io::Result<[Option<Seen>; 2]> {
        let _timed = self.begin();
        self.inner.looks(names)
    }

    fn read(&self, name: &OsStr, seen: &Seen) -> io::Result<Option<Vec<u8>>> {
        let _timed = self.begin();
        self.inner.read(name, seen)
    }

    fn read_range(&self, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
        let _timed = self.begin();
        self.inner.read_range(name, seen, from, length)
    }

    fn owner_moves(&self, name: &OsStr) -> io::Result<bool> {
        let _timed = self.begin();
        self.inner.owner_moves(name)
    }

    fn write_own(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.write_own(name, bytes)
    }

    fn rename(&self, from: At, to: At) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.rename(from, to)
    }

    fn rename_and_look(&self, from: At, to: At) -> io::Result<Option<Seen>> {
        let _timed = self.begin();
        self.inner.rename_and_look(from, to)
    }

    fn rename_new(&self, from: At, to: At) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.rename_new(from, to)
    }

    fn remove(&self, at: At) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.remove(at)
    }

    fn make_folder(&self, name: &OsStr) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.make_folder(name)
    }

    fn apart(&self, name: &OsStr) -> io::Result<bool> {
        let _timed = self.begin();
        self.inner.apart(name)
    }

    fn sync(&self) -> io::Result<()> {
        let _timed = self.begin();
        self.inner.sync()
    }

    // it has no system call
    fn rest(&self) -> bool {
        self.inner.rest()
    }
}

/// The folders, by unit and path, with an operation that began `after` ago or
/// longer and has not returned, and when the oldest of them began, in seconds
/// since 1970.
pub(crate) fn silent(after: Duration) -> BTreeMap<(String, String), u64> {
    let folders: Vec<Arc<Watched>> = lock(&FOLDERS).iter().filter_map(Weak::upgrade).collect();
    let mut silent = BTreeMap::new();
    for folder in folders {
        let oldest = lock(&folder.begun).1.values().next().copied();
        if let Some(began) = oldest.filter(|began| began.at.elapsed() >= after) {
            let since = silent.entry((folder.unit.clone(), folder.path.clone())).or_insert(began.ts);
            *since = began.ts.min(*since);
        }
    }
    silent
}

/// How long the test of a connector waits for a folder of this machine.
pub(super) const TEST_BOUND: Duration = Duration::from_secs(30);

/// How old the test in hand is when the next one of its unit no longer waits
/// for it to end.
const TEST_YOUNG: Duration = Duration::from_secs(1);

/// The tests that have not ended, by unit and folder.
static TESTS: Mutex<Option<HashMap<(String, String), Began>>> = Mutex::new(None);
static TEST_ENDED: Condvar = Condvar::new();

/// A test in hand, forgotten as it ends, however it ends.
struct InHand((String, String));

impl Drop for InHand {
    fn drop(&mut self) {
        lock(&TESTS).get_or_insert_with(HashMap::new).remove(&self.0);
        TEST_ENDED.notify_all();
    }
}

/// What `test` of the folder `path` answers, waited for `bound`. It runs on a
/// thread of its own, which nothing can end while the folder does not answer:
/// so one test of a unit's folder runs at a time, and the next one is told.
pub(super) fn answered<T: Send + 'static>(
    unit: &str,
    path: &str,
    bound: Duration,
    test: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let key = (unit.to_string(), path.to_string());
    let mut tests = lock(&TESTS);
    while let Some(began) = tests.get_or_insert_with(HashMap::new).get(&key).copied() {
        let young = TEST_YOUNG.saturating_sub(began.at.elapsed());
        if young.is_zero() {
            return Err(format!("the folder {path} has not answered a test that began at {}", iso8601_utc(began.ts)));
        }
        tests = TEST_ENDED.wait_timeout(tests, young).unwrap_or_else(PoisonError::into_inner).0;
    }
    tests.get_or_insert_with(HashMap::new).insert(key.clone(), Began::now());
    drop(tests);
    let in_hand = InHand(key);
    let (says, answer) = mpsc::sync_channel(1);
    let thread = std::thread::Builder::new().name("folder-test".into()).spawn(move || {
        let said = test();
        // first, so that the test that comes after this answer finds none
        drop(in_hand);
        let _ = says.send(said);
    });
    thread.map_err(|why| format!("no thread for the test of the folder {path}: {why}"))?;
    match answer.recv_timeout(bound) {
        Ok(said) => said,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            Err(format!("the folder {path} has not answered within {} s", bound.as_secs()))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => Err(format!("the test of the folder {path} ended with no answer")),
    }
}

#[cfg(test)]
#[path = "silent_tests.rs"]
pub(crate) mod tests;
