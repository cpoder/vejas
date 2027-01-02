//! A folder that waits on a channel stands for one that does not answer.

use std::sync::mpsc::{Receiver, Sender};

use super::*;

/// A folder whose operations each wait for a word, and then fail as they are
/// asked to.
struct Hung {
    began: Sender<()>,
    answers: Mutex<Receiver<io::Result<()>>>,
}

impl Hung {
    fn hang(&self) -> io::Result<()> {
        let _ = self.began.send(());
        // bounded: a test that fails leaves no thread behind for ever
        let answers = lock(&self.answers);
        answers.recv_timeout(Duration::from_secs(20)).unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl Folder for Hung {
    fn is_at(&self, _: &str) -> io::Result<bool> {
        self.hang().map(|()| true)
    }
    fn list(&self, _: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
        self.hang().map(|()| Vec::new())
    }
    fn look(&self, _: At) -> io::Result<Option<Seen>> {
        self.hang().map(|()| None)
    }
    fn read_range(&self, _: &OsStr, _: &Seen, _: u64, _: u64) -> io::Result<Option<Vec<u8>>> {
        self.hang().map(|()| None)
    }
    fn write_own(&self, _: &OsStr, _: &[u8]) -> io::Result<()> {
        self.hang()
    }
    fn rename(&self, _: At, _: At) -> io::Result<()> {
        self.hang()
    }
    fn rename_new(&self, _: At, _: At) -> io::Result<()> {
        self.hang()
    }
    fn remove(&self, _: At) -> io::Result<()> {
        self.hang()
    }
    fn make_folder(&self, _: &OsStr) -> io::Result<()> {
        self.hang()
    }
    fn apart(&self, _: &OsStr) -> io::Result<bool> {
        self.hang().map(|()| false)
    }
    fn sync(&self) -> io::Result<()> {
        self.hang()
    }
}

/// A timed folder of `unit` that hangs, the word of each operation that
/// begins, and what answers one.
pub(crate) struct Share {
    pub(crate) folder: Arc<Box<dyn FolderOfTests>>,
    began: Receiver<()>,
    answer: Sender<io::Result<()>>,
}

/// What a test of another module asks of it: one operation.
pub(crate) trait FolderOfTests: Send + Sync {
    fn ask(&self) -> io::Result<()>;
}

impl FolderOfTests for Timed {
    fn ask(&self) -> io::Result<()> {
        self.sync()
    }
}

impl Share {
    pub(crate) fn new(unit: &str, path: &str) -> Share {
        let (says, began) = mpsc::channel();
        let (answer, answers) = mpsc::channel();
        let hung = Hung { began: says, answers: Mutex::new(answers) };
        let folder: Box<dyn FolderOfTests> = Box::new(Timed::new(Box::new(hung), unit, path));
        Share { folder: Arc::new(folder), began, answer }
    }

    /// An operation on a thread of its own, which has begun.
    pub(crate) fn asked(&self) -> std::thread::JoinHandle<io::Result<()>> {
        let folder = self.folder.clone();
        let asked = std::thread::spawn(move || folder.ask());
        self.began.recv_timeout(Duration::from_secs(10)).expect("the operation begins");
        asked
    }

    /// Answer one operation, and see it return.
    pub(crate) fn answers(&self, asked: std::thread::JoinHandle<io::Result<()>>, with: io::Result<()>) {
        self.answer.send(with).unwrap();
        let _ = asked.join().unwrap();
    }
}

fn of(unit: &str, after: Duration) -> Vec<(String, u64)> {
    silent(after).into_iter().filter(|((of, _), _)| of == unit).map(|((_, path), since)| (path, since)).collect()
}

#[test]
fn an_operation_that_has_not_returned_is_silent_once_it_is_old_enough() {
    let share = Share::new("connector:old", "/mnt/old");
    assert_eq!(of("connector:old", Duration::ZERO), [], "nothing is asked of it");
    let before = Began::now().ts;
    let asked = share.asked();
    assert_eq!(of("connector:old", Duration::from_secs(3600)), []);
    let found = of("connector:old", Duration::ZERO);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, "/mnt/old");
    assert!((before..=Began::now().ts).contains(&found[0].1));
    share.answers(asked, Ok(()));
    assert_eq!(of("connector:old", Duration::ZERO), []);
}

#[test]
fn an_operation_that_returns_an_error_is_over() {
    let share = Share::new("connector:error", "/mnt/error");
    let asked = share.asked();
    share.answers(asked, Err(io::ErrorKind::NotFound.into()));
    assert_eq!(of("connector:error", Duration::ZERO), []);
}

#[test]
fn one_of_two_threads_that_returns_leaves_the_other_one() {
    let share = Share::new("connector:two", "/mnt/two");
    let first = share.asked();
    std::thread::sleep(Duration::from_millis(300));
    // the second one waits behind the first for the word of the folder
    let folder = share.folder.clone();
    let second = std::thread::spawn(move || folder.ask());
    share.answers(first, Ok(()));
    share.began.recv_timeout(Duration::from_secs(10)).expect("the second one begins");
    assert_eq!(of("connector:two", Duration::ZERO).len(), 1);
    assert_eq!(of("connector:two", Duration::from_secs(3600)), []);
    share.answers(second, Ok(()));
    assert_eq!(of("connector:two", Duration::ZERO), []);
}

#[test]
fn a_test_is_waited_for_its_bound_and_the_next_one_is_told_at_once() {
    let (answer, answers) = mpsc::channel::<()>();
    let bound = Duration::from_secs(1);
    let began = Instant::now();
    let why = answered("connector:test", "/mnt/in", bound, move || {
        let _ = answers.recv_timeout(Duration::from_secs(20));
        Ok(())
    })
    .unwrap_err();
    assert_eq!(why, "the folder /mnt/in has not answered within 1 s");
    assert!(began.elapsed() < Duration::from_secs(10));
    let (ran, runs) = mpsc::channel::<()>();
    let asked = Instant::now();
    let why = answered("connector:test", "/mnt/in", Duration::from_secs(5), move || {
        let _ = ran.send(());
        Ok(())
    })
    .unwrap_err();
    assert!(why.starts_with("the folder /mnt/in has not answered a test that began at 2"), "{why}");
    assert!(asked.elapsed() < Duration::from_millis(500), "{:?}", asked.elapsed());
    assert!(runs.recv_timeout(Duration::from_millis(100)).is_err(), "no second thread");
    // another unit's is tested
    assert_eq!(answered("connector:other", "/mnt/in", bound, || Ok(1)), Ok(1));
    // and this one again once the folder has answered
    answer.send(()).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    while answered("connector:test", "/mnt/in", bound, || Ok(())).is_err() {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn two_tests_of_a_folder_that_answers_both_say_what_it_holds() {
    let one = |wait: u64| {
        answered("connector:both", "/mnt/in", Duration::from_secs(10), move || {
            std::thread::sleep(Duration::from_millis(wait));
            Ok(())
        })
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| one(200));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(one(0), Ok(()));
        assert_eq!(first.join().unwrap(), Ok(()));
    });
}
