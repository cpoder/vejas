//! What a session makes of a server that is not as it should be: each answer
//! is written by hand, and a program of the shell stands for a login that
//! goes wrong.

use std::io::{self, ErrorKind, Write};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::server_tests::{greeted, served, version};
use super::session::{Login, Pace, Program, Session};
use super::wire::{Ask, LONGEST};
use super::wire_tests::Said;
use crate::budget::held_while;

fn pace(limit: u64) -> Pace {
    Pace { limit: Duration::from_millis(limit), running: Arc::new(AtomicBool::new(true)) }
}

fn start(program: Program, limit: u64) -> io::Result<Session> {
    Session::start(program, Box::new(()), pace(limit), false)
}

fn read(at: u64) -> Ask<'static> {
    Ask::Read { handle: b"f", at, most: 10 }
}

fn why<T>(done: io::Result<T>) -> (ErrorKind, String) {
    done.err().map(|e| (e.kind(), e.to_string())).expect("an error")
}

#[test]
fn each_answer_goes_to_the_request_that_has_its_id() {
    let mut asked = Vec::new();
    // the last one of the three is answered first
    let program = greeted(&[], move |_, id, mut fields| {
        fields.text();
        asked.push((id, fields.u64()));
        let ready = if asked.len() < 3 { asked.len()..asked.len() } else { 0..3 };
        Ok(asked.drain(ready).rev().flat_map(|(id, at)| Said::data(id, format!("at {at}")).packet()).collect())
    });
    let mut session = start(program, 5000).unwrap();
    let asked = [0, 10, 20].map(|at| (at, session.ask(read(at)).unwrap()));
    for (at, id) in asked {
        assert_eq!(session.data(id).unwrap().unwrap(), format!("at {at}").into_bytes());
    }
}

/// An answer that is none of the protocol's, or that nobody asked for, leaves
/// nothing to be sure of: the session is over.
#[test]
fn an_answer_that_cannot_be_ends_the_session() {
    let data = |id, length| Said::data(id, vec![b'x'; length]).packet();
    let length = |length: usize| (length as u32).to_be_bytes().to_vec();
    let not_made = "the server answers a request that was not made";
    let cut = "the server's answer is cut, or none of the protocol's";
    let something_else = "the server answers something else than SFTP, which begins with ";
    type Made = Box<dyn Fn(u32) -> Result<Vec<u8>, Vec<u8>> + Send>;
    let answers: Vec<(Made, &str)> = vec![
        (Box::new(move |id| Ok(data(id + 1, 3))), not_made),
        (Box::new(move |id| Ok(data(id - 1, 3))), not_made),
        (Box::new(move |id| Ok([data(id, 3), data(id, 3)].concat())), not_made),
        (Box::new(move |id| Ok(data(id, 11))), "the server gives more bytes of a file than it was asked for"),
        (Box::new(move |id| Ok(data(id, 0))), "the server gives data as an answer to a request that takes none"),
        (Box::new(move |id| Ok(Said::handle(id, "h").packet())), "the server gives a handle as an answer to a request that takes none"),
        (Box::new(move |id| Ok(Said::status(id, 0, "").packet())), "the server gives a status as an answer to a request that takes none"),
        (Box::new(move |_| Ok(length(u32::MAX as usize))), something_else),
        (Box::new(move |_| Ok(length(LONGEST + 1))), something_else),
        (Box::new(move |_| Ok(length(0))), something_else),
        (Box::new(move |_| Ok(b"Welcome to this server".to_vec())), "which begins with \"Welcome to this server\""),
        (Box::new(move |id| Ok(Said::new(99, id).packet())), cut),
        (Box::new(move |id| Ok(Said::new(103, id).u32(1000).u32(7).packet())), cut),
        (Box::new(move |id| Ok(Said::new(103, id).u32(u32::MAX).packet())), cut),
        (Box::new(move |id| Ok(Said(vec![103, id as u8]).packet())), cut),
        (Box::new(move |id| Err(data(id, 3)[..8].to_vec())), "the server ended the session in the middle of an answer"),
        (Box::new(move |_| Err(Vec::new())), "the server ended the session"),
    ];
    for (nth, (answer, said)) in answers.into_iter().enumerate() {
        let mut session = start(greeted(&[], move |_, id, _| answer(id)), 5000).unwrap();
        let id = session.ask(read(0)).unwrap();
        let (kind, text) = why(session.data(id));
        assert!(kind == ErrorKind::ConnectionAborted && text.contains(said), "{nth}: {kind} {text}");
        assert!(session.is_over() && !session.lives(), "{nth}");
        assert_eq!(why(session.ask(read(0))), (ErrorKind::ConnectionAborted, "the session is over".into()), "{nth}");
    }
}

/// An error of the server is that of its request alone.
#[test]
fn a_refusal_leaves_the_session_as_it_is() {
    let codes = [(1, ErrorKind::Other), (2, ErrorKind::NotFound), (3, ErrorKind::PermissionDenied), (4, ErrorKind::Other), (8, ErrorKind::Unsupported)];
    let program = greeted(&[], |_, id, mut fields| {
        fields.text();
        Ok(Said::status(id, fields.u64() as u32, "No, thanks").packet())
    });
    let mut session = start(program, 5000).unwrap();
    for (code, kind) in codes {
        let id = session.ask(read(code)).unwrap();
        let (is, text) = why(session.done(id));
        assert!(is == kind && text.contains("No, thanks"), "{code}: {is} {text}");
    }
    assert!(session.lives());
}

/// What is asked has nothing to do with it, and a sink holds its messages.
#[test]
fn a_session_that_does_not_open_is_not_connected() {
    let end = |bytes: Vec<u8>| move |_: &[u8]| Err(bytes.clone());
    type Made = Box<dyn Fn(&[u8]) -> Result<Vec<u8>, Vec<u8>> + Send>;
    let firsts: [(Made, &str); 7] = [
        (Box::new(end(vec![])), "the server ended the session"),
        (Box::new(end(b"Too many connections\n".to_vec())), "which begins with \"Too many connections"),
        (Box::new(end(version(&[])[..6].to_vec())), "in the middle of an answer"),
        (Box::new(|_| Ok(Said(vec![2]).u32(6).packet())), "the server speaks version 6 of SFTP, and version 3 is what is asked of it"),
        (Box::new(|_| Ok(Said::status(0, 4, "Failure").packet())), "the server's first answer says no version of SFTP"),
        (Box::new(|_| Ok([0xff; 64].to_vec())), "the server answers something else than SFTP"),
        (Box::new(|_| Ok(vec![])), "the server gives no answer within 300ms"),
    ];
    for (first, said) in firsts {
        let (kind, text) = why(start(served(move |_, _, fields| first(fields.0)), 300));
        assert!(kind == ErrorKind::NotConnected && text.contains(said), "{kind} {text}");
    }
}

/// Once it is open, a silent server had what it was asked, and nobody knows
/// what it did of it.
#[test]
fn a_server_that_is_silent_is_waited_for_no_longer_than_said() {
    let mut session = start(greeted(&[], |_, _, _| Ok(vec![])), 300).unwrap();
    let (id, began) = (session.ask(read(0)).unwrap(), Instant::now());
    assert_eq!(why(session.data(id)), (ErrorKind::TimedOut, "the server gives no answer within 300ms".into()));
    assert!(began.elapsed() >= Duration::from_millis(300) && session.is_over());
    // a server that answers slowly is not silent: the limit is for each answer
    let slow = greeted(&[], |_, id, _| {
        std::thread::sleep(Duration::from_millis(100));
        Ok(Said::status(id, 0, "").packet())
    });
    let mut session = start(slow, 1000).unwrap();
    let asked: Vec<u32> = (0..15).map(|at| session.ask(read(at)).unwrap()).collect();
    assert!(session.done(*asked.last().unwrap()).is_ok(), "1.5 s for the last one");
}

#[test]
fn a_unit_that_is_to_stop_leaves_a_server_that_is_silent() {
    let pace = pace(60_000);
    let running = pace.running.clone();
    let mut session = Session::start(greeted(&[], |_, _, _| Ok(vec![])), Box::new(()), pace, false).unwrap();
    let (id, began) = (session.ask(read(0)).unwrap(), Instant::now());
    running.store(false, Ordering::SeqCst);
    assert_eq!(why(session.data(id)), (ErrorKind::ConnectionAborted, "the unit is to stop".into()));
    assert!(began.elapsed() < Duration::from_secs(20), "{:?}", began.elapsed());
}

/// A pipe takes 64 KB: each side writes far more than that to the other
/// before it reads.
#[test]
fn neither_side_waits_for_the_other_to_read() {
    let text = "x".repeat(100 << 10);
    let program = greeted(&[], move |_, id, _| Ok(Said::status(id, 0, &text).packet()));
    let mut session = start(program, 20_000).unwrap();
    let bytes = vec![7; 32 << 10];
    let asked: Vec<u32> = (0..32).map(|at| session.ask(Ask::Write { handle: b"f", at, bytes: &bytes }).unwrap()).collect();
    for id in asked {
        session.done(id).unwrap();
    }
}

#[test]
fn a_server_is_asked_for_what_it_says_it_takes() {
    const KB_32: (u32, usize) = (32 << 10, 32 << 10);
    for (read, write, most) in [
        (1000, 500, (1000, 500)),
        (0, 0, KB_32),
        (1 << 40, 1 << 40, KB_32),
        (u64::MAX, 1, (KB_32.0, 64)),
    ] {
        let program = greeted(&["limits@openssh.com"], move |_, id, _| Ok(Said::new(201, id).u64(0).u64(read).u64(write).u64(0).packet()));
        let session = start(program, 5000).unwrap();
        assert_eq!((session.read_most, session.write_most), most, "{read} {write}");
    }
    let refuses = start(greeted(&["limits@openssh.com"], |_, id, _| Ok(Said::status(id, 8, "").packet())), 5000).unwrap();
    assert_eq!((refuses.read_most, refuses.write_most), KB_32);
    let cut = start(greeted(&["limits@openssh.com"], |_, id, _| Ok(Said::new(201, id).u64(0).packet())), 5000);
    assert_eq!(why(cut).0, ErrorKind::NotConnected);
    // and an extension of a version that is not known is not used
    let other = Said(vec![2]).u32(3).string("posix-rename@openssh.com").string("2").string("fsync@openssh.com").string("1");
    let other = other.packet();
    let session = start(served(move |_, _, _| Ok(other.clone())), 5000).unwrap();
    assert_eq!((session.posix_rename, session.fsync, session.statvfs), (false, true, false));
}

/// What the login needed is gone as soon as the server has answered, and when
/// it never does.
#[test]
fn the_login_is_let_go_at_the_first_answer() {
    struct Needed(Arc<AtomicBool>);
    impl Login for Needed {}
    impl Drop for Needed {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    for answers in [true, false] {
        let gone = Arc::new(AtomicBool::new(false));
        let (theirs, seen) = (gone.clone(), Arc::new(AtomicBool::new(false)));
        let before = seen.clone();
        let program = served(move |_, _, _| {
            before.store(!theirs.load(Ordering::SeqCst), Ordering::SeqCst);
            Ok(if answers { version(&[]) } else { vec![] })
        });
        let session = Session::start(program, Box::new(Needed(gone.clone())), pace(300), false);
        assert_eq!(session.is_ok(), answers);
        assert!(seen.load(Ordering::SeqCst) && gone.load(Ordering::SeqCst), "{answers}");
    }
}

#[test]
fn a_program_says_why_there_is_no_session() {
    let shell = |script: &str| {
        let mut command = Command::new("sh");
        command.args(["-c", script]);
        why(Program::start(&mut command).and_then(|program| start(program, 2000)))
    };
    for (script, said) in [
        ("echo 'Permission denied (publickey).' >&2; exit 255", "Permission denied (publickey)."),
        ("head -c 9 > /dev/null; echo 'Connection closed by remote host' >&2", "Connection closed by remote host"),
        // the reason comes after the greetings
        ("yes 'Welcome to this server' | head -n 2000 >&2; echo 'Host key verification failed.' >&2", "Welcome to this server Welcome"),
        ("echo 'This account is currently not available.'", "the server answers something else than SFTP, which begins with \"This account is currently not available."),
        // it gives back what it is asked
        ("exec cat", "the server's first answer says no version of SFTP"),
        ("exit 1", "the server ended the session"),
        // one that never ends its text, and one that says it beside
        ("yes", "the server answers something else than SFTP, which begins with \"y"),
        ("yes >&2", "the server gives no answer within 2s"),
    ] {
        let ((kind, text), _, peak) = held_while(|| shell(script));
        assert!(kind == ErrorKind::NotConnected && text.starts_with(said), "{script}: {kind} {text}");
        assert!(!script.contains("Host key") || text.ends_with(" Host key verification failed."), "{text}");
        assert!(peak < 1 << 20, "{script}: {peak}");
    }
    let (kind, text) = why(Program::start(&mut Command::new("/no/such/program")).map(drop));
    assert!(kind == ErrorKind::NotFound && text.contains("cannot be started: No such file"), "{text}");
}

/// Each request that is made has its place until its answer comes.
#[test]
fn a_server_that_leaves_answers_out_is_left() {
    let program = greeted(&[], |kind, id, _| Ok(if kind == 4 { vec![] } else { Said::status(id, 0, "").packet() }));
    let mut session = start(program, 5000).unwrap();
    let mut each = (0..5000).map(|at| {
        session.let_go(b"f");
        let id = session.ask(read(at))?;
        session.done(id)?;
        session.forget();
        Ok(())
    });
    let (kind, text) = why(each.find(io::Result::is_err).expect("an end"));
    assert_eq!((kind, text.as_str()), (ErrorKind::ConnectionAborted, "the server leaves requests without an answer"));
}

/// A warning that came before the first answer is not why the session ends.
#[test]
fn what_was_said_before_it_opened_is_not_why_it_ends() {
    let (errors, mut says) = io::pipe().unwrap();
    says.write_all(b"Warning: Permanently added the host to the list of known hosts.\n").unwrap();
    let mut program = greeted(&[], |_, _, _| Err(vec![]));
    program.errors = Some(errors.into());
    let mut session = start(program, 5000).unwrap();
    let id = session.ask(read(0)).unwrap();
    drop(says);
    assert_eq!(why(session.data(id)), (ErrorKind::ConnectionAborted, "the server ended the session".into()));
}

/// The memory of a session grows with what comes, whatever it is told to
/// expect.
#[test]
fn no_length_that_is_announced_is_made_room_for() {
    let announced = |said: Vec<u8>| {
        let mut session = start(greeted(&[], move |_, _, _| Ok(said.clone())), 200).unwrap();
        let id = session.ask(read(0)).unwrap();
        let (read, _, peak) = held_while(|| session.data(id));
        (why(read).0, peak)
    };
    let (kind, peak) = announced((LONGEST as u32).to_be_bytes().to_vec());
    assert!(kind == ErrorKind::TimedOut && peak < 4096, "{kind} {peak}");
    // and what comes without an end is left at its first answer too many
    let mut flood = start(greeted(&[], |_, id, _| Ok(Said::data(id, [7; 10]).packet().repeat(100_000))), 5000).unwrap();
    let id = flood.ask(read(0)).unwrap();
    let (read, _, peak) = held_while(|| flood.data(id));
    assert!(read.is_err() && peak < 1 << 20, "{peak}");
}
