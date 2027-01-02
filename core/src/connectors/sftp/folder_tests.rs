//! What a folder makes of a server that is not as it should be, each answer
//! written by hand, and of one of whose answers some bytes are changed.

use std::ffi::{OsStr, OsString};
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::server_tests::{greeted, served_while, version, Fields, Says};
use super::wire_tests::{Drawn, Said};
use super::{Login, Pace, Program, Sftp};
use crate::budget::held_while;
use crate::connectors::folder::{At, Entry, Folder, Seen};

const ALL: &[&str] = &["posix-rename@openssh.com", "fsync@openssh.com"];
const FILE: u32 = 0o100_644;
const SEEN: Seen = Seen { entry: Entry::File, size: 3, modified: 7_000_000_000, changed: 0, ino: 0 };

/// The folder `path` of the servers that `opens` gives, one for each session,
/// and how many there were.
fn folder(path: &str, limit: u64, opens: impl Fn(usize) -> Program + Send + Sync + 'static) -> (Sftp, Arc<AtomicUsize>) {
    let sessions = Arc::new(AtomicUsize::new(0));
    let count = sessions.clone();
    let opens = move || Ok((opens(count.fetch_add(1, Ordering::SeqCst)), Box::new(()) as Box<dyn Login>));
    let pace = Pace { limit: Duration::from_millis(limit), running: Arc::new(AtomicBool::new(true)) };
    (Sftp::new(Box::new(opens), "sftp://host".into(), path.into(), pace), sessions)
}

/// A server of the folder `/in`, which has the files a, b, c and d, all of
/// them `abc`, and the folder done; it is in the folder of the login too.
/// What is changed in it is not kept.
fn answer(kind: u8, id: u32, fields: &mut Fields) -> Said {
    let about = |id, path: &str| match path.strip_prefix("/home/u").unwrap_or(path) {
        "/in/a" | "/in/b" | "/in/c" | "/in/d" | "f" => Said::new(105, id).file(FILE, 3, 7),
        "/in/done" => Said::new(105, id).file(0o040_755, 4096, 7),
        _ => Said::status(id, 2, "No such file"),
    };
    match kind {
        3 => Said::handle(id, "f"),
        5 => match (fields.text(), fields.u64(), fields.u32()) {
            (_, at @ 0..=2, most) => Said::data(id, &b"abc"[at as usize..3.min(at as usize + most as usize)]),
            _ => Said::status(id, 1, "End of file"),
        },
        7 | 8 => about(id, &fields.text()),
        11 => Said::handle(id, "d0"),
        // what the handle says is which answer comes next
        12 => Said::names(id, &[".", "..", "a", "b", "c"]),
        16 => Said::new(104, id).u32(1).string("/home/u").string("").u32(0),
        _ => Said::status(id, 0, "Success"),
    }
}

/// The same, which lists its names in two answers.
fn right() -> impl FnMut(u8, u32, Fields) -> Says + Send + 'static {
    let mut read = 0;
    move |kind, id, mut fields| {
        read = if kind == 11 { 0 } else { read + usize::from(kind == 12) };
        Ok(match (kind, read) {
            (12, 2) => Said::names(id, &["d", "done"]),
            (12, 3..) => Said::status(id, 1, "End of file"),
            _ => answer(kind, id, &mut fields),
        }
        .packet())
    }
}

fn names(listed: &[(OsString, Seen)]) -> Vec<&str> {
    listed.iter().map(|(name, _)| name.to_str().unwrap()).collect()
}

fn why<T>(done: io::Result<T>) -> (ErrorKind, String) {
    done.err().map(|e| (e.kind(), e.to_string())).expect("an error")
}

/// It is not used, were it only to be looked at.
#[test]
fn a_listed_name_that_leads_elsewhere_is_refused() {
    for bad in ["../a", "a/b", "/etc/passwd", "a\0b", ""] {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let (folder, _) = folder("/in", 5000, move |_| {
            let (seen, mut right, mut listed) = (seen.clone(), right(), false);
            greeted(ALL, move |kind, id, mut fields| {
                if kind != 12 {
                    listed &= kind != 11;
                    seen.lock().unwrap().push((kind, Fields(fields.0).text()));
                    return right(kind, id, fields);
                }
                fields.text();
                // without its attributes, it is one to be looked at
                Ok(match std::mem::replace(&mut listed, true) {
                    false => Said::new(104, id).u32(2).string("a").string("").u32(0).string(bad).string("").u32(0),
                    true => Said::status(id, 1, ""),
                }
                .packet())
            })
        });
        assert_eq!(why(folder.list(&|_| true)), (ErrorKind::InvalidData, format!("the server lists {bad:?}, which is no name")));
        assert!(asked.lock().unwrap().iter().all(|(_, path)| path == "/in" || path == "d0"), "{asked:?}");
        // one that nobody wants says nothing
        assert_eq!(names(&folder.list(&|name| name == "a").unwrap()), ["a"]);
    }
}

/// What a server says of a size is where it is asked to read, and no more.
#[test]
fn a_size_is_not_believed() {
    // what is said of it, what it has, and what is read of it
    for (size, has, most, read) in [
        (3, "abc", 100, Some("abc")),
        // it gives one byte of each part
        (3, "abc", 1, Some("abc")),
        (0, "", 100, Some("")),
        (3, "ab", 100, None),
        (3, "", 100, None),
        (3, "abcd", 100, None),
        (0, "a", 100, None),
        (4 << 30, "abc", 100, None),
        (u64::MAX, "abc", 100, None),
    ] {
        let last = Arc::new(AtomicUsize::new(0));
        let asked = last.clone();
        let (folder, sessions) = folder("/in", 5000, move |_| {
            let asked = asked.clone();
            greeted(ALL, move |kind, id, mut fields| {
                if kind != 4 {
                    asked.store(kind.into(), Ordering::SeqCst);
                }
                Ok(match kind {
                    5 => {
                        fields.text();
                        let (at, asked) = (fields.u64().min(has.len() as u64) as usize, fields.u32() as usize);
                        match &has.as_bytes()[at..has.len().min(at + asked.min(most))] {
                            [] => Said::status(id, 1, ""),
                            part => Said::data(id, part),
                        }
                    }
                    7 | 8 => Said::new(105, id).file(FILE, size, 7),
                    _ => answer(kind, id, &mut fields),
                }
                .packet())
            })
        });
        let (got, _, peak) = held_while(|| folder.read(OsStr::new("a"), &Seen { size, ..SEEN }).unwrap());
        assert_eq!(got.as_deref(), read.map(str::as_bytes), "{size} {has}");
        assert!(peak < 1 << 20, "{size}: {peak}");
        // it is looked at again once all of it is read
        assert!(read.is_none() || last.load(Ordering::SeqCst) == 7, "{has}");
        folder.look(At::top("a")).unwrap();
        assert_eq!(sessions.load(Ordering::SeqCst), 1);
    }
}

/// A range is asked where it is, and no further: a server gives a part of each
/// answer as it likes, and only a range to the file's end asks for more.
#[test]
fn a_range_is_asked_where_it_is() {
    const HAS: &str = "abcdefgh";
    // the range, what is read, and where the server was asked to read
    for (from, length, most, read, places) in [
        (2, 3, 100, Some("cde"), &[(2, 3)][..]),
        (2, 3, 2, Some("cde"), &[(2, 3), (4, 1)][..]),
        (0, 0, 100, Some(""), &[][..]),
        (6, 100, 100, Some("gh"), &[(6, 2), (8, 1)][..]),
        (100, 1, 100, Some(""), &[(8, 1)][..]),
    ] {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen_by_server = asked.clone();
        let (folder, _) = folder("/in", 5000, move |_| {
            let asked = seen_by_server.clone();
            greeted(ALL, move |kind, id, mut fields| {
                Ok(match kind {
                    5 => {
                        fields.text();
                        let (at, wanted) = (fields.u64() as usize, fields.u32() as usize);
                        asked.lock().unwrap().push((at, wanted));
                        match &HAS.as_bytes()[at.min(HAS.len())..HAS.len().min(at + wanted.min(most))] {
                            [] => Said::status(id, 1, ""),
                            part => Said::data(id, part),
                        }
                    }
                    7 | 8 => Said::new(105, id).file(FILE, HAS.len() as u64, 7),
                    _ => answer(kind, id, &mut fields),
                }
                .packet())
            })
        });
        let seen = Seen { size: HAS.len() as u64, ..SEEN };
        let got = folder.read_range(OsStr::new("a"), &seen, from, length).unwrap();
        assert_eq!(got.as_deref(), read.map(str::as_bytes), "{length} from {from}");
        assert_eq!(*asked.lock().unwrap(), places, "{length} from {from}");
    }
}

/// It is told by its look before, by what was opened, or by its look after.
#[test]
fn a_file_that_became_another_one_is_not_read() {
    const PIPE: u32 = 0o010_644;
    const LINK: u32 = 0o120_777;
    let (same, other) = ((FILE, 3, 7), (FILE, 3, 8));
    for (looks, opens) in [
        ([(PIPE, 3, 7), same, same], 0),
        ([(LINK, 3, 7), same, same], 0),
        ([(FILE, 4, 7), same, same], 0),
        ([same, other, same], 1),
        ([same, (PIPE, 3, 7), same], 1),
        ([same, same, other], 1),
        ([same, same, (FILE, 4, 7)], 1),
    ] {
        let opened = Arc::new(AtomicUsize::new(0));
        let count = opened.clone();
        let (folder, _) = folder("/in", 5000, move |_| {
            let (count, mut looks) = (count.clone(), looks.into_iter());
            greeted(ALL, move |kind, id, mut fields| {
                count.fetch_add(usize::from(kind == 3), Ordering::SeqCst);
                Ok(match kind {
                    7 | 8 => looks.next().map(|(mode, size, time)| Said::new(105, id).file(mode, size, time)).unwrap(),
                    _ => answer(kind, id, &mut fields),
                }
                .packet())
            })
        });
        assert_eq!(folder.read(OsStr::new("a"), &SEEN).unwrap(), None, "{looks:?}");
        assert_eq!(opened.load(Ordering::SeqCst), opens, "a pipe has the server wait: {looks:?}");
    }
}

/// The requests that a server which refuses those of one kind has of `does`,
/// with the first path of each, and how it ends.
fn requests(extensions: &'static [&'static str], refused: u8, does: fn(&Sftp) -> io::Result<()>) -> (Vec<(u8, String)>, io::Result<()>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let (folder, _) = folder("/in", 5000, move |_| {
        let seen = seen.clone();
        greeted(extensions, move |kind, id, mut fields| {
            seen.lock().unwrap().push((kind, Fields(fields.0).text()));
            Ok(if kind == refused { Said::status(id, 4, "Failure") } else { answer(kind, id, &mut fields) }.packet())
        })
    });
    let done = does(&folder);
    // the answers to these are not waited for
    folder.look(At::top("a")).unwrap();
    let mut asked = std::mem::take(&mut *asked.lock().unwrap());
    asked.pop();
    (asked, done)
}

fn asked(requests: &[(u8, &str)]) -> Vec<(u8, String)> {
    requests.iter().map(|(kind, path)| (*kind, path.to_string())).collect()
}

/// Each answer counts, that of the close too: a disk that is full or a quota
/// that is passed may be said by the last one.
#[test]
fn a_file_is_written_when_every_answer_says_so() {
    const WRITTEN: [(u8, &str); 4] = [(3, "/in/x"), (6, "f"), (200, "fsync@openssh.com"), (4, "f")];
    let write = |folder: &Sftp| folder.write_own(OsStr::new("x"), b"abc");
    let (requests_, done) = requests(ALL, 0, write);
    assert_eq!((requests_, done.is_ok()), (asked(&WRITTEN), true));
    for refused in [6, 200, 4] {
        let (requests_, done) = requests(ALL, refused, write);
        assert!(done.is_err(), "{refused}");
        // and what there is of it goes
        assert_eq!(requests_, asked(&[&WRITTEN[..], &[(4, "f"), (13, "/in/x")]].concat()), "{refused}");
    }
    // a server that cannot be asked for its disk is not asked
    let (requests_, done) = requests(&[], 0, write);
    assert_eq!((requests_, done.is_ok()), (asked(&[&WRITTEN[..2], &WRITTEN[3..]].concat()), true));
}

/// "Failure" is all that OpenSSH's server says of a full disk, and of most
/// else: the disk is asked then.
#[test]
fn a_disk_that_is_full_is_told_from_another_refusal() {
    const ROOM: &[&str] = &["statvfs@openssh.com"];
    let write = |extensions: &'static [&'static str], refused: u8, code: u32, blocks: Option<u64>| {
        let (folder, _) = folder("/in", 5000, move |_| {
            greeted(extensions, move |kind, id, mut fields| {
                Ok(match (kind, blocks) {
                    (200, None) => Said::status(id, 8, "Operation unsupported"),
                    (200, Some(blocks)) => {
                        assert_eq!((fields.text(), fields.text()), ("statvfs@openssh.com".into(), "/in".into()));
                        [1024, 1024, 9999, 9999, blocks, 9, 9, 9, 1, 0, 255].into_iter().fold(Said::new(201, id), Said::u64)
                    }
                    _ if kind == refused => Said::status(id, code, ""),
                    _ => answer(kind, id, &mut fields),
                }
                .packet())
            })
        });
        why(folder.write_own(OsStr::new("x"), &[1; 5 << 10]))
    };
    let says = "the server answers \"Failure\" and does not say why";
    // as it is opened, written and closed
    for refused in [3, 6, 4] {
        let full = (ErrorKind::StorageFull, format!("{says}: its disk has room for 1029120 bytes"));
        assert_eq!(write(ROOM, refused, 4, Some(1005)), full, "{refused}");
        // there is room, the server does not say, or cannot be asked
        for (extensions, blocks) in [(ROOM, Some(9000)), (ROOM, None), (&[][..], None)] {
            assert_eq!(write(extensions, refused, 4, blocks), (ErrorKind::Other, says.into()), "{refused} {blocks:?}");
        }
        // it has said why
        assert_eq!(write(ROOM, refused, 3, Some(0)).0, ErrorKind::PermissionDenied, "{refused}");
    }
}

/// The protocol's own rename fails on a name that is taken, or replaces what
/// has it, as the server likes.
#[test]
fn a_rename_replaces_or_not_as_it_is_asked() {
    let replace = |folder: &Sftp| folder.rename(At::top("a"), At::top("b"));
    let new = |folder: &Sftp| folder.rename_new(At::top("a"), At::top("b"));
    let (requests_, done) = requests(ALL, 0, replace);
    assert_eq!((requests_, done.is_ok()), (asked(&[(200, "posix-rename@openssh.com")]), true));
    // it replaces what it can: where it does not, the one that is there stays
    let (requests_, done) = requests(ALL, 200, replace);
    assert_eq!((requests_, done.is_ok()), (asked(&[(200, "posix-rename@openssh.com")]), false));
    // one that replaces nothing of itself: the name is freed once that is known
    let (requests_, done) = requests(&[], 0, replace);
    assert_eq!((requests_, done.is_ok()), (asked(&[(18, "/in/a")]), true));
    let (requests_, done) = requests(&[], 18, replace);
    assert_eq!((requests_, done.is_ok()), (asked(&[(18, "/in/a"), (13, "/in/b"), (18, "/in/a")]), false));
    // a name that is ours alone is asked for once
    for (extensions, asked_) in [(ALL, (200, "posix-rename@openssh.com")), (&[], (18, "/in/a"))] {
        let (requests_, done) = requests(extensions, 0, |folder| folder.rename_and_look(At::top("a"), At::top("b")).map(drop));
        assert_eq!((requests_, done.is_ok()), (asked(&[asked_, (7, "/in/b")]), true));
    }
    for extensions in [ALL, &[]] {
        let (requests_, done) = requests(extensions, 0, new);
        assert_eq!((requests_, why(done).0), (asked(&[(7, "/in/b")]), ErrorKind::AlreadyExists));
    }
    // taken between the look and the rename, whose answer does not say so
    let (folder, _) = folder("/in", 5000, |_| {
        let mut looks = 0;
        greeted(ALL, move |kind, id, mut fields| {
            looks += usize::from(kind == 7);
            Ok(match kind {
                7 if looks == 1 => Said::status(id, 2, "No such file"),
                18 => Said::status(id, 4, "Failure"),
                _ => answer(kind, id, &mut fields),
            }
            .packet())
        })
    });
    assert_eq!(why(new(&folder)).0, ErrorKind::AlreadyExists);
}

/// A server that gives a file its new name by a link refuses it on a file of
/// another user, which the folder lets move.
#[test]
fn a_file_of_another_user_is_moved() {
    for (extensions, asked_, moved) in [
        (ALL, &[(7, "/in/x"), (18, "/in/a"), (7, "/in/x"), (200, "posix-rename@openssh.com")][..], true),
        (&[], &[(7, "/in/x"), (18, "/in/a"), (7, "/in/x")], false),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let theirs = seen.clone();
        let (folder, _) = folder("/in", 5000, move |_| {
            let theirs = theirs.clone();
            greeted(extensions, move |kind, id, mut fields| {
                theirs.lock().unwrap().push((kind, Fields(fields.0).text()));
                Ok(if kind == 18 { Said::status(id, 3, "Permission denied") } else { answer(kind, id, &mut fields) }.packet())
            })
        });
        let done = folder.rename_new(At::top("a"), At::top("x"));
        assert_eq!(*seen.lock().unwrap(), asked(asked_));
        assert_eq!(done.map_err(|e| e.kind()), if moved { Ok(()) } else { Err(ErrorKind::PermissionDenied) });
    }
}

#[test]
fn a_listing_without_an_end_is_left() {
    let (folder, sessions) = folder("/in", 5000, |_| {
        let mut nth = 0;
        greeted(ALL, move |kind, id, mut fields| {
            if kind != 12 {
                return Ok(answer(kind, id, &mut fields).packet());
            }
            let names: Vec<String> = (0..300).map(|n| format!("{:0250}", nth + n)).collect();
            nth += 300;
            Ok(Said::names(id, &names.iter().map(String::as_str).collect::<Vec<_>>()).packet())
        })
    });
    let (listed, _, peak) = held_while(|| folder.list(&|_| true));
    assert_eq!(why(listed), (ErrorKind::FileTooLarge, "the folder has more names than can be read".into()));
    assert!(peak < 256 << 20, "{peak}");
    // and it is an error of that folder, not of the session
    folder.look(At::top("a")).unwrap();
    assert_eq!(sessions.load(Ordering::SeqCst), 1);
}

#[test]
fn a_path_of_the_login_begins_where_the_server_says() {
    for (path, root) in [("/~/in/it", "/home/u/in/it"), ("/~", "/home/u"), ("/~x/in", "/~x/in"), ("/", "/")] {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let (folder, _) = folder(path, 5000, move |_| {
            let seen = seen.clone();
            greeted(ALL, move |kind, id, mut fields| {
                let path = Fields(fields.0).text();
                seen.lock().unwrap().push((kind, path));
                Ok(answer(kind, id, &mut fields).packet())
            })
        });
        folder.look(At::top("a")).unwrap();
        let last = asked.lock().unwrap().last().cloned();
        assert_eq!(last, Some((7, format!("{}/a", root.trim_end_matches('/')))));
    }
}

/// One that is away says so; a path that leads nowhere is another folder's.
#[test]
fn a_server_that_is_away_does_not_say_where_a_path_leads() {
    for (ends, is) in [(false, Some(false)), (true, None)] {
        let (folder, sessions) = folder("/in", 5000, move |_| {
            greeted(ALL, move |kind, id, mut fields| match kind {
                16 if ends => Err(vec![]),
                16 => Ok(Said::status(id, 2, "No such file").packet()),
                _ => Ok(answer(kind, id, &mut fields).packet()),
            })
        });
        // nobody is asked where the words say it
        assert!(folder.is_at("sftp://host//in/").unwrap() && !folder.is_at("sftp://host:22/in").unwrap());
        assert_eq!(sessions.load(Ordering::SeqCst), 0);
        assert_eq!(folder.is_at("sftp://host/~/in").ok(), is, "{ends}");
    }
}

/// The server ended it while nothing was asked, or it was let go: the next
/// operation opens another, and says nothing of it.
#[test]
fn a_session_that_ended_is_opened_again() {
    let (folder, sessions) = folder("/in", 5000, |nth| {
        greeted(ALL, move |kind, id, mut fields| {
            let said = answer(kind, id, &mut fields).packet();
            if nth == 0 { Err(said) } else { Ok(said) }
        })
    });
    let look = || folder.look(At::top("a")).unwrap().unwrap().size;
    assert_eq!((look(), sessions.load(Ordering::SeqCst)), (3, 1));
    // its end comes a moment after its last answer
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!((look(), look(), sessions.load(Ordering::SeqCst)), (3, 3, 2));
    assert!(folder.rest() && folder.rest());
    assert_eq!((look(), sessions.load(Ordering::SeqCst)), (3, 3));
}

/// A server that answers once it has all the requests of an exchange: one
/// that is asked after an answer that it could have come with never gets it.
#[test]
fn what_need_not_wait_is_asked_at_once() {
    type Does = fn(&Sftp) -> bool;
    let operations: [(&[usize], Does); 6] = [
        (&[2], |folder| folder.looks([At::top("x"), At::top("a")]).unwrap()[1].is_some()),
        // a look, an open, then its state, its parts, the end, and its state
        (&[1, 1, 4], |folder| folder.read(OsStr::new("a"), &SEEN).unwrap().is_some()),
        (&[2], |folder| folder.rename_and_look(At::top("x"), At::top("a")).unwrap().is_some()),
        // the folder it goes to and the name it takes, then the rename
        (&[2, 1], |folder| folder.rename_new(At::top("a"), At(Some(OsStr::new("done")), OsStr::new("x"))).is_ok()),
        // the open, then what it writes, the disk and its close
        (&[1, 3], |folder| folder.write_own(OsStr::new("x"), b"abc").is_ok()),
        (&[1], |folder| folder.rename(At::top("x"), At::top("a")).is_ok()),
    ];
    for (nth, (exchanges, does)) in operations.into_iter().enumerate() {
        let (folder, _) = folder("/in", 2000, move |_| {
            let (mut left, mut held) = (exchanges.to_vec().into_iter(), Vec::new());
            let mut awaited = left.next().unwrap();
            greeted(ALL, move |kind, id, mut fields| {
                held.extend(answer(kind, id, &mut fields).packet());
                awaited -= 1;
                if awaited > 0 {
                    return Ok(vec![]);
                }
                // a close, whose answer nobody waits for, may follow
                awaited = left.next().unwrap_or(1);
                Ok(std::mem::take(&mut held))
            })
        });
        assert!(does(&folder), "{nth}");
    }
}

/// One answer of a session, drawn, has some of its bytes changed, left out or
/// put in, or is the last. Whatever that makes of it: no panic, no more memory
/// than the protocol gives reason for, no name that leads elsewhere, no part
/// of a file for the whole, and a folder that is read right after it.
#[test]
fn a_changed_answer_does_no_harm() {
    /// Does it all, and gives how many operations passed.
    fn all(folder: &Sftp) -> usize {
        let listed = folder.list(&|name| !name.as_encoded_bytes().starts_with(b"."));
        if let Ok(listed) = &listed {
            assert!(listed.iter().all(|(name, _)| crate::connectors::folder::one_name(name)), "{listed:?}");
        }
        let read = folder.read(OsStr::new("a"), &SEEN);
        if let Ok(Some(bytes)) = &read {
            assert_eq!(bytes.len(), 3);
        }
        let inner = At(Some(OsStr::new("done")), OsStr::new("x"));
        let done = [
            listed.map(drop),
            read.map(drop),
            folder.write_own(OsStr::new("x"), &[1; 40 << 10]),
            folder.looks([At::top("x"), At::top("a")]).map(drop),
            folder.rename_and_look(At::top("a"), At::top("x")).map(drop),
            folder.rename_new(At::top("a"), inner),
            folder.make_folder(OsStr::new("done")),
            folder.remove(At::top("a")),
        ];
        done.iter().filter(|done| done.is_ok()).count()
    }
    const ANSWERS: usize = 30;
    let harmless = Arc::new(AtomicUsize::new(0));
    let draw = |seed: u64| {
        let mut drawn = Drawn(seed);
        let (changed, seeds) = (drawn.below(ANSWERS), drawn.below(1 << 30) as u64);
        let (folder, _) = folder("/~/in", 10_000, move |nth| {
            let (mut right, mut count, mut drawn) = (right(), 0, Drawn(seeds));
            // one that waits for what will not come is not waited for
            let patience = (nth == 0).then(|| Duration::from_millis(20));
            served_while(patience, move |kind, id, fields| {
                let mut said = if kind == 1 { version(ALL) } else { right(kind, id, fields).unwrap() };
                count += 1;
                if nth > 0 || count != changed + 1 {
                    return Ok(said);
                }
                let at = drawn.below(said.len());
                match drawn.below(6) {
                    0 => said[at] = drawn.below(256) as u8,
                    1 => said[at] ^= 1 << drawn.below(8),
                    2 => {
                        let end = said.len().min(at + 4);
                        let length: [&[u8]; 4] = [&[0, 0, 0, 0], &[0xff; 4], &[0x7f, 0xff, 0xff, 0xff], &[0, 1, 0, 0]];
                        said[at..end].copy_from_slice(&length[drawn.below(4)][..end - at]);
                    }
                    3 => drop(said.drain(at..said.len().min(at + 1 + drawn.below(8)))),
                    4 => drop(said.splice(at..at, [0, 0, 0, 9, 101, 0].into_iter().take(1 + drawn.below(6)))),
                    _ => return Err(said[..at].to_vec()),
                }
                Ok(said)
            })
        });
        let (passed, _, peak) = held_while(|| all(&folder));
        assert!(peak < 2 << 20, "{seed}: {peak}");
        // the session that was hurt may fail once more
        assert!((0..2).any(|_| folder.list(&|_| false).is_ok()), "{seed}: no session after it");
        folder.rest();
        assert_eq!(names(&folder.list(&|name| name != "done").unwrap()), ["a", "b", "c", "d"], "{seed}");
        harmless.fetch_add(usize::from(passed == 8), Ordering::SeqCst);
    };
    const DRAWS: u64 = 3200;
    std::thread::scope(|scope| {
        for part in 0..16 {
            scope.spawn(move || (0..DRAWS / 16).for_each(|n| draw(n * 16 + part)));
        }
    });
    let harmless = harmless.load(Ordering::SeqCst) as u64;
    assert!((DRAWS / 20..DRAWS * 3 / 4).contains(&harmless), "{harmless} of {DRAWS} changed nothing");
}
