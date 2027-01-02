//! Two instances at work on one folder: the one that was held past its turn
//! writes nothing over the other, and says nothing of what the other moved.

use std::ffi::OsStr;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::time::Duration;

use serde_json::json;

use super::tests::{done, record, source, Server};
use super::*;
use crate::connectors::folder::tests::{Meddled, Temp};

const BOUND: Duration = Duration::from_secs(30);

/// The places at which a poll waits for the test.
struct Held {
    came: Receiver<()>,
    go: Sender<()>,
}

impl Held {
    fn comes(&self) {
        self.came.recv_timeout(BOUND).expect("the poll comes to its stop");
    }

    fn goes(&self) {
        self.go.send(()).unwrap();
    }
}

/// Make `poll` wait before each of `stops` in their order: an operation of
/// its folder, on a name that ends so.
fn held(poll: &mut Poll, folder: &Temp, stops: &[(&'static str, &'static str)]) -> Held {
    let ((came, comes), (go, goes)) = (channel(), channel::<()>());
    let stops: std::collections::VecDeque<_> = stops.iter().copied().collect();
    let state = Mutex::new((stops, came, goes));
    poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
        let mut state = state.lock().unwrap();
        let next = state.0.front().is_some_and(|(at, ends)| *at == operation && name.as_bytes().ends_with(ends.as_bytes()));
        if next {
            state.0.pop_front();
            state.1.send(()).unwrap();
            state.2.recv_timeout(BOUND).expect("the test lets the poll go on");
        }
        Ok(())
    }));
    Held { came: comes, go }
}

/// The first holder listed `a` and is held before it reads it. The second one
/// has ended what it had to, and is held before it lists. The first one goes
/// on until `a` is set aside.
#[test]
#[ignore = "starts a nats-server"]
fn a_name_that_the_former_holder_set_aside_gets_no_second_id() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let ((first, first_hops), (second, second_hops)) = (source(&server, &folder, json!({})), source(&server, &folder, json!({})));
    let (mut one, mut two) = (Poll::open(&first).unwrap(), Poll::open(&second).unwrap());
    let at_one = held(&mut one, &folder, &[("read", "a"), ("rename_new", ".a")]);
    let at_two = held(&mut two, &folder, &[("list", "")]);
    std::thread::scope(|scope| {
        let former = scope.spawn(|| one.turn());
        at_one.comes();
        let latter = scope.spawn(|| two.turn());
        at_two.comes();
        at_one.goes();
        at_one.comes();
        at_two.goes();
        assert!(latter.join().unwrap());
        at_one.goes();
        assert!(former.join().unwrap());
    });
    assert_eq!(server.published().len(), 1);
    assert_eq!(folder.all(), ["done/a=a"]);
    assert_eq!((first_hops.errors(), second_hops.errors()), (vec![], vec![]));
}

/// The first holder is held before `stop`, once the take is written, and the
/// second one takes a whole turn.
fn held_while_the_other_takes_a_turn(stop: (&'static str, &'static str)) {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let ((first, first_hops), (second, second_hops)) = (source(&server, &folder, json!({})), source(&server, &folder, json!({})));
    let mut one = Poll::open(&first).unwrap();
    let at_one = held(&mut one, &folder, &[stop]);
    std::thread::scope(|scope| {
        let former = scope.spawn(|| one.turn());
        at_one.comes();
        assert!(Poll::open(&second).unwrap().turn());
        at_one.goes();
        assert!(former.join().unwrap());
    });
    assert_eq!(server.published().len(), 1);
    assert_eq!(folder.all(), ["done/a=a"]);
    assert_eq!((first_hops.errors(), second_hops.errors()), (vec![], vec![]), "{stop:?}");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_holder_held_before_it_sets_its_file_aside_says_nothing() {
    held_while_the_other_takes_a_turn(("rename", "a"));
}

#[test]
#[ignore = "starts a nats-server"]
fn a_holder_held_before_it_moves_its_file_says_nothing_of_it() {
    held_while_the_other_takes_a_turn(("rename_new", ".a"));
}

/// As above, and the second one is held once it has put the file away, its
/// record still among the offsets.
#[test]
#[ignore = "starts a nats-server"]
fn a_take_that_another_ends_is_written_over_before_it_is_ended() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let ((first, first_hops), (second, second_hops)) = (source(&server, &folder, json!({})), source(&server, &folder, json!({})));
    let (mut one, mut two) = (Poll::open(&first).unwrap(), Poll::open(&second).unwrap());
    let at_one = held(&mut one, &folder, &[("rename_new", ".a")]);
    // the first listing looks for what was set aside, the second is the turn's
    let at_two = held(&mut two, &folder, &[("list", ""), ("list", "")]);
    std::thread::scope(|scope| {
        let former = scope.spawn(|| one.turn());
        at_one.comes();
        let latter = scope.spawn(|| two.turn());
        at_two.comes();
        at_two.goes();
        at_two.comes();
        at_one.goes();
        assert!(former.join().unwrap());
        at_two.goes();
        assert!(latter.join().unwrap());
    });
    assert_eq!((server.published().len(), done(&folder)), (1, vec!["a".to_string()]));
    assert_eq!((first_hops.errors(), second_hops.errors()), (vec![], vec![]));
}

/// The take of `a` as `poll` would write it.
fn take_of(poll: &Poll) -> Take {
    let found = poll.settings.listed().unwrap().0.remove(0);
    Take { found, why: None, read: Some(folder::digest(b"a")) }
}

#[test]
#[ignore = "starts a nats-server"]
fn a_record_is_written_over_the_one_that_was_read_and_no_other() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let ((first, _), (second, _)) = (source(&server, &folder, json!({})), source(&server, &folder, json!({})));
    let (mut one, mut two) = (Poll::open(&first).unwrap(), Poll::open(&second).unwrap());
    one.finish().unwrap();
    two.finish().unwrap();
    let take = take_of(&two);
    assert!(two.mark(&take));
    let written = record(&mut two);
    assert!(!one.mark(&take_of(&one)));
    assert_eq!(record(&mut two), written);
}

/// `id,n` and then `records` records.
fn orders(records: u64) -> String {
    (1..=records).fold("id,n\n".to_string(), |file, n| format!("{file}o{n},{n}\n"))
}

/// The first holder is held as it reads for its third part, and the second one
/// ends the file.
#[test]
#[ignore = "starts a nats-server"]
fn a_holder_woken_in_the_middle_of_a_file_says_nothing_of_it() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", orders(6));
    let cut = json!({"SPLIT": 1, "HEADER": true});
    let ((first, first_hops), (second, second_hops)) = (source(&server, &folder, cut.clone()), source(&server, &folder, cut));
    let (mut one, mut two) = (Poll::open(&first).unwrap(), Poll::open(&second).unwrap());
    for poll in [&mut one, &mut two] {
        poll.settings.split.as_mut().unwrap().window = 5;
    }
    // the seven windows of the first reading, and three of the second
    let at_one = held(&mut one, &folder, &[("read", "a"); 11]);
    std::thread::scope(|scope| {
        let former = scope.spawn(|| one.turn());
        for _ in 0..10 {
            at_one.comes();
            at_one.goes();
        }
        at_one.comes();
        assert!(two.turn());
        at_one.goes();
        assert!(former.join().unwrap());
    });
    let parts: Vec<u64> = server.published().iter().map(|event| event["part"].as_u64().unwrap()).collect();
    assert_eq!(parts, [1, 2, 3, 4, 5, 6]);
    assert_eq!(done(&folder), ["a"]);
    assert_eq!((first_hops.errors(), second_hops.errors()), (vec![], vec![]));
}

/// A write whose answer was lost, and that the bus made: the record is read,
/// and holds what was sent.
#[test]
#[ignore = "starts a nats-server"]
fn a_write_whose_answer_was_lost_is_this_instance_s() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let (ctx, _) = source(&server, &folder, json!({}));
    let mut poll = Poll::open(&ctx).unwrap();
    poll.finish().unwrap();
    let take = take_of(&poll);
    let sent = poll.record_of(&take.found, None, take.read.as_deref()).to_string();
    let (key, revision) = (poll.key.clone(), poll.revision);
    let made = poll.store().unwrap().update(&key, &sent, revision).unwrap();
    assert!(poll.mark(&take));
    assert_eq!(poll.revision, made);
}

/// A write that did not reach a bus that is away is made once it is back.
#[test]
#[ignore = "starts a nats-server"]
fn a_write_that_the_bus_did_not_take_is_tried_again() {
    let (mut server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let (ctx, hops) = source(&server, &folder, json!({}));
    let mut poll = Poll::open(&ctx).unwrap();
    poll.finish().unwrap();
    let take = take_of(&poll);
    server.stop();
    std::thread::scope(|scope| {
        let marked = scope.spawn(|| poll.mark(&take));
        std::thread::sleep(Duration::from_millis(500));
        server.again();
        assert!(marked.join().unwrap(), "{:?}", hops.errors());
    });
    assert_eq!(record(&mut poll).unwrap()["name"], "a");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_turn_writes_the_record_only_when_there_is_something_to_take() {
    let (server, folder) = (Server::start(), Temp::new());
    let (ctx, hops) = source(&server, &folder, json!({}));
    let mut poll = Poll::open(&ctx).unwrap();
    assert!(poll.turn());
    let key = poll.key.clone();
    assert_eq!(poll.store().unwrap().last(&key).unwrap(), None);
    // a start after a claim alone takes the files as new
    folder.write("a", "a");
    poll.finish().unwrap();
    assert!(poll.claim() == Written::Done);
    assert!(Poll::open(&ctx).unwrap().turn());
    assert_eq!((server.published().len(), done(&folder), record(&mut poll)), (1, vec!["a".to_string()], None), "{:?}", hops.errors());
}

/// A folder of which nothing can be asked, as on a server that refuses the
/// login.
fn refused(folder: &Temp) -> Box<dyn Folder> {
    Box::new(Meddled(folder.made(), |_: &str, _: &OsStr| Err(std::io::ErrorKind::PermissionDenied.into())))
}

/// A turn that has written nothing says what it finds, whatever the turn
/// before it wrote.
#[test]
#[ignore = "starts a nats-server"]
fn a_folder_that_fails_after_a_turn_that_took_a_file_is_said() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let (ctx, hops) = source(&server, &folder, json!({}));
    let mut poll = Poll::open(&ctx).unwrap();
    assert!(poll.turn());
    poll.settings.folder = refused(&folder);
    assert!(poll.turn());
    assert!(poll.turn());
    assert_eq!((server.published().len(), hops.errors().len()), (1, 2), "{:?}", hops.errors());
}

#[test]
#[ignore = "starts a nats-server"]
fn a_holder_that_was_replaced_says_what_fails_in_its_next_turn() {
    let (server, folder) = (Server::start(), Temp::new());
    folder.write("a", "a");
    let ((first, hops), (second, _)) = (source(&server, &folder, json!({})), source(&server, &folder, json!({})));
    let mut one = Poll::open(&first).unwrap();
    let at_one = held(&mut one, &folder, &[("rename_new", ".a")]);
    std::thread::scope(|scope| {
        let former = scope.spawn(|| one.turn());
        at_one.comes();
        assert!(Poll::open(&second).unwrap().turn());
        at_one.goes();
        assert!(former.join().unwrap());
    });
    assert_eq!(hops.errors(), Vec::<String>::new());
    one.settings.folder = refused(&folder);
    assert!(one.turn());
    assert_eq!(hops.errors().len(), 1, "{:?}", hops.errors());
}
