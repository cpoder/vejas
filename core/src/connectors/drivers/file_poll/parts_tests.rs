use std::ffi::OsStr;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::value::to_raw_value;
use serde_json::{json, Value};
use vejas_connector::{Host, HopEvent};

use super::tests::{comes, config, done, record, source, written_at, Hops, Server};
use super::*;
use crate::connectors::folder::tests::{changed, on_each_kind, runs, Kind, Meddled, Temp, RIGHTS};
use crate::connectors::folder::Piece;
use crate::connectors::records::{self, Cut, Rules};
use crate::vjs::charsets::Charset;

on_each_kind!(live on_kinds:
    the_parts_of_a_file_are_its_records_in_order,
    a_stop_at_any_step_leaves_each_part_once,
    a_file_changed_or_removed_in_the_middle_is_not_gone_on_with,
    a_file_whose_rights_alone_change_goes_on_with_its_parts,
    a_file_written_again_between_the_two_readings_is_not_mixed,
    the_manifest_edited_in_the_middle,
    a_file_that_cannot_be_cut_publishes_nothing,
    a_file_written_again_with_its_size_and_time_while_the_unit_is_down_is_another_one,
    a_file_like_a_former_one_but_for_its_end_has_all_its_parts,
    a_failure_between_two_parts_leaves_the_other_files_for_later,
    a_folder_that_goes_away_between_two_parts_is_gone_on_with,
    a_file_removed_while_its_parts_go_out_is_said_to_be_gone,
);

/// The settings of a unit that cuts into parts of `most` records.
fn cut(most: u64) -> Value {
    json!({"SPLIT": most, "HEADER": true})
}

/// `id,n` and then `records` records.
fn orders(records: u64) -> String {
    (1..=records).fold("id,n\n".to_string(), |file, n| format!("{file}o{n},{n}\n"))
}

/// A poll whose files are read by windows of `window` bytes.
fn open<'a>(ctx: &'a Ctx, window: u64) -> Poll<'a> {
    let mut poll = Poll::open(ctx).unwrap();
    if let Some(split) = &mut poll.settings.split {
        split.window = window;
    }
    poll
}

/// The records of the messages of the stream, in their order, each message's
/// header left out, and what each says of its place: `part`, `last`,
/// `first_record`.
fn parts(server: &Server) -> Vec<(u64, bool, u64, String)> {
    let read = |event: &Value| {
        let body = event["body"].as_str().unwrap();
        let rest = body.strip_prefix("id,n\n").unwrap_or_else(|| panic!("no header: {body:?}"));
        (event["part"].as_u64().unwrap(), event["last"].as_bool().unwrap(), event["first_record"].as_u64().unwrap(), rest.to_string())
    };
    server.published().iter().map(read).collect()
}

/// The parts that `orders(records)` makes with `most` records in each.
fn expected(records: u64, most: u64) -> Vec<(u64, bool, u64, String)> {
    let all: Vec<u64> = (1..=records).collect();
    let of = all.chunks(most as usize).collect::<Vec<_>>();
    let text = |chunk: &[u64]| chunk.iter().map(|n| format!("o{n},{n}\n")).collect::<String>();
    of.iter().enumerate().map(|(i, chunk)| (i as u64 + 1, i + 1 == of.len(), chunk[0], text(chunk))).collect()
}

fn empty(server: &Server) {
    server.js.purge_stream("VEJAS").unwrap();
}

fn the_parts_of_a_file_are_its_records_in_order(on: Kind) {
    let server = Server::start();
    // a window that ends inside a record, one of a record, and the file whole
    for window in [1, 7, 64, 4 << 20] {
        empty(&server);
        let folder = Temp::on(on);
        let file = orders(10);
        folder.write("a", &file);
        let (mut ctx, hops) = source(&server, &folder, cut(3));
        ctx.place = format!("connector:files-{window}");
        let mut poll = open(&ctx, window);
        assert!(poll.turn());
        assert_eq!(parts(&server), expected(10, 3), "{window}");
        let event = &server.published()[0];
        assert_eq!((event["name"].as_str(), event["size"].as_u64()), (Some("a"), Some(file.len() as u64)));
        assert_eq!((hops.passed(), hops.errors(), record(&mut poll)), (4, vec![], None));
        assert_eq!(done(&folder), ["a"]);
    }
    // a small file, an empty one, one with its header alone: one part, the last
    for (content, body) in [("id,n\no1,1\n", "id,n\no1,1\n"), ("", ""), ("id,n\n", "id,n\n")] {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("b", content);
        let (mut ctx, hops) = source(&server, &folder, cut(3));
        ctx.place = format!("connector:small-{}", content.len());
        assert!(open(&ctx, 4).turn());
        let [event] = &server.published()[..] else { panic!("{:?}", server.published()) };
        assert_eq!((&event["part"], &event["last"], &event["first_record"]), (&json!(1), &json!(true), &json!(1)));
        assert_eq!((event["body"].as_str(), hops.errors()), (Some(body), vec![]), "{content:?}");
        assert_eq!(done(&folder), ["b"]);
    }
}

/// The host of a unit that does `then` once its `n`th message is published.
struct Then {
    hops: Hops,
    then: Box<dyn Fn(usize) + Send + Sync>,
}

impl Host for Then {
    fn observing(&self) -> bool {
        true
    }
    fn hop(&self, event: HopEvent<'_>) {
        self.hops.hop(event);
        (self.then)(self.hops.passed());
    }
}

fn with_host(server: &Server, folder: &Temp, more: Value, place: &str, then: impl Fn(usize) + Send + Sync + 'static) -> (Ctx, Arc<Then>) {
    let host = Arc::new(Then { hops: Hops::default(), then: Box::new(then) });
    let mut ctx = source(server, folder, more).0;
    (ctx.host, ctx.place) = (host.clone(), place.into());
    (ctx, host)
}

/// A turn that is killed once the bus has its `nth` message, before anything
/// else is done.
fn killed_after(server: &Server, folder: &Temp, more: &Value, place: &str, nth: usize) {
    let (ctx, _) = with_host(server, folder, more.clone(), place, move |passed| assert!(passed != nth, "the unit is killed here"));
    let mut poll = open(&ctx, 16);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| poll.turn())).is_err(), "no message {nth}");
}

fn a_stop_at_any_step_leaves_each_part_once(on: Kind) {
    let server = Server::start();
    let (records, most, count) = (7, 2, 4);
    // between the bus's answer for a part and the record of it; the last one too
    for nth in 1..=count {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("a", orders(records));
        let place = format!("connector:killed-{nth}");
        killed_after(&server, &folder, &cut(most), &place, nth);
        assert_eq!(parts(&server), expected(records, most)[..nth]);
        let (mut ctx, hops) = source(&server, &folder, cut(most));
        ctx.place = place;
        let mut poll = open(&ctx, 16);
        let kept = record(&mut poll);
        // before the first record of a part, the turn's claim alone
        assert_eq!(kept.and_then(|kept| kept["at"]["part"].as_u64()), (nth > 1).then(|| nth as u64 - 1));
        assert!(poll.turn());
        // the part that was sent again has the id of the first, and is dropped
        assert_eq!(parts(&server), expected(records, most), "{nth}");
        assert_eq!((hops.errors(), record(&mut poll), folder.names()), (vec![], None, vec!["done".to_string()]));
        assert_eq!(done(&folder), ["a"]);
    }
    // the unit is told to stop as the bus has a part
    for nth in 1..count {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("a", orders(records));
        let place = format!("connector:stopped-{nth}");
        let running = Arc::new(Mutex::new(None::<Arc<std::sync::atomic::AtomicBool>>));
        let told = running.clone();
        let (ctx, _) = with_host(&server, &folder, cut(most), &place, move |passed| {
            if passed == nth {
                told.lock().unwrap().as_ref().unwrap().store(false, Ordering::SeqCst);
            }
        });
        *running.lock().unwrap() = Some(ctx.running.clone());
        let mut poll = open(&ctx, 16);
        assert!(!poll.turn(), "the turn is not done");
        assert_eq!((parts(&server).len(), record(&mut poll).unwrap()["at"]["part"].clone()), (nth, json!(nth)));
        assert_eq!(folder.names(), ["a"]);
        ctx.running.store(true, Ordering::SeqCst);
        assert!(poll.turn());
        assert_eq!((parts(&server), done(&folder)), (expected(records, most), vec!["a".to_string()]), "{nth}");
    }
    // each thing done on the folder, which fails and everything after it
    for stop in 0.. {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("a", orders(records));
        let (mut ctx, _) = source(&server, &folder, cut(most));
        ctx.place = format!("connector:failing-{stop}");
        let mut poll = open(&ctx, 16);
        let operations = Arc::new(AtomicUsize::new(0));
        let count = operations.clone();
        poll.settings.folder = Box::new(Meddled(folder.made(), move |_: &str, _: &OsStr| {
            if count.fetch_add(1, Ordering::SeqCst) >= stop {
                return Err(io::Error::other("the folder fails here"));
            }
            Ok(())
        }));
        poll.turn();
        drop(poll);
        let mut poll = open(&ctx, 16);
        assert!(poll.turn());
        assert_eq!(parts(&server), expected(records, most), "{stop}");
        assert_eq!((record(&mut poll), done(&folder)), (None, vec!["a".to_string()]), "{stop}");
        if operations.load(Ordering::SeqCst) < stop {
            break;
        }
    }
}

fn a_file_changed_or_removed_in_the_middle_is_not_gone_on_with(on: Kind) {
    let server = Server::start();
    let lost = |now: &str| format!("\"a\" was published up to at least part 1, and the file is {now} now: the rest of it is not published");
    for (case, now) in [("removed", "gone"), ("changed", "another one")] {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("a", orders(6));
        let place = format!("connector:{case}");
        killed_after(&server, &folder, &cut(2), &place, 2);
        match case {
            "removed" => std::fs::remove_file(folder.0.join("a")).unwrap(),
            _ => folder.put("a", orders(3)),
        }
        let (mut ctx, hops) = source(&server, &folder, cut(2));
        ctx.place = place;
        let mut poll = open(&ctx, 16);
        assert!(poll.turn());
        assert_eq!(hops.errors(), [lost(now)], "{case}");
        assert_eq!(record(&mut poll), None);
        // the new file of that name is a file like any other
        let mut all = expected(6, 2)[..2].to_vec();
        if case == "changed" {
            all.extend(expected(3, 2));
            assert_eq!(done(&folder), ["a"]);
        }
        assert_eq!(parts(&server), all, "{case}");
    }
    // while it is published: it is another one at a window of the second reading
    empty(&server);
    let folder = Arc::new(Temp::on(on));
    folder.write("a", orders(9));
    let partner = folder.clone();
    let (ctx, hops) = with_host(&server, &folder, cut(2), "connector:meanwhile", move |passed| {
        if passed == 1 {
            partner.put("a", orders(3));
        }
    });
    let mut poll = open(&ctx, 4);
    assert!(poll.turn());
    // this turn counted the part as it published it
    assert_eq!(hops.hops.errors(), ["\"a\" was published up to part 1, and the file is another one now: the rest of it is not published"]);
    assert_eq!((record(&mut poll), folder.names()), (None, vec!["a".to_string()]));
    assert_eq!(parts(&server), expected(9, 2)[..1]);
    assert!(poll.turn());
    assert_eq!(parts(&server)[1..], expected(3, 2));
}

/// A change of the rights, or a backup that puts the times back, is no other
/// file: the parts that follow are those of the first look, once each.
fn a_file_whose_rights_alone_change_goes_on_with_its_parts(on: Kind) {
    let server = Server::start();
    // while the unit is down
    let folder = Temp::on(on);
    folder.write("a", orders(9));
    let place = "connector:rights-down";
    killed_after(&server, &folder, &cut(2), place, 2);
    changed(&folder, "a", RIGHTS);
    let (mut ctx, hops) = source(&server, &folder, cut(2));
    ctx.place = place.into();
    let mut poll = open(&ctx, 16);
    assert!(poll.turn());
    assert_eq!(parts(&server), expected(9, 2));
    assert_eq!((hops.errors(), record(&mut poll), done(&folder)), (vec![], None, vec!["a".to_string()]));
    // while it is published, once and then twice: what a second change leaves
    // is for the next turn
    for (place, times) in [("connector:rights-once", 1), ("connector:rights-twice", 2)] {
        empty(&server);
        let folder = Arc::new(Temp::on(on));
        folder.write("a", orders(9));
        let partner = folder.clone();
        let (ctx, hops) = with_host(&server, &folder, cut(2), place, move |passed| {
            if passed <= times {
                changed(&partner, "a", RIGHTS);
            }
        });
        let mut poll = open(&ctx, 4);
        assert!(poll.turn());
        // SFTP says nothing of a change of the rights
        if times == 2 && parts(&server).len() < 5 {
            assert_eq!(hops.hops.errors().len(), 1, "{:?}", hops.hops.errors());
            assert!(hops.hops.errors()[0].contains("it goes on at the next turn"), "{:?}", hops.hops.errors());
            assert_eq!(folder.names(), ["a"]);
            assert!(poll.turn());
        } else {
            assert_eq!(hops.hops.errors(), Vec::<String>::new());
        }
        assert_eq!(parts(&server), expected(9, 2), "{times}");
        assert_eq!((record(&mut poll), done(&folder)), (None, vec!["a".to_string()]));
    }
}

/// Over SFTP a file written again within the second, with the same size and
/// time, has nothing that says so but its bytes.
fn a_file_written_again_between_the_two_readings_is_not_mixed(on: Kind) {
    let server = Server::start();
    let (before, after) = (orders(7), orders(7).replace('o', "p"));
    // the reading of the third window the second time, and of the first one
    let windows = before.len().div_ceil(16);
    for at in [windows, windows + 2] {
        empty(&server);
        let folder = Arc::new(Temp::on(on));
        folder.write("a", &before);
        let (mut ctx, hops) = source(&server, &folder, cut(2));
        ctx.place = format!("connector:again-{at}");
        let mut poll = open(&ctx, 16);
        let (partner, content, reads) = (folder.clone(), after.clone(), AtomicUsize::new(0));
        poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
            if operation == "read" && reads.fetch_add(1, Ordering::SeqCst) == at {
                partner.again("a", &content, true);
            }
            Ok(())
        }));
        assert!(poll.turn());
        // nothing of a window is published unless it is the one that was read first
        let published = parts(&server);
        assert!(published.iter().all(|(.., text)| !text.contains('p')), "{published:?}");
        assert_eq!(published.is_empty(), at == windows, "{published:?}");
        assert_eq!(hops.errors().len(), usize::from(!published.is_empty()), "{:?}", hops.errors());
        assert_eq!((record(&mut poll), folder.names()), (None, vec!["a".to_string()]));
        poll.settings.folder = folder.made();
        assert!(poll.turn());
        assert_eq!(parts(&server)[published.len()..].iter().map(|(.., text)| text.matches('p').count()).sum::<usize>(), 7);
        assert_eq!(done(&folder), ["a"]);
    }
}

fn the_manifest_edited_in_the_middle(on: Kind) {
    let server = Server::start();
    let begun = |case: &str| {
        empty(&server);
        let folder = Temp::on(on);
        folder.write("a", orders(7));
        killed_after(&server, &folder, &cut(2), &format!("connector:{case}"), 2);
        folder
    };
    let go_on = |folder: &Temp, case: &str, more: Value| {
        let (mut ctx, hops) = source(&server, folder, more);
        ctx.place = format!("connector:{case}");
        let mut poll = open(&ctx, 16);
        assert!(poll.turn());
        assert_eq!((hops.errors(), record(&mut poll), done(folder)), (vec![], None, vec!["a".to_string()]), "{case}");
        parts(&server).into_iter().map(|(part, last, first, text)| (part, last, first, text.lines().count())).collect::<Vec<_>>()
    };
    // other bounds: it goes on after what is recorded, and what is sent again
    // with other bounds is another message
    let folder = begun("most");
    let all = go_on(&folder, "most", cut(3));
    assert_eq!(all, [(1, false, 1, 2), (2, false, 3, 2), (2, false, 3, 3), (3, true, 6, 2)]);
    // what says where a record ends: from the first part again
    let folder = begun("quotes");
    let all = go_on(&folder, "quotes", json!({"SPLIT": 3, "HEADER": true, "QUOTES": false}));
    assert_eq!(all, [(1, false, 1, 2), (2, false, 3, 2), (1, false, 1, 3), (2, false, 4, 3), (3, true, 7, 1)]);
    // another folder: how much of the file is published is said
    let folder = begun("elsewhere");
    let other = Temp::on(on);
    let (mut ctx, hops) = source(&server, &other, cut(2));
    ctx.place = "connector:elsewhere".into();
    assert!(open(&ctx, 16).turn());
    let errors = hops.errors();
    assert!(errors.len() == 1 && errors[0].ends_with(". The bus has at least 1 part of it"), "{errors:?}");
    assert_eq!(folder.names(), ["a"]);
    // no SPLIT: the file is taken as a whole
    let folder = begun("none");
    let (mut ctx, hops) = source(&server, &folder, json!({}));
    ctx.place = "connector:none".into();
    let mut poll = open(&ctx, 16);
    assert!(poll.turn());
    let whole = server.published().pop().unwrap();
    assert_eq!((whole["body"].as_str(), &whole["part"]), (Some(orders(7).as_str()), &Value::Null));
    assert_eq!((hops.errors(), record(&mut poll), done(&folder)), (vec![], None, vec!["a".to_string()]));
}

/// Over SFTP the digest of the whole file is what tells the two apart.
fn a_file_written_again_with_its_size_and_time_while_the_unit_is_down_is_another_one(on: Kind) {
    let server = Server::start();
    let folder = Temp::on(on);
    folder.write("a", orders(6));
    let place = "connector:same-size";
    killed_after(&server, &folder, &cut(2), place, 2);
    folder.again("a", orders(6).replace('o', "p"), true);
    let (mut ctx, hops) = source(&server, &folder, cut(2));
    ctx.place = place.into();
    let mut poll = open(&ctx, 16);
    assert!(poll.turn());
    assert_eq!(hops.errors(), ["\"a\" was published up to at least part 1, and the file is another one now: the rest of it is not published"]);
    assert_eq!(parts(&server).iter().filter(|(.., text)| text.contains('p')).count(), 3);
    assert_eq!(done(&folder), ["a"]);
}

/// Two files of one name, size and time, with the same first parts: each part
/// of the second one is a message of its own.
fn a_file_like_a_former_one_but_for_its_end_has_all_its_parts(on: Kind) {
    let server = Server::start();
    let folder = Temp::on(on);
    folder.write("a", orders(7));
    let time = std::fs::metadata(folder.0.join("a")).unwrap().modified().unwrap();
    let (mut ctx, _) = source(&server, &folder, cut(2));
    ctx.place = "connector:twins".into();
    let mut poll = open(&ctx, 16);
    assert!(poll.turn());
    folder.write("a", orders(7).replace("o7,7", "o7,8"));
    std::fs::File::options().write(true).open(folder.0.join("a")).unwrap().set_modified(time).unwrap();
    assert!(poll.turn());
    assert_eq!(parts(&server).len(), 8);
}

fn a_failure_between_two_parts_leaves_the_other_files_for_later(on: Kind) {
    let server = Server::start();
    let folder = Temp::on(on);
    folder.write("a", orders(20));
    written_at(&folder, "a", 1_000);
    folder.write("b", orders(1));
    let (mut ctx, hops) = source(&server, &folder, cut(2));
    ctx.place = "connector:failing".into();
    let mut poll = open(&ctx, 16);
    let (windows, reads) = (orders(20).len().div_ceil(16), AtomicUsize::new(0));
    poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
        if operation == "read" && name == "a" && reads.fetch_add(1, Ordering::SeqCst) == windows + 4 {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "not now"));
        }
        Ok(())
    }));
    assert!(poll.turn());
    let errors = hops.errors();
    assert!(errors.len() == 1 && errors[0].ends_with("The other files wait until it can"), "{errors:?}");
    let first = parts(&server).len();
    assert!(first > 0 && first < 10, "{first}");
    assert_eq!(record(&mut poll).map(|record| record["at"]["part"].as_u64()), Some(Some(first as u64)));
    poll.settings.folder = folder.made();
    assert!(poll.turn());
    assert_eq!(parts(&server).len(), 11);
    assert_eq!(done(&folder), ["a", "b"]);
}

/// The number of parts is the one that the turn counted as it published them.
fn a_file_removed_while_its_parts_go_out_is_said_to_be_gone(on: Kind) {
    let server = Server::start();
    let folder = Arc::new(Temp::on(on));
    folder.write("a", orders(20));
    let (mut ctx, hops) = source(&server, &folder, cut(2));
    ctx.place = "connector:removed".into();
    let mut poll = open(&ctx, 16);
    let (windows, reads, file) = (orders(20).len().div_ceil(16), AtomicUsize::new(0), folder.0.join("a"));
    poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
        if operation == "read" && reads.fetch_add(1, Ordering::SeqCst) == windows + 4 {
            std::fs::remove_file(&file).unwrap();
        }
        Ok(())
    }));
    assert!(poll.turn());
    let first = parts(&server).len();
    assert!(first > 0 && first < 10, "{first}");
    let line = format!("\"a\" was published up to part {first}, and the file is gone now: the rest of it is not published");
    assert_eq!(hops.errors(), [line]);
    assert_eq!(record(&mut poll), None);
}

/// A folder that is away has no file: that says nothing of the file.
fn a_folder_that_goes_away_between_two_parts_is_gone_on_with(on: Kind) {
    let server = Server::start();
    let folder = Arc::new(Temp::on(on));
    folder.write("a", orders(20));
    let (mut ctx, hops) = source(&server, &folder, cut(2));
    ctx.place = "connector:away".into();
    let mut poll = open(&ctx, 16);
    let (here, away) = (folder.0.clone(), folder.0.with_extension("away"));
    let (windows, reads, to) = (orders(20).len().div_ceil(16), AtomicUsize::new(0), away.clone());
    poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
        if operation == "read" && reads.fetch_add(1, Ordering::SeqCst) == windows + 4 {
            std::fs::rename(&here, &to).unwrap();
        }
        Ok(())
    }));
    poll.turn();
    let first = parts(&server).len();
    assert!(first > 0 && first < 10, "{first}");
    let errors = hops.errors();
    assert!(errors.iter().all(|line| !line.contains("another one") && !line.contains("is gone now")), "{errors:?}");
    assert_eq!(record(&mut poll).map(|record| record["at"]["part"].as_u64()), Some(Some(first as u64)));
    std::fs::rename(&away, &folder.0).unwrap();
    poll.settings.folder = folder.made();
    assert!(poll.turn());
    assert_eq!(parts(&server), expected(20, 2));
    assert_eq!((record(&mut poll), done(&folder)), (None, vec!["a".to_string()]));
}

fn a_file_that_cannot_be_cut_publishes_nothing(on: Kind) {
    let server = Server::start();
    // each is wrong after parts that could have been published
    let good = orders(500);
    let long = format!("{good}o501,{}\n", "x".repeat(70_000));
    for (case, content, why) in [
        ("quote", format!("{good}\"o501,1\n").into_bytes(), "line 502: a quote is opened and never closed"),
        ("byte", [good.as_bytes(), b"o501,\xff\n"].concat(), "line 502: these bytes are no utf-8"),
        ("long", long.into_bytes(), "line 502: no message of the bus takes record 501"),
    ] {
        let folder = Temp::on(on);
        folder.write("a", &content);
        let (mut ctx, hops) = source(&server, &folder, cut(2));
        ctx.place = format!("connector:{case}");
        let mut poll = open(&ctx, 1000);
        assert!(poll.turn());
        assert_eq!(server.published().len(), 0, "{case}");
        let errors = hops.errors();
        assert!(errors.len() == 1 && errors[0].starts_with("\"a\" goes to \"failed\": ") && errors[0].contains(why), "{case}: {errors:?}");
        assert_eq!((record(&mut poll), folder.names()), (None, vec!["failed".to_string()]));
    }
}

/// The length by which a part is closed is that of the event that is sent.
#[test]
fn the_length_of_a_part_is_that_of_its_message() {
    let seen = folder::Seen { entry: folder::Entry::File, size: 123_456, modified: 1_798_798_500_123_000_000, changed: 0, ino: 0 };
    let name = "a \"b\"\u{1}é.csv";
    let file = (0..2000).fold("id,\"n\"\n".to_string(), |file, n| format!("{file}o{n},\"\u{1}é\\\t{}\"\n", "z".repeat(n % 40)));
    for most in [1, 7, 1_000_000] {
        let rules = Rules { most, header: true, quotes: true, separator: ',', charset: Charset::Utf8, frame: folder::part_frame(name, seen), room: 700 };
        let mut cut = Cut::new(rules).unwrap();
        let (mut rest, mut parts) = (file.as_bytes(), Vec::new());
        while !rest.is_empty() {
            let (n, part) = cut.feed(rest).unwrap();
            rest = &rest[n..];
            parts.extend(part);
        }
        let (closed, last) = cut.end().unwrap();
        parts.extend(closed);
        parts.push(last);
        assert!(parts.len() > 100);
        for (nth, part) in parts.iter().enumerate() {
            let text = records::text(cut.head(), &file.as_bytes()[part.begin as usize..part.end as usize], Charset::Utf8).unwrap();
            let piece = Piece { part: part.number, last: nth + 1 == parts.len(), first_record: part.first_record };
            let sent = folder::part_event(name, seen, piece, &to_raw_value(&text).unwrap());
            assert_eq!(sent.len() + usize::from(piece.last), part.length, "{most}: part {}", part.number);
            assert!(sent.len() <= 700);
            serde_json::from_slice::<Value>(&sent).unwrap();
        }
    }
}

#[test]
fn what_says_how_to_cut_is_refused_where_nothing_is_cut() {
    let folder = Temp::new();
    let refused = |more: Value| Settings::of(&config("file-poll", &folder, more), &runs(), "connector:files", ".vejas-x-".into()).err().unwrap_or_default();
    for (name, value) in [("HEADER", json!(true)), ("QUOTES", json!(true)), ("SEPARATOR", json!(","))] {
        assert_eq!(refused(json!({ name: value })), format!("{name} says how SPLIT cuts a file, and there is no SPLIT"));
    }
    assert!(refused(json!({"SPLIT": 1})).starts_with("HEADER is needed with SPLIT: "));
    for (more, says) in [
        (json!({"BODY": "json"}), "SPLIT cuts a text into its records: it goes with BODY = \"text\""),
        (json!({"BODY": "base64"}), "SPLIT cuts a text into its records: it goes with BODY = \"text\""),
        (json!({"CHARSET": "utf-16le"}), "SPLIT: a file in utf-16le cannot be cut"),
        (json!({"QUOTES": false, "SEPARATOR": ","}), "SEPARATOR is asked to know where a quote opens a field, and QUOTES is false"),
        (json!({"SEPARATOR": ";;"}), "SEPARATOR is one character"),
        (json!({"SEPARATOR": ""}), "SEPARATOR is one character"),
        (json!({"SEPARATOR": "\""}), "SPLIT: the separator is one character, no quote and no line break"),
        (json!({"SEPARATOR": "€", "CHARSET": "iso-8859-1"}), "SPLIT: iso-8859-1 has no character U+20AC, the separator"),
    ] {
        let mut all = cut(10);
        all.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        assert_eq!(refused(all.clone()), says, "{all}");
    }
    assert_eq!(refused(json!({"SPLIT": "10", "HEADER": "false", "QUOTES": "FALSE"})), "");
}

/// A bus that takes smaller messages after a stop than before it.
#[test]
#[ignore = "starts a nats-server"]
fn the_bus_takes_smaller_messages_after_a_stop() {
    let mut server = Server::start();
    let folder = Temp::new();
    let file = (0..400).fold("id,n\n".to_string(), |file, n| format!("{file}o{n},{}\n", "x".repeat(900)));
    folder.write("a", &file);
    let more = cut(1_000_000);
    killed_after(&server, &folder, &more, "connector:room", 2);
    let before = server.published().len();
    server.stop();
    server.with("max_payload: 16KB\n");
    assert!(comes(|| server.js.max_payload() == 16 << 10 && server.js.stream_state("VEJAS").is_ok()));
    let (mut ctx, hops) = source(&server, &folder, more);
    ctx.place = "connector:room".into();
    assert!(comes(|| open(&ctx, 4 << 20).turn() && folder.read("a").is_none()), "{:?}", hops.errors());
    let sent = server.published();
    assert!(sent[before..].iter().all(|event| event.to_string().len() <= 16 << 10));
    // every record, in order, with the part that was not recorded sent again
    let mut records: Vec<String> = sent.iter().flat_map(|event| event["body"].as_str().unwrap().lines().skip(1).map(String::from)).collect();
    records.dedup_by(|a, b| a == b);
    let mut seen = std::collections::HashSet::new();
    records.retain(|record| seen.insert(record.clone()));
    assert_eq!(records, file.lines().skip(1).collect::<Vec<_>>());
    assert_eq!(sent.last().unwrap()["last"], json!(true));
}

#[test]
#[ignore = "starts a nats-server"]
fn a_part_that_the_bus_refuses_sends_the_file_to_failed_and_says_how_much_of_it_is_there() {
    let server = Server::start();
    let api = bus::connect(&server.url).unwrap();
    let ask = |what: &str, body: Vec<u8>| {
        let answer = api.request(&format!("$JS.API.STREAM.{what}.VEJAS"), body, Duration::from_secs(5)).unwrap();
        let answer: Value = serde_json::from_slice(&answer.data).unwrap();
        assert!(answer["error"].is_null(), "{answer}");
        answer
    };
    let mut info = ask("INFO", Vec::new())["config"].take();
    info["max_msg_size"] = 400.into();
    ask("UPDATE", info.to_string().into_bytes());
    for (nth, says) in [(1, ""), (3, "; 2 parts of it are on the bus"), (2, "; 1 part of it is on the bus")] {
        let folder = Temp::new();
        let file = (1..=4).fold("id,n\n".to_string(), |file, n| format!("{file}o{n},{}\n", if n == nth { "x".repeat(900) } else { "y".into() }));
        folder.write("a", &file);
        let (mut ctx, hops) = source(&server, &folder, cut(1));
        ctx.place = format!("connector:refused-{nth}");
        let mut poll = open(&ctx, 4 << 20);
        assert!(poll.turn());
        let errors = hops.errors();
        let last = errors.last().unwrap();
        assert!(last.starts_with("\"a\" goes to \"failed\": publish to vx.in: ") && last.ends_with(says), "{errors:?}");
        assert_eq!(last.contains("on the bus"), !says.is_empty(), "{last}");
        assert_eq!((record(&mut poll), folder.names()), (None, vec!["failed".to_string()]));
    }
}

/// A file that its folder lets be read by windows is known by its content as a
/// whole: one set aside with another last change is put away.
#[test]
fn a_file_larger_than_a_window_is_known_by_its_content() {
    let folder = Temp::new();
    let bytes: Vec<u8> = (0..(parts::WINDOW * 2 + 17)).map(|n| (n % 251) as u8).collect();
    folder.write("a", &bytes);
    let settings = Settings::of(&config("file-poll", &folder, cut(1)), &runs(), "connector:files", ".vejas-x-".into()).unwrap();
    let seen = settings.folder.look(folder::At::top("a")).unwrap().unwrap();
    assert!(settings.holds(OsStr::new("a"), &seen, Some(&folder::digest(&bytes))).unwrap());
    let mut other = bytes.clone();
    *other.last_mut().unwrap() ^= 1;
    assert!(!settings.holds(OsStr::new("a"), &seen, Some(&folder::digest(&other))).unwrap());
}
