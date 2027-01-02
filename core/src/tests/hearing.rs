//! The judgement of a watch on a model of the bucket, and a watch that is made
//! deaf on a server.

use super::*;

/// A look at a bucket whose last sequence is `last` and that holds `held`:
/// what it says, and what was asked.
fn look(hearing: &mut Hearing, last: u64, held: &[u64]) -> (Heard, Option<u64>) {
    let mut asked = None;
    let heard = hearing.look(last, |given| {
        asked = Some(given);
        Ok(held.iter().copied().find(|&written| written > given))
    });
    (heard, asked)
}

#[test]
fn a_bucket_that_stands_still_is_not_asked_about() {
    let mut hearing = Hearing::default();
    hearing.gave(7);
    for _ in 0..3 {
        assert_eq!(look(&mut hearing, 7, &[7]), (Heard::Well, None));
    }
    // nor an empty one
    assert_eq!(look(&mut Hearing::default(), 0, &[]), (Heard::Well, None));
}

#[test]
fn a_write_that_the_watch_does_not_give_is_judged_at_two_looks() {
    let mut hearing = Hearing::default();
    hearing.gave(7);
    // the first look has no second before it
    assert_eq!(look(&mut hearing, 8, &[7, 8]), (Heard::Well, None));
    assert_eq!(look(&mut hearing, 8, &[7, 8]), (Heard::Suspect, Some(7)));
    assert_eq!(look(&mut hearing, 8, &[7, 8]), (Heard::Deaf { say: true }, Some(7)));
    // opened again, and as deaf: said once
    for _ in 0..2 {
        hearing.opened();
        hearing.gave(7);
        assert_eq!(look(&mut hearing, 9, &[7, 8, 9]).0, Heard::Well);
        assert_eq!(look(&mut hearing, 9, &[7, 8, 9]).0, Heard::Suspect);
        assert_eq!(look(&mut hearing, 9, &[7, 8, 9]).0, Heard::Deaf { say: false });
    }
    // it gave something new, and went deaf again: said again
    hearing.opened();
    hearing.gave(9);
    assert_eq!(look(&mut hearing, 10, &[10]).0, Heard::Well);
    assert_eq!(look(&mut hearing, 10, &[10]).0, Heard::Suspect);
    assert_eq!(look(&mut hearing, 10, &[10]).0, Heard::Deaf { say: true });
}

#[test]
fn a_write_of_this_second_is_not_held_against_the_watch() {
    let mut hearing = Hearing::default();
    // a bucket that is written all the time, and a watch that is a little behind
    for last in 2..8 {
        assert_eq!(look(&mut hearing, last, &[last]).0, Heard::Well, "{last}");
        hearing.gave(last - 1);
    }
}

#[test]
fn a_write_that_is_given_between_two_looks_ends_the_suspicion() {
    let mut hearing = Hearing::default();
    hearing.gave(1);
    look(&mut hearing, 2, &[2]);
    assert_eq!(look(&mut hearing, 3, &[2, 3]).0, Heard::Suspect);
    hearing.gave(2);
    assert_eq!(look(&mut hearing, 3, &[2, 3]).0, Heard::Suspect, "of another write");
    hearing.gave(3);
    assert_eq!(look(&mut hearing, 3, &[3]), (Heard::Well, None));
}

#[test]
fn a_write_that_was_purged_or_aged_out_opens_nothing() {
    let mut hearing = Hearing::default();
    hearing.gave(4);
    look(&mut hearing, 6, &[]);
    assert_eq!(look(&mut hearing, 6, &[]), (Heard::Well, Some(4)));
    // nor is it asked about again
    for _ in 0..3 {
        assert_eq!(look(&mut hearing, 6, &[]), (Heard::Well, None));
    }
    // until the bucket goes on
    look(&mut hearing, 7, &[7]);
    assert_eq!(look(&mut hearing, 7, &[7]).0, Heard::Suspect);
}

#[test]
fn an_error_changes_nothing() {
    let mut hearing = Hearing::default();
    hearing.gave(1);
    look(&mut hearing, 2, &[2]);
    assert_eq!(hearing.look(2, |_| Err("no answer".into())), Heard::Well);
    assert_eq!(look(&mut hearing, 2, &[2]).0, Heard::Suspect);
    assert_eq!(hearing.look(2, |_| Err("no answer".into())), Heard::Well);
    assert_eq!(look(&mut hearing, 2, &[2]).0, Heard::Deaf { say: true });
}

#[test]
fn a_watch_that_fills_with_nothing_is_opened_again() {
    use std::time::{Duration, Instant};

    let (mut hearing, start) = (Hearing::default(), Instant::now());
    let at = |second| start + Duration::from_secs(second);
    let not_asked = || -> Result<bool, String> { panic!("asked of a watch that gives") };
    // slow, something every 9 s
    for given in (0..90).step_by(9) {
        for second in given..given + 9 {
            assert_eq!(hearing.filling(at(given), at(second), not_asked), Heard::Well, "{second}");
        }
    }
    for _ in 0..3 {
        assert_eq!(hearing.filling(at(0), at(10), || Ok(true)), Heard::Well, "an empty bucket");
        assert_eq!(hearing.filling(at(0), at(10), || Err("no answer".into())), Heard::Well);
    }
    assert_eq!(hearing.filling(at(0), at(10), || Ok(false)), Heard::Deaf { say: true });
    // opened again, and as silent: said once
    hearing.opened();
    assert_eq!(hearing.filling(at(11), at(21), || Ok(false)), Heard::Deaf { say: false });
}

/// Every consumer of the bucket's stream paused: the watch gets its heartbeats
/// and no write, as from a server that no longer follows the stream. A version
/// published meanwhile is heard by the watch that is opened again.
#[test]
#[ignore = "starts a nats-server"]
fn a_watch_made_deaf_is_opened_again_and_hears() {
    use std::time::{Duration, Instant};

    let server = crate::flows::hold::tests::Server::start();
    let (url, js) = (format!("nats://{}", server.at), server.js.clone());
    let store = crate::versions::open_store(&js).unwrap();
    let bucket = &vejas_connector::names::here().versions;
    // an entry of no file: the watch that is given it deletes it
    let write = |key: &str| {
        let began = Instant::now();
        // on a machine with much to do a put can get no answer in its time,
        // and the value be there or not
        while let Err(why) = store.put(key, r#"{"flow":"f"}"#) {
            if matches!(store.get(key), Ok(Some(_))) {
                break;
            }
            assert!(began.elapsed() < Duration::from_secs(60), "{why:?}");
        }
    };
    let within = |what: &str, most: Duration, done: &dyn Fn() -> bool| {
        let began = Instant::now();
        while !done() {
            assert!(began.elapsed() < most, "{what}");
            std::thread::sleep(Duration::from_millis(100));
        }
        eprintln!("{what}: {:?}", began.elapsed());
    };
    let heard = |key: &str| store.get(key).unwrap().is_none();

    write("before");
    let (registry, root) = (crate::units::Registry::default(), std::env::temp_dir());
    std::thread::spawn(move || crate::units::watch_versions(&url, registry, root));
    within("the watch is given what the bucket holds", Duration::from_secs(30), &|| heard("before"));
    // two looks and more: a watch that hears is left as it is
    std::thread::sleep(Duration::from_secs(3));

    let stream = format!("KV_{bucket}");
    let ask = |subject: String, body: String| {
        let answer = server.nc.request(&subject, body, Duration::from_secs(5)).unwrap();
        serde_json::from_slice::<serde_json::Value>(&answer.data).unwrap()
    };
    let names = ask(format!("$JS.API.CONSUMER.NAMES.{stream}"), String::new());
    let names = names["consumers"].as_array().expect("consumers").clone();
    assert!(!names.is_empty(), "the watch is a consumer of the bucket");
    for name in names {
        let name = name.as_str().unwrap();
        let paused = ask(
            format!("$JS.API.CONSUMER.PAUSE.{stream}.{name}"),
            r#"{"pause_until":"2099-01-01T00:00:00Z"}"#.into(),
        );
        assert_eq!(paused["paused"], true, "{paused}");
    }
    write("meanwhile");
    within("what was written meanwhile is heard", Duration::from_secs(30), &|| heard("meanwhile"));
}
