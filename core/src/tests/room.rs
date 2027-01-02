use super::*;

fn fill(bytes: u64, max_bytes: Option<u64>, refuses_new: bool) -> bus::Fill {
    let state = bus::StreamState { last_seq: 7, messages: 7, ..Default::default() };
    bus::Fill { state, bytes, max_msgs: None, max_bytes, max_msg_size: None, refuses_new }
}

fn said(looks: &mut Looks, parts: &[u64]) -> Vec<Option<Event>> {
    parts.iter().map(|&part| looks.look(&fill(part * 10, Some(1_000), true))).collect()
}

#[test]
fn a_stream_that_fills_is_said_once_until_it_went_under_70() {
    let mut looks = Looks { filling: false, full: false, last: None };
    assert_eq!(said(&mut looks, &[75, 80, 85, 79, 81]), [None, Some(Event::Filling), None, None, None]);
    assert_eq!(said(&mut looks, &[89, 90, 85, 99]), [None, Some(Event::Full), None, None]);
    assert_eq!(said(&mut looks, &[79, 90]), [None, Some(Event::Full)]);
    assert_eq!(said(&mut looks, &[70, 85]), [None, None]);
    assert_eq!(said(&mut looks, &[69, 85]), [None, Some(Event::Filling)]);
}

#[test]
fn sources_wait_from_nine_tenths_of_the_nearer_limit_on() {
    let waits = |fill: &bus::Fill| {
        let part = Part::of(fill);
        let soon = pause(part.held, part.held, Duration::from_secs(5)).is_some();
        (part.full(), soon)
    };
    let parts = [84, 85, 89, 90, 91].map(|part| waits(&fill(part * 10, Some(1_000), true)));
    assert_eq!(parts, [(false, false), (false, true), (false, true), (true, true), (true, true)], "in bytes");
    let messages = |held: u64, refuses_new: bool| {
        let mut fill = fill(10, Some(1_000), refuses_new);
        (fill.state.messages, fill.max_msgs) = (held, Some(100));
        fill
    };
    assert_eq!([89, 90, 91].map(|held| waits(&messages(held, true)).0), [false, true, true], "in messages");
    assert_eq!(waits(&messages(100, false)), (false, false), "it lets go of its oldest");
    assert_eq!(waits(&fill(1_000, Some(1_000), false)), (false, false), "it lets go of its oldest");
    assert_eq!(waits(&fill(1_000_000, None, true)), (false, false), "no limit");
    assert_eq!(
        line("VEJAS", &messages(90, true), &Event::Full),
        "[vejas] stream VEJAS is full: it holds 90 of the 100 messages it may, and keeps the rest for what flows send. \
         Webhooks get 503 and sources wait. Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or \
         raise the stream's max_msgs"
    );
}

#[test]
fn a_stream_that_fills_is_looked_at_in_half_the_time_that_it_has_left() {
    let secs = |s: u64| Some(Duration::from_secs(s));
    let five = Duration::from_secs(5);
    assert_eq!(pause(0.4, 0.5, five), secs(10), "40 % left at 10 % in 5 s");
    assert_eq!(pause(0.79, 0.89, five), secs(1), "a second at least");
    assert_eq!(pause(0.87, 0.88, Duration::from_secs(600)), Some(STREAM_LOOK_AGAIN), "near");
    assert_eq!(pause(0.95, 0.92, five), Some(STREAM_LOOK_AGAIN), "near, and shrinking");
    assert_eq!(pause(0.6, 0.5, five), None, "it shrinks");
    assert_eq!(pause(0.5, 0.5, five), None, "it does not grow");
    assert_eq!(pause(0.199, 0.2, Duration::from_secs(30)), Some(STREAM_LOOK_EVERY), "half a minute at most");
    // from one look to the next, each with its own limit, in fractions of it
    let mut looks = Looks { filling: false, full: false, last: None };
    let at = Instant::now();
    let mut pace = |bytes: u64, max: u64, secs: u64| {
        looks.pace(Part::of(&fill(bytes, Some(max), true)), at + Duration::from_secs(secs))
    };
    assert_eq!(pace(400, 1_000, 0), None, "the first look");
    assert_eq!(pace(1_000, 2_000, 5), secs(10), "half of the limit of this look");
    assert_eq!(pace(1_000, 4_000, 10), None, "a limit raised: less of it is held");
    // 30 GB that gain 150 MB, half a percent, in 5 s
    assert_eq!(pace(23_850_000_000, 30_000_000_000, 15), secs(1), "a limit lowered: 55 % more of it in 5 s");
    assert_eq!(pace(24_000_000_000, 30_000_000_000, 20), secs(30), "0.5 % in 5 s, 10 % left: half of 100 s");
}

#[test]
fn a_stream_that_is_no_longer_full_for_sources_is_looked_at_again_after_a_second() {
    let at = Instant::now();
    let paces = |held: &[u64]| {
        let mut looks = Looks { filling: false, full: false, last: None };
        let paces = held.iter().enumerate().map(|(second, &held)| {
            looks.pace(Part::of(&fill(held * 10, Some(1_000), true)), at + Duration::from_secs(second as u64))
        });
        paces.collect::<Vec<_>>()
    };
    let secs = |s: f64| Some(Duration::from_secs_f64(s));
    // 45 % left at 5 % a second: half of 9 s
    assert_eq!(paces(&[95, 40, 45]), [Some(STREAM_LOOK_AGAIN), secs(1.0), secs(4.5)]);
    assert_eq!(paces(&[60, 40]), [None, None], "it shrinks, and was never full");
}

#[test]
fn a_stream_that_is_never_full_is_not_said() {
    let mut looks = Looks { filling: false, full: false, last: None };
    assert_eq!(looks.look(&fill(999, Some(1_000), false)), None, "it drops its oldest");
    assert_eq!(looks.look(&fill(999, None, true)), None, "no limit");
    assert_eq!(looks.look(&fill(999, Some(1_000), true)), Some(Event::Full));
    assert_eq!(looks.look(&fill(999, None, true)), None);
    assert_eq!(looks.look(&fill(999, Some(1_000), true)), Some(Event::Full), "the limit is back");
}

#[test]
fn a_size_is_read_in_powers_of_ten() {
    let sizes = [999, 1_000, 18_874_368, 999_999_999, 1_000_000_000, 1_550_000_000, 40_000_000_000, 2_000_000_000_000];
    assert_eq!(
        sizes.map(size),
        ["999 B", "1 kB", "18.8 MB", "999.9 MB", "1 GB", "1.5 GB", "40 GB", "2 TB"]
    );
}

#[test]
fn the_line_says_what_is_held_the_limit_and_what_to_do() {
    let full = fill(999_000_000, Some(1_000_000_000), true);
    assert_eq!(
        line("VEJAS", &full, &Event::Full),
        "[vejas] stream VEJAS is full: it holds 999 MB of the 1 GB it may, and keeps the rest for what flows send. \
         Webhooks get 503 and sources wait. Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or \
         raise VEJAS_STREAM_MAX_BYTES"
    );
    let filling = line("VEJAS", &fill(850_000_000, Some(1_000_000_000), true), &Event::Filling);
    assert!(filling.starts_with("[vejas] stream VEJAS is filling: it holds 850 MB of the 1 GB it may. From 90 % on, webhooks get 503 and sources wait. Set"), "{filling}");
}

#[test]
#[ignore = "starts a nats-server"]
fn the_looks_at_a_real_stream_say_what_it_passes() {
    let server = crate::flows::hold::tests::Server::start();
    let js = server.js.clone();
    js.put_stream_limits(&bus::StreamConfig::bus("T", "vx").holding(2_000_000), false, true).unwrap();
    let mut looks = Looks { filling: false, full: false, last: None };
    // each message of 10 kB is about half a hundredth of the limit
    let mut to = |percent: u64| {
        let fill = |js: &bus::JetStream| js.stream_fill("T").unwrap().unwrap();
        if fill(&js).bytes > percent * 20_000 {
            js.purge_stream("T").unwrap();
        }
        while fill(&js).bytes < percent * 20_000 && js.publish("vx.a", [b'x'; 10_000]).is_ok() {}
        looks.look(&fill(&js))
    };
    assert_eq!(
        [75, 85, 100, 85, 65, 85].map(&mut to),
        [None, Some(Event::Filling), Some(Event::Full), None, None, Some(Event::Filling)]
    );
}
