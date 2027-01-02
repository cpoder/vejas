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
    let mut looks = Looks { filling: false, full: false };
    assert_eq!(said(&mut looks, &[75, 80, 85, 79, 81]), [None, Some(Event::Filling), None, None, None]);
    assert_eq!(said(&mut looks, &[99, 100, 85, 99]), [Some(Event::Full), None, None, None]);
    assert_eq!(said(&mut looks, &[79, 99]), [None, Some(Event::Full)]);
    assert_eq!(said(&mut looks, &[70, 85]), [None, None]);
    assert_eq!(said(&mut looks, &[69, 85]), [None, Some(Event::Filling)]);
}

#[test]
fn a_stream_that_is_never_full_is_not_said() {
    let mut looks = Looks { filling: false, full: false };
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
        "[vejas] stream VEJAS is full: it holds 999 MB of the 1 GB it may. It refuses what comes and loses nothing of \
         what it holds. Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or raise \
         VEJAS_STREAM_MAX_BYTES"
    );
    let filling = line("VEJAS", &fill(850_000_000, Some(1_000_000_000), true), &Event::Filling);
    assert!(filling.starts_with("[vejas] stream VEJAS is filling: it holds 850 MB of the 1 GB it may. Full, it refuses"), "{filling}");
}

#[test]
#[ignore = "starts a nats-server"]
fn the_looks_at_a_real_stream_say_what_it_passes() {
    let server = crate::flows::hold::tests::Server::start();
    let js = server.js.clone();
    js.put_stream_limits(&bus::StreamConfig::bus("T", "vx").holding(2_000_000), false, true).unwrap();
    let mut looks = Looks { filling: false, full: false };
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
