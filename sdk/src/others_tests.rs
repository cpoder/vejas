//! The questions that the other servers are asked, on servers that are not in a
//! cluster: each answers by itself, or a test answers for it.

use super::super::live::Server;
use super::super::look::tests::Greeter;
use super::super::*;
use super::{AGAIN_AFTER, KEPT_FOR};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::sync::atomic::AtomicUsize;

/// A server with no JetStream, and the port where it says its connections.
fn server() -> (Server, u16) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let server = Server::without_jetstream_and(&["-m", &port.to_string()]);
    (server, port)
}

fn none() -> Value {
    json!({"error": {"code": 503, "err_code": NOT_AVAILABLE, "description": "JetStream system temporarily unavailable"}})
}

fn held() -> Value {
    json!({"message": {"subject": "s", "seq": 7, "data": "NQ==", "time": "2027-01-02T03:04:05.5Z"}})
}

/// Answer each question of the API on `server` with what `say` gives for its
/// number, from 0. How many came.
fn answering(server: &Server, say: impl Fn(usize) -> Value + Send + 'static) -> Arc<AtomicUsize> {
    let bus = connect_own(&server.url()).unwrap();
    let mut asks = bus.subscribe("$JS.API.>").unwrap();
    bus.read_by_the_server().unwrap();
    let came = Arc::new(AtomicUsize::new(0));
    let counted = came.clone();
    std::thread::spawn(move || {
        let _bus = bus;
        while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
            ask.respond(say(counted.fetch_add(1, Ordering::SeqCst)).to_string()).unwrap();
        }
    });
    came
}

/// A connection of the URL that names `servers`, which is on `first`.
fn on(first: &Server, servers: &[String]) -> Bus {
    let url = servers.join(",");
    loop {
        let bus = connect_own(&url).unwrap();
        if bus.0.link.client.server_info().port == first.port() {
            return bus;
        }
    }
}

fn read(bus: &Bus) -> Result<Vec<u8>, String> {
    bus.jetstream().get_message("S", 7).map(|message| message.data.to_vec())
}

/// `num_connections`, open now, or `total_connections`, opened so far.
fn connections(monitor: u16, which: &str) -> u64 {
    // what has just closed is counted a moment longer
    std::thread::sleep(Duration::from_millis(100));
    let path = if which == "num_connections" { "connz" } else { "varz" };
    let mut to = std::net::TcpStream::connect(("127.0.0.1", monitor)).unwrap();
    write!(to, "GET /{path} HTTP/1.0\r\n\r\n").unwrap();
    let mut said = String::new();
    to.read_to_string(&mut said).unwrap();
    let body: Value = serde_json::from_str(said.split_once("\r\n\r\n").unwrap().1).unwrap();
    body[which].as_u64().unwrap()
}

#[test]
#[ignore = "starts a nats-server"]
fn what_a_server_cannot_say_is_asked_of_the_others() {
    let ((one, _), (other, _)) = (server(), server());
    let first = answering(&one, |_| none());
    let second = answering(&other, |_| held());
    let bus = on(&one, &[one.url(), other.url()]);
    let asked = Instant::now();
    assert_eq!(read(&bus).unwrap(), b"5");
    assert!(asked.elapsed() < ANOTHER_ANSWER_WITHIN, "{:?}", asked.elapsed());
    assert_eq!(second.load(Ordering::SeqCst), 1);
    assert!(first.load(Ordering::SeqCst) <= 2);
}

#[test]
#[ignore = "starts a nats-server"]
fn what_no_server_can_say_stands_after_its_time() {
    let ((one, _), (other, _)) = (server(), server());
    let (first, second) = (answering(&one, |_| none()), answering(&other, |_| none()));
    let bus = on(&one, &[one.url(), other.url()]);
    let asked = Instant::now();
    let why = read(&bus).unwrap_err();
    assert!(why.contains("temporarily unavailable"), "{why}");
    let waited = asked.elapsed();
    assert!(waited >= ANOTHER_ANSWER_WITHIN && waited < 3 * ANOTHER_ANSWER_WITHIN, "{waited:?}");
    let (first, second) = (first.load(Ordering::SeqCst), second.load(Ordering::SeqCst));
    assert!((3..=6).contains(&first), "{first}");
    assert!((2..=5).contains(&second), "{second}");
}

#[test]
#[ignore = "starts a nats-server"]
fn another_server_that_cannot_say_it_either_ends_no_round() {
    let ((one, _), (other, _)) = (server(), server());
    answering(&one, |n| if n < 2 { none() } else { held() });
    answering(&other, |_| none());
    assert_eq!(read(&on(&one, &[one.url(), other.url()])).unwrap(), b"5");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_alone_is_asked_again() {
    let (one, monitor) = server();
    let first = answering(&one, |n| if n < 2 { none() } else { held() });
    let bus = on(&one, &[one.url()]);
    let open = connections(monitor, "num_connections");
    assert_eq!(read(&bus).unwrap(), b"5");
    assert_eq!(first.load(Ordering::SeqCst), 3);
    assert_eq!(connections(monitor, "num_connections"), open);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_that_is_named_twice_is_asked_once() {
    let ((one, its), (other, theirs)) = (server(), server());
    let (first, second) = (answering(&one, |_| none()), answering(&other, |_| none()));
    let again = |server: &Server| format!("nats://localhost:{}", server.port());
    let bus = on(&one, &[one.url(), again(&one), other.url(), again(&other)]);
    let open = (connections(its, "num_connections"), connections(theirs, "num_connections"));
    assert!(read(&bus).is_err());
    let (first, second) = (first.load(Ordering::SeqCst), second.load(Ordering::SeqCst));
    assert!(first <= 6 && second <= 5, "{first} and {second}");
    assert_eq!(connections(its, "num_connections"), open.0, "the link's own server");
    assert_eq!(connections(theirs, "num_connections"), open.1 + 1, "the other one");
}

#[test]
#[ignore = "starts a nats-server"]
fn questions_asked_at_once_open_one_connection_to_each_server() {
    let ((one, its), (other, theirs)) = (server(), server());
    answering(&one, |_| none());
    answering(&other, |_| held());
    let bus = on(&one, &[one.url(), other.url()]);
    let opened = (connections(its, "total_connections"), connections(theirs, "total_connections"));
    let asking: Vec<_> = (0..100)
        .map(|_| {
            let bus = bus.clone();
            std::thread::spawn(move || read(&bus))
        })
        .collect();
    for answer in asking {
        assert_eq!(answer.join().unwrap().unwrap(), b"5");
    }
    assert_eq!(read(&bus).unwrap(), b"5");
    // one to the link's own server too, which its greeting gives away
    assert_eq!(connections(its, "total_connections"), opened.0 + 1);
    assert_eq!(connections(theirs, "total_connections"), opened.1 + 1);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_that_takes_no_connection_is_left_out() {
    let ((one, _), (other, _), (mut gone, _)) = (server(), server(), server());
    answering(&one, |_| none());
    answering(&other, |_| held());
    // takes the TCP connection and never greets
    let mute = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mute_url = format!("nats://{}", mute.local_addr().unwrap());
    let stopped = gone.url();
    let bus = on(&one, &[one.url(), mute_url, stopped, other.url()]);
    gone.stop();
    let asked = Instant::now();
    let asking: Vec<_> = (0..20)
        .map(|_| {
            let bus = bus.clone();
            std::thread::spawn(move || read(&bus))
        })
        .collect();
    for answer in asking {
        assert_eq!(answer.join().unwrap().unwrap(), b"5");
    }
    assert!(asked.elapsed() < 2 * ANOTHER_ANSWER_WITHIN, "{:?}", asked.elapsed());
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_that_has_stopped_since_its_connection_was_opened() {
    let ((one, _), (mut other, _)) = (server(), server());
    answering(&one, |_| none());
    answering(&other, |_| held());
    let bus = on(&one, &[one.url(), other.url()]);
    assert_eq!(read(&bus).unwrap(), b"5");
    other.stop();
    let asked = Instant::now();
    let why = read(&bus).unwrap_err();
    assert!(why.contains("temporarily unavailable"), "{why}");
    assert!(asked.elapsed() < 3 * ANOTHER_ANSWER_WITHIN, "{:?}", asked.elapsed());
}

#[test]
#[ignore = "starts a nats-server"]
fn the_connections_are_closed_once_unused_and_opened_again() {
    let ((one, _), (other, theirs)) = (server(), server());
    answering(&one, |_| none());
    answering(&other, |_| held());
    let bus = on(&one, &[one.url(), other.url()]);
    let open = connections(theirs, "num_connections");
    for _ in 0..2 {
        assert_eq!(read(&bus).unwrap(), b"5");
        assert_eq!(connections(theirs, "num_connections"), open + 1);
        // used again before its time: kept from there
        std::thread::sleep(KEPT_FOR / 2);
        assert_eq!(read(&bus).unwrap(), b"5");
        std::thread::sleep(KEPT_FOR * 3 / 4);
        assert_eq!(connections(theirs, "num_connections"), open + 1);
        std::thread::sleep(KEPT_FOR / 2);
        assert_eq!(connections(theirs, "num_connections"), open);
    }
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_that_says_nothing_delays_no_other() {
    let ((one, _), (other, _)) = (server(), server());
    answering(&one, |n| if n < 2 { none() } else { held() });
    // it takes each question and answers none
    let mute = connect_own(&other.url()).unwrap();
    let _asks = mute.subscribe("$JS.API.>").unwrap();
    mute.read_by_the_server().unwrap();
    let bus = on(&one, &[one.url(), other.url()]);
    let asked = Instant::now();
    assert_eq!(read(&bus).unwrap(), b"5");
    assert!(asked.elapsed() < ANOTHER_ANSWER_WITHIN / 2, "{:?}", asked.elapsed());
}

#[test]
#[ignore = "starts a nats-server"]
fn a_server_that_took_no_connection_is_left_out_for_a_while() {
    let ((one, _), (other, _)) = (server(), server());
    answering(&one, |_| none());
    answering(&other, |_| held());
    let mute = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mute_url = format!("nats://{}", mute.local_addr().unwrap());
    let bus = on(&one, &[one.url(), mute_url, other.url()]);
    let asked = Instant::now();
    for _ in 0..10 {
        assert_eq!(read(&bus).unwrap(), b"5");
    }
    assert!(asked.elapsed() < 2 * ANOTHER_ANSWER_WITHIN, "{:?}", asked.elapsed());
}

/// A link that opened as its server started: the greeting of that time names
/// no other server, and the one of now names it.
#[test]
fn the_servers_are_those_that_a_greeting_names_now() {
    let opened = |link: &Link| -> Vec<String> {
        let all = wait(super::connections(link));
        all.iter().map(|client| format!("127.0.0.1:{}", client.server_info().server_id)).collect()
    };
    let named = |greeters: [&Greeter; 2]| {
        for greeter in greeters {
            *greeter.others.lock().unwrap() = greeters.map(Greeter::at).to_vec();
        }
    };
    let (first, other) = (Greeter::start(), Greeter::start());
    let bus = connect_own(&format!("nats://{}", first.at())).unwrap();
    named([&first, &other]);
    assert_eq!(opened(&bus.0.link), [other.at()]);
    assert_eq!(opened(&bus.0.link), [other.at()]);
    // one to ask, which its greeting says is the link's own server
    assert_eq!((first.connections().0, other.connections().0), (2, 1));

    // named after the first question only
    let (first, other) = (Greeter::start(), Greeter::start());
    let bus = connect_own(&format!("nats://{}", first.at())).unwrap();
    assert_eq!(opened(&bus.0.link), [""; 0]);
    named([&first, &other]);
    assert_eq!(opened(&bus.0.link), [""; 0], "asked again at once");
    // the questions that come meanwhile keep what is known
    let end = Instant::now() + 4 * AGAIN_AFTER;
    while opened(&bus.0.link) != [other.at()] {
        assert!(Instant::now() < end, "named now, and not found");
        std::thread::sleep(Duration::from_millis(200));
    }
}
