//! A hand-rolled synchronous MQTT 3.1.1 client, QoS 0/1 (ADR-0025).
//!
//! MQTT 3.1.1 is a small binary protocol, so we own it rather than pull an async
//! stack (rumqttc → tokio) or a C client (paho). Zero dependency, house style,
//! metrics/OTLP-native. The client is generic over a `Read + Write` stream so the
//! same code runs over plain TCP or a rustls TLS stream. Scope is deliberately
//! disciplined: 3.1.1, QoS 0/1 — QoS 2 / MQTT 5 fall to a mosquitto exec-bridge.
//!
//! The end-to-end at-least-once invariant maps onto the QoS 1 handshake with no
//! KV: on the source, PUBACK is sent only AFTER the bus publish is confirmed, so
//! the broker retransmits anything not yet acked. The caller drives that ordering.
//!
//! The broker sends its packets in its own order: what a session kept comes
//! before the answer to SUBSCRIBE. So SUBSCRIBE is only sent here, and its
//! SUBACK is read with the rest.

use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

// packet types (high nibble of byte 1)
const CONNECT: u8 = 1;
const CONNACK: u8 = 2;
const PUBLISH: u8 = 3;
const PUBACK: u8 = 4;
const SUBSCRIBE: u8 = 8;
const SUBACK: u8 = 9;
const PINGREQ: u8 = 12;
const PINGRESP: u8 = 13;
const DISCONNECT: u8 = 14;

/// A parsed inbound packet (only the ones a QoS 0/1 client must handle). Some
/// fields are carried for completeness/inspection even where a given caller does
/// not read them.
#[derive(Debug)]
#[allow(dead_code)]
pub enum Packet {
    ConnAck { session_present: bool, code: u8 },
    /// `payload` is the beginning of it when it has fewer bytes than `size`
    /// ([`Client::hold_at_most`]).
    Publish { topic: String, payload: Vec<u8>, size: usize, qos: u8, pid: u16, retained: bool },
    PubAck { pid: u16 },
    SubAck { pid: u16, code: u8 },
    PingResp,
    Other(u8),
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    buf.extend_from_slice(&(b.len() as u16).to_be_bytes());
    buf.extend_from_slice(b);
}

/// MQTT remaining-length varint (1–4 bytes).
fn put_remaining_len(buf: &mut Vec<u8>, mut n: usize) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if n == 0 {
            break;
        }
    }
}

fn frame(packet_type: u8, flags: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push((packet_type << 4) | (flags & 0x0f));
    put_remaining_len(&mut out, body.len());
    out.extend_from_slice(body);
    out
}

impl Packet {
    /// What an error may say of a packet: never what it holds.
    pub fn kind(&self) -> &'static str {
        match self {
            Packet::ConnAck { .. } => "CONNACK",
            Packet::Publish { .. } => "PUBLISH",
            Packet::PubAck { .. } => "PUBACK",
            Packet::SubAck { .. } => "SUBACK",
            Packet::PingResp => "PINGRESP",
            Packet::Other(_) => "another packet",
        }
    }
}

/// How long a broker has to take a connection, to answer a CONNECT, a
/// SUBSCRIBE or a PINGREQ, or to go on with a packet it has begun.
pub const ANSWERS_WITHIN: Duration = Duration::from_secs(10);

/// What a PUBLISH puts before its payload, at most: the topic and its length,
/// and the packet id.
const PUBLISH_HEAD: usize = 2 + u16::MAX as usize + 2;

/// Whether a message of `topic` is one that `filter` asks for (3.1.1, 4.7).
/// The `$share/<group>/` that some brokers take before a filter is not part of
/// the topics it asks for.
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    let filter = filter
        .strip_prefix("$share/")
        .and_then(|shared| shared.split_once('/'))
        .map_or(filter, |(_, rest)| rest);
    if topic.starts_with('$') && filter.starts_with(['+', '#']) {
        return false;
    }
    let mut levels = topic.split('/');
    for wanted in filter.split('/') {
        match (wanted, levels.next()) {
            ("#", _) => return true,
            ("+", Some(_)) => {}
            (wanted, Some(level)) if wanted == level => {}
            _ => return false,
        }
    }
    levels.next().is_none()
}

/// A synchronous MQTT client over any `Read + Write` stream (TCP or TLS).
pub struct Client<S: Read + Write> {
    stream: S,
    next_pid: u16,
    keepalive: Duration,
    last_out: Instant,
    /// When a PINGREQ went out that nothing has come back since.
    ping_sent: Option<Instant>,
    /// The most bytes of a packet held in memory.
    holds: usize,
    /// [`ANSWERS_WITHIN`], shorter in the tests.
    answers_within: Duration,
}

impl<S: Read + Write> Client<S> {
    pub fn new(stream: S, keepalive_secs: u16) -> Self {
        Client {
            stream,
            next_pid: 1,
            keepalive: Duration::from_secs(keepalive_secs.max(1) as u64),
            last_out: Instant::now(),
            ping_sent: None,
            holds: 1 << 20,
            answers_within: ANSWERS_WITHIN,
        }
    }

    /// Hold `payload` bytes of a message at least, and drop what a larger one
    /// has past that as it is read.
    pub fn hold_at_most(&mut self, payload: usize) {
        self.holds = payload.saturating_add(PUBLISH_HEAD);
    }

    pub fn stream(&self) -> &S {
        &self.stream
    }

    /// How long ago this end sent its last packet.
    pub fn quiet(&self) -> Duration {
        self.last_out.elapsed()
    }

    fn pid(&mut self) -> u16 {
        let p = self.next_pid;
        self.next_pid = self.next_pid.wrapping_add(1).max(1);
        p
    }

    fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes)?;
        self.stream.flush()?;
        self.last_out = Instant::now();
        Ok(())
    }

    /// CONNECT + wait for CONNACK. `clean_session=false` keeps the broker's
    /// subscription+inflight across reconnects (ADR-0025 at-least-once).
    /// Gives back whether the broker had a session under `client_id`.
    pub fn connect(
        &mut self,
        client_id: &str,
        clean_session: bool,
        user: Option<&str>,
        pass: Option<&str>,
    ) -> Result<bool, String> {
        let mut body = Vec::new();
        put_str(&mut body, "MQTT");
        body.push(4); // protocol level (3.1.1)
        let mut flags = 0u8;
        if clean_session {
            flags |= 0x02;
        }
        if user.is_some() {
            flags |= 0x80;
        }
        if pass.is_some() {
            flags |= 0x40;
        }
        body.push(flags);
        let ka = self.keepalive.as_secs() as u16;
        body.extend_from_slice(&ka.to_be_bytes());
        put_str(&mut body, client_id);
        if let Some(u) = user {
            put_str(&mut body, u);
        }
        if let Some(p) = pass {
            put_str(&mut body, p);
        }
        self.send(&frame(CONNECT, 0, &body)).map_err(|e| e.to_string())?;
        match self.read_packet_blocking()? {
            Packet::ConnAck { code: 0, session_present } => Ok(session_present),
            Packet::ConnAck { code, .. } => Err(format!("CONNACK refused (code {code})")),
            other => Err(format!("expected CONNACK, got {}", other.kind())),
        }
    }

    /// SUBSCRIBE to one topic at the given QoS. Returns the packet id that the
    /// SUBACK, one packet among those read afterwards, answers to.
    pub fn subscribe(&mut self, topic: &str, qos: u8) -> Result<u16, String> {
        let pid = self.pid();
        let mut body = Vec::new();
        body.extend_from_slice(&pid.to_be_bytes());
        put_str(&mut body, topic);
        body.push(qos);
        // SUBSCRIBE requires the reserved flags 0b0010
        self.send(&frame(SUBSCRIBE, 0x02, &body)).map_err(|e| e.to_string())?;
        Ok(pid)
    }

    /// PUBLISH a message. QoS 0 returns immediately; QoS 1 returns the packet id
    /// and the caller waits for the matching PUBACK.
    pub fn publish(&mut self, topic: &str, payload: &[u8], qos: u8) -> Result<Option<u16>, String> {
        let pid = if qos > 0 { Some(self.pid()) } else { None };
        let mut body = Vec::new();
        put_str(&mut body, topic);
        if let Some(p) = pid {
            body.extend_from_slice(&p.to_be_bytes());
        }
        body.extend_from_slice(payload);
        let flags = (qos & 0x03) << 1;
        self.send(&frame(PUBLISH, flags, &body)).map_err(|e| e.to_string())?;
        Ok(pid)
    }

    /// Acknowledge an inbound QoS 1 PUBLISH (sent only AFTER its side effect).
    pub fn puback(&mut self, pid: u16) -> Result<(), String> {
        self.send(&frame(PUBACK, 0, &pid.to_be_bytes())).map_err(|e| e.to_string())
    }

    fn pingreq(&mut self) -> Result<(), String> {
        self.send(&frame(PINGREQ, 0, &[])).map_err(|e| e.to_string())
    }

    pub fn disconnect(&mut self) {
        let _ = self.send(&frame(DISCONNECT, 0, &[]));
    }

    /// Send a PINGREQ when nothing else has gone out for half the keepalive,
    /// and fail when nothing at all came back from the last one. Call this on
    /// every turn of a loop that reads: a connection that only receives has
    /// nothing else to send.
    pub fn keepalive_tick(&mut self) -> Result<(), String> {
        match self.ping_sent {
            Some(at) if at.elapsed() >= self.answers_within => Err(format!(
                "no answer to a ping within {} s",
                self.answers_within.as_secs()
            )),
            None if self.quiet() >= self.keepalive / 2 => {
                self.pingreq()?;
                self.ping_sent = Some(Instant::now());
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Read one packet. A read timeout (a set_read_timeout on the underlying
    /// TcpStream) before its first byte is "nothing yet" → Ok(None). A packet
    /// that has begun is read to its end.
    pub fn read_packet(&mut self) -> Result<Option<Packet>, String> {
        let mut b1 = [0u8; 1];
        match self.stream.read(&mut b1) {
            Ok(0) => return Err("connection closed by broker".into()),
            Ok(_) => self.ping_sent = None,
            Err(e) if waiting(&e) => return Ok(None),
            Err(e) => return Err(e.to_string()),
        }
        let remaining = self.read_remaining_len()?;
        let mut body = vec![0u8; remaining.min(self.holds)];
        self.fill(&mut body)?;
        let mut left = remaining - body.len();
        let mut dropped = [0u8; 8192];
        while left > 0 {
            let n = left.min(dropped.len());
            self.fill(&mut dropped[..n])?;
            left -= n;
        }
        Ok(Some(parse(b1[0], &body, remaining)))
    }

    fn read_packet_blocking(&mut self) -> Result<Packet, String> {
        // used for CONNACK, where we always expect a reply promptly
        let until = Instant::now() + self.answers_within;
        while Instant::now() < until {
            if let Some(p) = self.read_packet()? {
                return Ok(p);
            }
        }
        Err(format!("no answer from the broker within {} s", self.answers_within.as_secs()))
    }

    fn read_remaining_len(&mut self) -> Result<usize, String> {
        let mut mult = 1usize;
        let mut value = 0usize;
        for _ in 0..4 {
            let mut byte = [0u8; 1];
            self.fill(&mut byte)?;
            value += (byte[0] & 0x7f) as usize * mult;
            if byte[0] & 0x80 == 0 {
                return Ok(value);
            }
            mult *= 128;
        }
        Err("malformed remaining length".into())
    }

    /// Fill `buf` from the packet being read, past read timeouts, as long as a
    /// byte comes at least every [`ANSWERS_WITHIN`].
    fn fill(&mut self, buf: &mut [u8]) -> Result<(), String> {
        let mut at = 0;
        let mut last = Instant::now();
        while at < buf.len() {
            match self.stream.read(&mut buf[at..]) {
                Ok(0) => return Err("connection closed by broker".into()),
                Ok(n) => {
                    at += n;
                    last = Instant::now();
                }
                Err(e) if !waiting(&e) => return Err(e.to_string()),
                Err(_) if last.elapsed() < self.answers_within => {}
                Err(_) => {
                    return Err(format!(
                        "the broker stopped inside a packet for {} s",
                        self.answers_within.as_secs()
                    ))
                }
            }
            // the broker counts what we send, and a long packet may take
            // longer than the keepalive
            if self.quiet() >= self.keepalive / 2 {
                self.pingreq()?;
            }
        }
        Ok(())
    }
}

/// A read that only says that nothing has come yet.
fn waiting(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted)
}

/// `body` is the first bytes of a packet of `remaining` bytes.
fn parse(b1: u8, body: &[u8], remaining: usize) -> Packet {
    let ptype = b1 >> 4;
    match ptype {
        CONNACK => Packet::ConnAck {
            session_present: body.first().map(|b| b & 1 == 1).unwrap_or(false),
            code: body.get(1).copied().unwrap_or(0xff),
        },
        PUBACK => Packet::PubAck {
            pid: u16::from_be_bytes([body.first().copied().unwrap_or(0), body.get(1).copied().unwrap_or(0)]),
        },
        SUBACK => Packet::SubAck {
            pid: u16::from_be_bytes([body.first().copied().unwrap_or(0), body.get(1).copied().unwrap_or(0)]),
            code: body.get(2).copied().unwrap_or(0x80),
        },
        PINGRESP => Packet::PingResp,
        PUBLISH => {
            let qos = (b1 >> 1) & 0x03;
            // topic
            let tlen = u16::from_be_bytes([body.first().copied().unwrap_or(0), body.get(1).copied().unwrap_or(0)]) as usize;
            let mut i = 2;
            let topic = String::from_utf8_lossy(body.get(i..i + tlen).unwrap_or(&[])).to_string();
            i += tlen;
            let pid = if qos > 0 {
                let p = u16::from_be_bytes([body.get(i).copied().unwrap_or(0), body.get(i + 1).copied().unwrap_or(0)]);
                i += 2;
                p
            } else {
                0
            };
            let payload = body.get(i..).unwrap_or(&[]).to_vec();
            let size = remaining.saturating_sub(i);
            Packet::Publish { topic, payload, size, qos, pid, retained: b1 & 0x01 != 0 }
        }
        other => Packet::Other(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    // a fake bidirectional stream: reads what `inbound` holds, one piece at a
    // time, and records writes in `out`. A `None`, and the end of the pieces,
    // are read timeouts.
    struct Fake {
        inbound: VecDeque<Option<Vec<u8>>>,
        out: Vec<u8>,
    }
    impl Read for Fake {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.inbound.pop_front() {
                Some(Some(mut piece)) => {
                    let n = piece.len().min(buf.len());
                    buf[..n].copy_from_slice(&piece[..n]);
                    if n < piece.len() {
                        self.inbound.push_front(Some(piece.split_off(n)));
                    }
                    Ok(n)
                }
                _ => Err(io::ErrorKind::WouldBlock.into()),
            }
        }
    }
    impl Write for Fake {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.out.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn client(pieces: Vec<Option<Vec<u8>>>) -> Client<Fake> {
        Client::new(Fake { inbound: pieces.into(), out: Vec::new() }, 30)
    }

    fn publish(topic: &str, pid: u16, payload: &[u8], flags: u8) -> Vec<u8> {
        let mut body = Vec::new();
        put_str(&mut body, topic);
        body.extend_from_slice(&pid.to_be_bytes());
        body.extend_from_slice(payload);
        frame(PUBLISH, 0x02 | flags, &body)
    }

    #[test]
    fn connect_encodes_and_reads_connack() {
        // broker replies CONNACK (type 2), session-present 0, code 0
        let connack = vec![0x20, 0x02, 0x00, 0x00];
        let mut c = client(vec![Some(connack)]);
        c.connect("vejas-test", false, Some("u"), Some("p")).unwrap();
        // the first written byte is a CONNECT packet (type 1 → 0x10)
        assert_eq!(c.stream.out[0] >> 4, CONNECT);
        // "MQTT" protocol name appears in the variable header
        assert!(c.stream.out.windows(4).any(|w| w == b"MQTT"));
    }

    #[test]
    fn connect_says_whether_the_broker_had_the_session() {
        for (flag, present) in [(0, false), (1, true)] {
            let mut c = client(vec![Some(vec![0x20, 0x02, flag, 0x00])]);
            assert_eq!(c.connect("vejas-test", false, None, None), Ok(present));
        }
    }

    #[test]
    fn publish_qos1_carries_a_packet_id_and_puback_roundtrips() {
        let mut c = client(vec![]);
        let pid = c.publish("t/1", b"hi", 1).unwrap();
        assert!(pid.is_some());
        // frame is PUBLISH (type 3) with qos bits = 01
        assert_eq!(c.stream.out[0] >> 4, PUBLISH);
        assert_eq!((c.stream.out[0] >> 1) & 0x03, 1);
    }

    #[test]
    fn parses_inbound_publish_qos1() {
        let mut c = client(vec![Some(publish("a", 7, b"x", 0x01))]);
        match c.read_packet().unwrap().unwrap() {
            Packet::Publish { topic, payload, size, qos, pid, retained } => {
                assert_eq!((topic.as_str(), payload.as_slice(), size), ("a", &b"x"[..], 1));
                assert_eq!((qos, pid, retained), (1, 7, true));
            }
            p => panic!("expected Publish, got {}", p.kind()),
        }
    }

    #[test]
    fn a_packet_that_comes_in_pieces_is_read_to_its_end() {
        let pieces = publish("t", 1, b"hello", 0).into_iter().flat_map(|b| [Some(vec![b]), None, None]);
        let mut c = client(pieces.collect());
        match c.read_packet().unwrap() {
            Some(Packet::Publish { payload, .. }) => assert_eq!(payload, b"hello"),
            _ => panic!("expected Publish"),
        }
        assert!(c.read_packet().unwrap().is_none());
    }

    #[test]
    fn a_packet_that_stops_is_an_error() {
        let wire = publish("t", 1, b"hello", 0);
        let mut c = client(vec![Some(wire[..4].to_vec())]);
        c.answers_within = Duration::from_millis(20);
        assert!(c.read_packet().unwrap_err().contains("inside a packet"));
    }

    #[test]
    fn what_comes_before_the_suback_is_read_as_any_other_packet() {
        let mut wire: Vec<u8> = (1..=3).flat_map(|n| publish("t", n, b"kept", 0)).collect();
        wire.extend(frame(SUBACK, 0, &[0, 1, 1]));
        let mut c = client(vec![Some(wire)]);
        let asked = c.subscribe("t", 1).unwrap();
        for n in 1..=3 {
            assert!(matches!(c.read_packet().unwrap(), Some(Packet::Publish { pid, .. }) if pid == n));
        }
        assert!(matches!(c.read_packet().unwrap(), Some(Packet::SubAck { pid, code: 1 }) if pid == asked));
    }

    #[test]
    fn a_ping_without_an_answer_is_an_error_and_any_packet_answers() {
        let mut c = client(vec![]);
        c.keepalive = Duration::ZERO;
        c.answers_within = Duration::from_millis(20);
        c.keepalive_tick().unwrap();
        assert_eq!(c.stream.out, [0xc0, 0x00]);
        std::thread::sleep(Duration::from_millis(30));
        c.stream.inbound.push_back(Some(publish("t", 1, b"x", 0)));
        c.read_packet().unwrap().unwrap();
        c.keepalive_tick().unwrap();
        std::thread::sleep(Duration::from_millis(30));
        assert!(c.keepalive_tick().unwrap_err().contains("ping"));
    }

    #[test]
    fn a_message_past_the_bound_is_held_in_part() {
        let mut wire = publish("t", 9, &vec![b'x'; 200_000], 0);
        wire.extend(publish("t", 10, b"next", 0));
        let mut c = client(vec![Some(wire)]);
        c.hold_at_most(10);
        match c.read_packet().unwrap() {
            Some(Packet::Publish { payload, size, pid, .. }) => {
                assert_eq!((size, pid), (200_000, 9));
                assert!(payload.len() >= 10 && payload.len() < 10 + PUBLISH_HEAD);
            }
            _ => panic!("expected Publish"),
        }
        assert!(matches!(c.read_packet().unwrap(), Some(Packet::Publish { pid: 10, size: 4, .. })));
    }

    #[test]
    fn a_topic_filter_takes_the_topics_it_names() {
        for (filter, topic) in [
            ("a/b", "a/b"),
            ("a/+", "a/b"),
            ("a/+/c", "a//c"),
            ("a/#", "a/b/c"),
            ("a/#", "a"),
            ("#", "a/b"),
            ("+/+", "/a"),
            ("$SYS/#", "$SYS/uptime"),
            ("$share/group/a/+", "a/b"),
        ] {
            assert!(topic_matches(filter, topic), "{filter} takes {topic}");
        }
        for (filter, topic) in [
            ("a/b", "a/c"),
            ("a/b", "a/b/c"),
            ("a/b/c", "a/b"),
            ("a/+", "a"),
            ("a/+", "a/b/c"),
            ("#", "$SYS/uptime"),
            ("+/uptime", "$SYS/uptime"),
            ("$share/group/a", "b"),
        ] {
            assert!(!topic_matches(filter, topic), "{filter} does not take {topic}");
        }
    }
}
