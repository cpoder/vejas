//! What an emit carries beside its payload, and what a consumed message
//! carried (ADR-0042, ADR-0043): a key, headers, a time, and the emit's id.
//!
//! On the bus they are NATS headers: the key as [`KEY`], the time as [`TIME`]
//! in milliseconds since 1970-01-01 UTC written in decimal, the id as
//! [`MSG_ID`], which a stream reads to drop a duplicate, and each header under
//! its own name. Every driver reads and writes them through here, so that
//! every connector maps them alike.

/// The header that carries an emit's key.
pub const KEY: &str = "Vejas-Key";
/// The header that carries an emit's time, in milliseconds, in decimal.
pub const TIME: &str = "Vejas-Time";
/// The header a stream reads to drop a duplicate (ADR-0043).
pub const MSG_ID: &str = "Nats-Msg-Id";

/// At most this many headers on one emit (ADR-0043, point 2).
pub const MAX_HEADERS: usize = 64;
/// A header name is at most this many bytes.
pub const MAX_NAME: usize = 128;
/// The key, the header names and their values together, at most.
pub const MAX_BYTES: usize = 16 * 1024;

/// A key, headers, a time and an id: what an emit sets, or what a message
/// came with. Empty, it adds nothing to a message.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Envelope {
    pub key: Option<String>,
    /// In the order they were set, with their names as written.
    pub headers: Vec<(String, String)>,
    /// Milliseconds since 1970-01-01 UTC.
    pub time: Option<i64>,
    /// The emit's id (ADR-0043): set by the runtime, never by a flow.
    pub id: Option<String>,
}

/// Which parts of an envelope a sink has a place for (ADR-0043, point 3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Carries {
    pub key: bool,
    pub headers: bool,
    pub time: bool,
}

impl Carries {
    /// A sink that sends the body alone.
    pub const NOTHING: Carries = Carries { key: false, headers: false, time: false };
    pub const ALL: Carries = Carries { key: true, headers: true, time: true };
}

impl Envelope {
    /// Nothing set: no key, no header, no time, no id.
    pub fn is_empty(&self) -> bool {
        self.key.is_none() && self.headers.is_empty() && self.time.is_none() && self.id.is_none()
    }

    /// The parts a flow set (the id is the runtime's), as the trace names them.
    pub fn parts(&self) -> Vec<&'static str> {
        let mut parts = Vec::new();
        if self.key.is_some() {
            parts.push("key");
        }
        if !self.headers.is_empty() {
            parts.push("headers");
        }
        if self.time.is_some() {
            parts.push("time");
        }
        parts
    }

    /// The parts set here that a sink carrying `carries` would not send.
    pub fn not_carried(&self, carries: Carries) -> Vec<&'static str> {
        let mut parts = Vec::new();
        if self.key.is_some() && !carries.key {
            parts.push("key");
        }
        if !self.headers.is_empty() && !carries.headers {
            parts.push("headers");
        }
        if self.time.is_some() && !carries.time {
            parts.push("time");
        }
        parts
    }

    /// Whether what a flow set stays within the bounds (ADR-0043, point 2),
    /// and each header is one the flow may set (ADR-0042, point 1).
    pub fn check(&self) -> Result<(), String> {
        if self.headers.len() > MAX_HEADERS {
            return Err(format!("{} headers on one emit, at most {MAX_HEADERS}", self.headers.len()));
        }
        let mut size = self.key.as_ref().map_or(0, String::len);
        for (name, value) in &self.headers {
            check_header(name, value)?;
            size += name.len() + value.len();
        }
        if let Some(key) = &self.key {
            if key.contains(['\r', '\n', '\0']) {
                return Err("a key holds no line break".into());
            }
        }
        if size > MAX_BYTES {
            return Err(format!("the key and the headers of one emit are {size} bytes, at most {MAX_BYTES}"));
        }
        Ok(())
    }

    /// The bus's and the runtime's headers left out: the message's own, by
    /// name.
    pub fn own_headers(headers: impl IntoIterator<Item = (String, String)>) -> Vec<(String, String)> {
        let mut own: Vec<(String, String)> = Vec::new();
        for (name, value) in headers {
            if reserved(&name) {
                continue;
            }
            // a header sent twice is joined with ", ", as `request.headers` is
            match own.iter_mut().find(|(n, _)| *n == name) {
                Some((_, seen)) => {
                    seen.push_str(", ");
                    seen.push_str(&value);
                }
                None => own.push((name, value)),
            }
        }
        // the bus keeps no order between names: sorted, a message reads the
        // same at every run of it (ADR-0001)
        own.sort_by(|a, b| a.0.cmp(&b.0));
        own
    }

    /// The envelope as a flow reads it in `envelope` (ADR-0042, point 3),
    /// with the subject the message came on.
    pub fn to_value(&self, subject: &str) -> serde_json::Value {
        let headers: serde_json::Map<String, serde_json::Value> = self
            .headers
            .iter()
            .map(|(n, v)| (n.clone(), serde_json::Value::String(v.clone())))
            .collect();
        serde_json::json!({
            "subject": subject,
            "key": self.key,
            "headers": headers,
            "time": self.time,
            "id": self.id,
        })
    }

    /// What a dead letter keeps of it, and a shown run lists: the parts set,
    /// none of the others. Null when nothing is set.
    pub fn to_kept(&self) -> serde_json::Value {
        if self.is_empty() {
            return serde_json::Value::Null;
        }
        let mut kept = serde_json::Map::new();
        if let Some(key) = &self.key {
            kept.insert("key".into(), key.clone().into());
        }
        if !self.headers.is_empty() {
            kept.insert(
                "headers".into(),
                serde_json::Value::Object(
                    self.headers.iter().map(|(n, v)| (n.clone(), serde_json::Value::String(v.clone()))).collect(),
                ),
            );
        }
        if let Some(time) = self.time {
            kept.insert("time".into(), time.into());
        }
        if let Some(id) = &self.id {
            kept.insert("id".into(), id.clone().into());
        }
        serde_json::Value::Object(kept)
    }

    /// The envelope a dead letter kept ([`Envelope::to_kept`]).
    pub fn from_kept(kept: &serde_json::Value) -> Envelope {
        Envelope {
            key: kept["key"].as_str().map(str::to_string),
            headers: kept["headers"]
                .as_object()
                .map(|o| o.iter().filter_map(|(n, v)| Some((n.clone(), v.as_str()?.to_string()))).collect())
                .unwrap_or_default(),
            time: kept["time"].as_i64(),
            id: kept["id"].as_str().map(str::to_string),
        }
    }
}

/// A name the bus or the runtime own, whatever its case: `Nats-…`, `Vejas-…`,
/// `traceparent`, `tracestate` (ADR-0042, point 1).
pub fn reserved(name: &str) -> bool {
    let starts = |prefix: &str| name.len() >= prefix.len() && name[..prefix.len()].eq_ignore_ascii_case(prefix);
    starts("nats-") || starts("vejas-") || name.eq_ignore_ascii_case("traceparent") || name.eq_ignore_ascii_case("tracestate")
}

/// A header a flow may set: a name that is an HTTP token, not reserved, at
/// most [`MAX_NAME`] bytes, and a value with no line break.
pub fn check_header(name: &str, value: &str) -> Result<(), String> {
    if name.is_empty() || !name.bytes().all(token_byte) {
        return Err(format!("{name:?} is not a header name: letters, digits and !#$%&'*+-.^_`|~ only"));
    }
    if name.len() > MAX_NAME {
        return Err(format!("a header name is at most {MAX_NAME} bytes, {name:?} is {}", name.len()));
    }
    if reserved(name) {
        return Err(format!("{name:?} is the bus's or the runtime's: an emit cannot set it"));
    }
    if value.contains(['\r', '\n', '\0']) {
        return Err(format!("the value of header {name:?} holds a line break"));
    }
    Ok(())
}

/// A byte of an HTTP token (RFC 9110, 5.6.2).
fn token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// Milliseconds since 1970-01-01 UTC of an RFC 3339 time with its offset:
/// `2026-11-27T10:15:00.123Z`, `2026-11-27T11:15:00+01:00`. A fraction past
/// the millisecond is cut.
pub fn rfc3339_millis(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    let num = |from: usize, len: usize| -> Option<i64> {
        let digits = b.get(from..from + len)?;
        digits.iter().all(u8::is_ascii_digit).then(|| digits.iter().fold(0i64, |n, d| n * 10 + i64::from(d - b'0')))
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (year, month, day) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    let (hour, minute, second) = (num(11, 2)?, num(14, 2)?, num(17, 2)?);
    if !(1..=12).contains(&month) || day < 1 || day > days_in(year, month) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut at = 19;
    let mut millis = 0i64;
    if b[at] == b'.' {
        at += 1;
        let start = at;
        while at < b.len() && b[at].is_ascii_digit() {
            if at - start < 3 {
                millis = millis * 10 + i64::from(b[at] - b'0');
            }
            at += 1;
        }
        let digits = at - start;
        if digits == 0 {
            return None;
        }
        for _ in digits..3 {
            millis *= 10;
        }
    }
    let offset_min = match b.get(at)? {
        b'Z' | b'z' if at + 1 == b.len() => 0,
        sign @ (b'+' | b'-') if at + 6 == b.len() && b[at + 3] == b':' => {
            let (h, m) = (num(at + 1, 2)?, num(at + 4, 2)?);
            if h > 23 || m > 59 {
                return None;
            }
            let off = h * 60 + m;
            if *sign == b'-' {
                -off
            } else {
                off
            }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second.min(59) - offset_min * 60;
    Some(secs * 1000 + millis)
}

fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days from 1970-01-01 to a date of the proleptic Gregorian calendar.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_rfc3339_time_reads_as_milliseconds() {
        assert_eq!(rfc3339_millis("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(rfc3339_millis("2026-11-27T10:15:00.123Z"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2026-11-27T11:15:00.123+01:00"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2026-11-27T05:15:00.1-05:00"), Some(1_795_774_500_100));
        assert_eq!(rfc3339_millis("2026-11-27T10:15:00.123456789Z"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2024-02-29T00:00:00Z"), Some(1_709_164_800_000));
        assert_eq!(rfc3339_millis("1969-12-31T23:59:59Z"), Some(-1000));
        for bad in ["2026-11-27T10:15:00", "2026-11-27", "2026-13-01T00:00:00Z", "2025-02-29T00:00:00Z",
                    "2026-11-27T10:15:00.Z", "2026-11-27T10:15:00+0100", "2026-11-27T10:15:00Zjunk", "x"] {
            assert_eq!(rfc3339_millis(bad), None, "{bad}");
        }
    }

    #[test]
    fn reserved_names_are_refused_whatever_their_case() {
        for name in ["Nats-Msg-Id", "nats-expected-stream", "VEJAS-KEY", "Vejas-Time", "traceparent", "TraceState"] {
            assert!(reserved(name), "{name}");
            assert!(check_header(name, "x").is_err(), "{name}");
        }
        for name in ["eventType", "x-correlation-id", "Content-Type", "natsy"] {
            assert!(check_header(name, "x").is_ok(), "{name}");
        }
        assert!(check_header("a b", "x").is_err());
        assert!(check_header("a:b", "x").is_err());
        assert!(check_header("", "x").is_err());
        assert!(check_header("ok", "two\r\nlines").is_err());
        assert!(check_header(&"n".repeat(MAX_NAME + 1), "x").is_err());
    }

    #[test]
    fn the_bounds_hold() {
        let many = Envelope { headers: (0..=MAX_HEADERS).map(|i| (format!("h{i}"), "v".into())).collect(), ..Envelope::default() };
        assert!(many.check().unwrap_err().contains("65 headers"));
        let big = Envelope { key: Some("k".repeat(MAX_BYTES)), headers: vec![("h".into(), "v".into())], ..Envelope::default() };
        assert!(big.check().unwrap_err().contains("at most 16384"));
        let fine = Envelope { key: Some("k".into()), headers: vec![("h".into(), "v".into())], time: Some(1), id: None };
        assert!(fine.check().is_ok());
        assert!(Envelope { key: Some("a\nb".into()), ..Envelope::default() }.check().is_err());
    }

    #[test]
    fn what_a_sink_does_not_carry_is_named() {
        let e = Envelope { key: Some("k".into()), headers: vec![("h".into(), "v".into())], time: Some(1), id: Some("i".into()) };
        assert_eq!(e.not_carried(Carries::NOTHING), vec!["key", "headers", "time"]);
        assert_eq!(e.not_carried(Carries { headers: true, ..Carries::NOTHING }), vec!["key", "time"]);
        assert!(e.not_carried(Carries::ALL).is_empty());
        // the id is the runtime's: no sink is said to drop it
        assert!(Envelope { id: Some("i".into()), ..Envelope::default() }.not_carried(Carries::NOTHING).is_empty());
    }

    #[test]
    fn own_headers_leave_the_bus_and_the_runtime_out_and_join_a_repeat() {
        let own = Envelope::own_headers(vec![
            ("traceparent".into(), "00-x".into()),
            ("Nats-Msg-Id".into(), "1".into()),
            ("Vejas-Key".into(), "k".into()),
            ("eventType".into(), "a".into()),
            ("eventType".into(), "b".into()),
        ]);
        assert_eq!(own, vec![("eventType".to_string(), "a, b".to_string())]);
    }

    #[test]
    fn a_kept_envelope_comes_back_the_same() {
        let e = Envelope { key: Some("k".into()), headers: vec![("h".into(), "v".into())], time: Some(7), id: Some("s:1:0:u".into()) };
        assert_eq!(Envelope::from_kept(&e.to_kept()), e);
        assert_eq!(Envelope::default().to_kept(), serde_json::Value::Null);
    }
}
