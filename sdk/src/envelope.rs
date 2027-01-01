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
/// The header that marks a message's headers as a source's own (http-in's
/// request headers): a flow reads them, no sink sends them on ([`Envelope::implicit`]).
pub const IMPLICIT: &str = "Vejas-Implicit";
/// The header that says, beside [`TIME`], that the time was read from a
/// field of the payload ([`Envelope::time_from_field`]), where kafka-in's
/// `TIME_FIELD` names it (ADR-0044, point 4). Without it, the time is the
/// one the source's protocol gave.
pub const TIME_SOURCE: &str = "Vejas-Time-Source";
/// The value of [`TIME_SOURCE`] for a time read from the payload.
pub const TIME_FROM_FIELD: &str = "field";

/// A message's time as its headers give it: the value of [`TIME`] read as
/// milliseconds since 1970-01-01 UTC, and whether [`TIME_SOURCE`] says a
/// field of the payload gave it. A value that is not an integer in decimal
/// is no time, and without a time the source means nothing. Both values
/// are trimmed, and the source's case does not matter. A message's
/// [`Envelope::time`] and [`Envelope::time_from_field`] are read so, and a
/// detect unit reads them so for its engine (ADR-0044, point 4).
pub fn time_of(time: Option<&str>, source: Option<&str>) -> (Option<i64>, bool) {
    let time = time.and_then(|t| t.trim().parse().ok());
    let from_field = time.is_some() && source.is_some_and(|s| s.trim().eq_ignore_ascii_case(TIME_FROM_FIELD));
    (time, from_field)
}

/// The header a dead letter's replay carries: the id the message had at its
/// first delivery, empty when it had none. Read before [`MSG_ID`], which on a
/// replay names the letter (ADR-0015).
pub const ORIGINAL_ID: &str = "Vejas-Id";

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
    /// The headers are the source's own, not a flow's: http-in puts its
    /// request's on the bus so that a flow can read them in
    /// `envelope.headers`, and no sink sends them on unless a flow sets them
    /// on an emit (ADR-0042). A relay from http-in to a sink sends what it
    /// sent before headers went on the bus.
    pub implicit: bool,
    /// The time was read from a field of the payload, not given by the
    /// source's protocol: written as [`TIME_SOURCE`] beside [`TIME`]
    /// (ADR-0044, point 4). A source sets it, never a flow: an emit's
    /// options have no place for it, and [`TIME_SOURCE`] is a name an emit
    /// cannot set. Without a time it means nothing.
    pub time_from_field: bool,
    /// Each value of the names that came more than once, in the order they
    /// came, where [`Envelope::headers`] joins them: what a dead letter keeps
    /// so that its replay sends each. Empty for almost every message.
    pub repeats: Vec<(String, String)>,
}

/// Which parts of an envelope a sink has a place for (ADR-0043, point 3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Carries {
    pub key: bool,
    pub headers: bool,
    pub time: bool,
    /// The emit's id: the runtime's, so no flow is refused for a sink that
    /// does not send it.
    pub id: bool,
}

impl Carries {
    /// A sink that sends the body alone.
    pub const NOTHING: Carries = Carries { key: false, headers: false, time: false, id: false };
    pub const ALL: Carries = Carries { key: true, headers: true, time: true, id: true };

    /// What a sink's manifest says it sends in `OPTIONS` (ADR-0043, point 3):
    /// `"body"` for the body alone, knowingly, or the parts it sends beside
    /// it, `"key,headers"`, each one its driver has a place for (`can`).
    /// None when the manifest says nothing: the driver's default goes.
    pub fn declared(options: Option<&str>, can: Carries) -> Result<Option<Sends>, String> {
        let Some(options) = options else { return Ok(None) };
        if options.trim().eq_ignore_ascii_case("body") {
            return Ok(Some(Sends::Body));
        }
        let mut parts = Carries::NOTHING;
        for part in options.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (named, has) = match part.to_ascii_lowercase().as_str() {
                "key" => (&mut parts.key, can.key),
                "headers" => (&mut parts.headers, can.headers),
                "time" => (&mut parts.time, can.time),
                "id" => (&mut parts.id, can.id),
                _ => {
                    return Err(format!(
                        "OPTIONS is \"body\" or the parts the sink sends beside it, among key, headers, time and id, not {part:?}"
                    ))
                }
            };
            if !has {
                return Err(format!("OPTIONS names {part}, which this driver has no place for"));
            }
            *named = true;
        }
        Ok(Some(Sends::Parts(parts)))
    }
}

/// What a sink sends beside a message's body, as its manifest declares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sends {
    /// The body alone, knowingly (`OPTIONS = "body"`): nothing is named on
    /// its hops, and no flow is refused for it.
    Body,
    /// These parts: a part a flow sets that is not among them is refused at
    /// load, or named on the hop when the subject is computed.
    Parts(Carries),
    /// These parts, and the rest is left out knowingly: `OPTIONS = "body"` of
    /// a sink whose manifest names elsewhere the parts that it sends.
    Only(Carries),
}

impl Sends {
    /// What is sent of what a message came with, and the parts that a flow set
    /// and that are left out while the manifest says nothing of it.
    pub(crate) fn of(self, kept: &Envelope) -> (Envelope, Vec<&'static str>) {
        match self {
            Sends::Body => (Envelope::default(), Vec::new()),
            Sends::Parts(parts) => (kept.sent_by(parts), kept.not_carried(parts)),
            Sends::Only(parts) => (kept.sent_by(parts), Vec::new()),
        }
    }
}

impl Envelope {
    /// Nothing set: no key, no header, no time, no id.
    pub fn is_empty(&self) -> bool {
        self.key.is_none() && self.headers.is_empty() && self.time.is_none() && self.id.is_none()
    }

    /// What a sink that carries `carries` sends of it: those parts, and of
    /// the headers only those a flow set ([`Envelope::implicit`]).
    pub fn sent_by(&self, carries: Carries) -> Envelope {
        Envelope {
            key: self.key.clone().filter(|_| carries.key),
            headers: if carries.headers && !self.implicit { self.headers.clone() } else { Vec::new() },
            time: self.time.filter(|_| carries.time),
            id: self.id.clone().filter(|_| carries.id),
            implicit: false,
            time_from_field: self.time_from_field && carries.time && self.time.is_some(),
            repeats: Vec::new(),
        }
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
    /// Headers a source let in ([`Envelope::implicit`]) are no flow's: no
    /// sink sends them, and none is said to drop them.
    pub fn not_carried(&self, carries: Carries) -> Vec<&'static str> {
        let mut parts = Vec::new();
        if self.key.is_some() && !carries.key {
            parts.push("key");
        }
        if !self.headers.is_empty() && !self.implicit && !carries.headers {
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
        if let Some(why) = self.key.as_deref().and_then(uncarried) {
            return Err(format!("a key with {why} cannot be carried"));
        }
        if size > MAX_BYTES {
            return Err(format!("the key and the headers of one emit are {size} bytes, at most {MAX_BYTES}"));
        }
        Ok(())
    }

    /// The bus's and the runtime's headers left out: the message's own, by
    /// name, sorted, a repeat joined with ", " as `request.headers` is. The
    /// bus keeps no order between names: sorted, a message reads the same at
    /// every run of it (ADR-0001). One sort, then one pass: no name is
    /// looked for among those kept.
    pub fn own_headers(headers: impl IntoIterator<Item = (String, String)>) -> Vec<(String, String)> {
        let mut all: Vec<(String, String)> = headers.into_iter().filter(|(name, _)| !reserved(name)).collect();
        // stable: the values of a repeated name keep the order they came in
        all.sort_by(|a, b| a.0.cmp(&b.0));
        let mut own: Vec<(String, String)> = Vec::with_capacity(all.len());
        for (name, value) in all {
            match own.last_mut() {
                Some((last, seen)) if *last == name => {
                    seen.push_str(", ");
                    seen.push_str(&value);
                }
                _ => own.push((name, value)),
            }
        }
        own
    }

    /// The same, bounded as an emit is (ADR-0043, point 2): what a message
    /// from outside Vejas came with, read at the bus. A name that is no
    /// header name a flow could set, or longer than [`MAX_NAME`], and a
    /// value that cannot be carried ([`uncarried`]), are left out; of the rest, the
    /// first [`MAX_HEADERS`] by name, within [`MAX_BYTES`] with the key.
    /// What is left out is counted in the second value. At most
    /// [`MAX_SCANNED`] values are read at all.
    pub fn own_headers_bounded(
        headers: impl IntoIterator<Item = (String, String)>,
        key_len: usize,
    ) -> (Vec<(String, String)>, usize) {
        let mut left_out = 0;
        let mut scanned = 0;
        let fit: Vec<(String, String)> = headers
            .into_iter()
            .filter(|(name, value)| {
                scanned += 1;
                let fits = scanned <= MAX_SCANNED
                    && (reserved(name)
                        || name.len() <= MAX_NAME
                            && !name.is_empty()
                            && name.bytes().all(token_byte)
                            && uncarried(value).is_none());
                left_out += usize::from(!fits);
                fits
            })
            .collect();
        let mut own = Envelope::own_headers(fit);
        let mut size = key_len;
        let mut kept = 0;
        for (name, value) in &own {
            if kept == MAX_HEADERS || size + name.len() + value.len() > MAX_BYTES {
                break;
            }
            size += name.len() + value.len();
            kept += 1;
        }
        left_out += own.len() - kept;
        own.truncate(kept);
        (own, left_out)
    }

    /// The envelope as a flow reads it in `envelope` (ADR-0042, point 3),
    /// with the subject the message came on.
    pub fn to_value(&self, subject: &str) -> serde_json::Value {
        let headers: serde_json::Map<String, serde_json::Value> = self
            .headers
            .iter()
            // an empty repeat leaves the separator's space at the end of the
            // joined value, which no emit could set ([`uncarried`])
            .map(|(n, v)| (n.clone(), serde_json::Value::String(v.trim_end().to_string())))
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
    /// none of the others. Null when nothing is set. A header name set twice,
    /// as a Kafka record may carry it, keeps its values joined with ", " in
    /// the order they came, as [`Envelope::own_headers`] reads them.
    pub fn to_kept(&self) -> serde_json::Value {
        if self.is_empty() {
            return serde_json::Value::Null;
        }
        let mut kept = serde_json::Map::new();
        if let Some(key) = &self.key {
            kept.insert("key".into(), key.clone().into());
        }
        if !self.headers.is_empty() {
            let mut headers = serde_json::Map::new();
            for (name, value) in &self.headers {
                match headers.get_mut(name) {
                    Some(serde_json::Value::String(seen)) => {
                        seen.push_str(", ");
                        seen.push_str(value);
                    }
                    _ => {
                        headers.insert(name.clone(), serde_json::Value::String(value.clone()));
                    }
                }
            }
            kept.insert("headers".into(), serde_json::Value::Object(headers));
        }
        if !self.repeats.is_empty() {
            kept.insert("repeats".into(), serde_json::json!(self.repeats));
        }
        if let Some(time) = self.time {
            kept.insert("time".into(), time.into());
            if self.time_from_field {
                kept.insert("time_source".into(), TIME_FROM_FIELD.into());
            }
        }
        if let Some(id) = &self.id {
            kept.insert("id".into(), id.clone().into());
        }
        if self.implicit && !self.headers.is_empty() {
            kept.insert("implicit".into(), true.into());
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
            implicit: kept["implicit"].as_bool().unwrap_or(false),
            time_from_field: kept["time"].is_i64() && kept["time_source"].as_str() == Some(TIME_FROM_FIELD),
            repeats: serde_json::from_value(kept["repeats"].clone()).unwrap_or_default(),
        }
    }

    /// The headers one value at a time, as a replay sends them: the values of
    /// [`Envelope::repeats`] in place of the joined one.
    pub fn each_header(&self) -> Vec<(String, String)> {
        let mut each = Vec::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let before = each.len();
            each.extend(self.repeats.iter().filter(|(n, _)| n == name).cloned());
            if each.len() == before {
                each.push((name.clone(), value.clone()));
            }
        }
        each
    }
}

/// At most this many header values of a message are read at all: past
/// them, a message from outside costs no more to read.
pub const MAX_SCANNED: usize = 1024;

/// A name the bus or the runtime own, whatever its case: `Nats-…`, `Vejas-…`,
/// `traceparent`, `tracestate` (ADR-0042, point 1).
pub fn reserved(name: &str) -> bool {
    // bytes: a name cut inside a character is no prefix, and no panic
    let starts = |prefix: &str| name.as_bytes().get(..prefix.len()).is_some_and(|start| start.eq_ignore_ascii_case(prefix.as_bytes()));
    starts("nats-") || starts("vejas-") || name.eq_ignore_ascii_case("traceparent") || name.eq_ignore_ascii_case("tracestate")
}

/// Why a key or a header's value cannot go on a message's headers as it is,
/// in the words of a hop; None when it can. A line break or a NUL would cut
/// the header, and whoever reads the bus trims the white space at both ends
/// of a value.
pub fn uncarried(text: &str) -> Option<&'static str> {
    if text.contains(['\r', '\n', '\0']) {
        Some("a line break")
    } else {
        (text.trim() != text).then_some("a space at one of its ends")
    }
}

/// A header a flow may set: a name that is an HTTP token, not reserved, at
/// most [`MAX_NAME`] bytes, and a value the bus carries ([`uncarried`]).
pub fn check_header(name: &str, value: &str) -> Result<(), String> {
    // the name as a message shows it: a sender's name may take megabytes
    let shown = || quoted(name, SHOWN_MAX);
    if name.is_empty() || !name.bytes().all(token_byte) {
        return Err(format!("{} is not a header name: letters, digits and !#$%&'*+-.^_`|~ only", shown()));
    }
    if name.len() > MAX_NAME {
        return Err(format!("a header name is at most {MAX_NAME} bytes, {} is {}", shown(), name.len()));
    }
    if reserved(name) {
        return Err(format!("{} is the bus's or the runtime's: an emit cannot set it", shown()));
    }
    if let Some(why) = uncarried(value) {
        return Err(format!("the value of header {} has {why}: it cannot be carried", shown()));
    }
    Ok(())
}

/// How much of a name a message shows, once escaped: [`quoted`].
pub const SHOWN_MAX: usize = 64;

/// `text` quoted and escaped as `{:?}` writes it, cut once the escaped text
/// would pass `max` bytes, the cut saying how long the text is. A name a
/// sender chose may take megabytes, and a control byte takes six once
/// escaped: a message, a hop or a log line that quotes one keeps to this.
pub fn quoted(text: &str, max: usize) -> String {
    let mut out = String::with_capacity(max.min(text.len().saturating_mul(6)) + 2);
    out.push('"');
    for c in text.chars() {
        let escaped = c.escape_debug();
        if out.len() - 1 + escaped.len() > max {
            out.push_str(&format!("…\" ({} bytes)", text.len()));
            return out;
        }
        out.extend(escaped);
    }
    out.push('"');
    out
}

/// A byte of an HTTP token (RFC 9110, 5.6.2).
fn token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// Milliseconds since 1970-01-01 UTC of an RFC 3339 time with its offset:
/// `2026-11-27T10:15:00.123Z`, `2026-11-27T11:15:00+01:00`. A fraction past
/// the millisecond is cut.
pub fn rfc3339_millis(text: &str) -> Option<i64> {
    let (secs, nanos) = rfc3339_parts(text)?;
    Some(secs * 1000 + i64::from(nanos / 1_000_000))
}

/// Milliseconds since 1970 as RFC 3339 writes them in UTC, for the years 0 to
/// 9999: `2026-11-27T10:15:00.123Z`.
pub fn rfc3339_of_millis(millis: i64) -> String {
    let (days, of_day) = (millis.div_euclid(86_400_000), millis.rem_euclid(86_400_000));
    // the year of the day, by the inverse of `days_from_civil`
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (hour, minute, second) = (of_day / 3_600_000, of_day / 60_000 % 60, of_day / 1000 % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{:03}Z", of_day % 1000)
}

/// The same in nanoseconds: a fraction past the nanosecond is cut, and a
/// time an i64 cannot hold in nanoseconds, before 1677 or after 2262, is
/// None.
pub fn rfc3339_nanos(text: &str) -> Option<i64> {
    let (secs, nanos) = rfc3339_parts(text)?;
    secs.checked_mul(1_000_000_000)?.checked_add(i64::from(nanos))
}

/// The seconds since 1970-01-01 UTC of an RFC 3339 time, and the
/// nanoseconds of its fraction.
fn rfc3339_parts(text: &str) -> Option<(i64, u32)> {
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
    let mut nanos = 0u32;
    if b[at] == b'.' {
        at += 1;
        let start = at;
        while at < b.len() && b[at].is_ascii_digit() {
            if at - start < 9 {
                nanos = nanos * 10 + u32::from(b[at] - b'0');
            }
            at += 1;
        }
        let digits = at - start;
        if digits == 0 {
            return None;
        }
        for _ in digits..9 {
            nanos *= 10;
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
    Some((secs, nanos))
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
    fn what_a_sink_leaves_out_is_said_unless_its_manifest_says_it() {
        let kept = Envelope { key: Some("k".into()), time: Some(5), ..Envelope::default() };
        let key = Carries { key: true, ..Carries::NOTHING };
        let sent = Envelope { time: None, ..kept.clone() };
        assert_eq!(Sends::Parts(key).of(&kept), (sent.clone(), vec!["time"]));
        assert_eq!(Sends::Only(key).of(&kept), (sent, vec![]));
        assert_eq!(Sends::Body.of(&kept), (Envelope::default(), vec![]));
    }

    #[test]
    fn a_name_is_quoted_cut_once_escaped() {
        assert_eq!(quoted("abc", SHOWN_MAX), "\"abc\"");
        assert_eq!(quoted("a\"b", SHOWN_MAX), "\"a\\\"b\"");
        let long = "a".repeat(100);
        assert_eq!(quoted(&long, SHOWN_MAX), format!("\"{}…\" (100 bytes)", "a".repeat(64)));
        // five bytes a control byte, escaped: twelve of them fit in 64
        let controls = "\u{1}".repeat(1000);
        assert_eq!(quoted(&controls, SHOWN_MAX), format!("\"{}…\" (1000 bytes)", "\\u{1}".repeat(12)));
        // a character is never split
        let wide = "é".repeat(40);
        let shown = quoted(&wide, SHOWN_MAX);
        assert!(shown.starts_with(&format!("\"{}…", "é".repeat(32))), "{shown}");
        assert_eq!(quoted("", SHOWN_MAX), "\"\"");
    }

    #[test]
    fn milliseconds_are_written_as_they_read() {
        for text in ["1970-01-01T00:00:00.000Z", "1969-12-31T23:59:59.999Z", "2000-02-29T12:34:56.007Z", "2027-01-01T00:39:12.123Z"] {
            assert_eq!(rfc3339_of_millis(rfc3339_millis(text).unwrap()), text);
        }
        for day in (-719_000..2_900_000).step_by(1009) {
            let millis = day * 86_400_000 + 1;
            assert_eq!(rfc3339_millis(&rfc3339_of_millis(millis)), Some(millis), "{day}");
        }
    }

    #[test]
    fn an_rfc3339_time_reads_as_milliseconds() {
        assert_eq!(rfc3339_millis("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(rfc3339_millis("2026-11-27T10:15:00.123Z"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2026-11-27T11:15:00.123+01:00"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2026-11-27T05:15:00.1-05:00"), Some(1_795_774_500_100));
        assert_eq!(rfc3339_millis("2026-11-27T10:15:00.123456789Z"), Some(1_795_774_500_123));
        assert_eq!(rfc3339_millis("2024-02-29T00:00:00Z"), Some(1_709_164_800_000));
        assert_eq!(rfc3339_millis("1969-12-31T23:59:59Z"), Some(-1000));
        assert_eq!(rfc3339_millis("1969-12-31T23:59:59.0005Z"), Some(-1000));
        assert_eq!(rfc3339_millis("9999-12-31T23:59:59Z"), Some(253_402_300_799_000));
        for bad in ["2026-11-27T10:15:00", "2026-11-27", "2026-13-01T00:00:00Z", "2025-02-29T00:00:00Z",
                    "2026-11-27T10:15:00.Z", "2026-11-27T10:15:00+0100", "2026-11-27T10:15:00Zjunk", "x"] {
            assert_eq!(rfc3339_millis(bad), None, "{bad}");
            assert_eq!(rfc3339_nanos(bad), None, "{bad}");
        }
    }

    #[test]
    fn an_rfc3339_time_reads_as_nanoseconds() {
        // as nats-server writes a stream's `created`
        assert_eq!(rfc3339_nanos("2026-12-10T02:51:48.037928507Z"), Some(1_796_871_108_037_928_507));
        assert_eq!(rfc3339_nanos("2026-12-10T03:51:48.037928507+01:00"), Some(1_796_871_108_037_928_507));
        assert_eq!(rfc3339_nanos("2026-12-10T02:51:48.0379285079Z"), Some(1_796_871_108_037_928_507));
        assert_eq!(rfc3339_nanos("2026-12-10T02:51:48.5Z"), Some(1_796_871_108_500_000_000));
        assert_eq!(rfc3339_nanos("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(rfc3339_nanos("9999-12-31T23:59:59Z"), None, "past what an i64 holds");
    }

    #[test]
    fn a_time_is_read_from_its_two_headers() {
        assert_eq!(time_of(None, None), (None, false));
        assert_eq!(time_of(Some("1795774500123"), None), (Some(1_795_774_500_123), false));
        assert_eq!(time_of(Some(" 1795774500123 "), Some(" Field ")), (Some(1_795_774_500_123), true));
        assert_eq!(time_of(Some("-1"), None), (Some(-1), false));
        assert_eq!(time_of(Some("1795774500123"), Some("payload")), (Some(1_795_774_500_123), false));
        // the source alone is no time
        assert_eq!(time_of(None, Some("field")), (None, false));
        for bad in ["", "yesterday", "1.5e12", "1795774500123ms", "2026-11-27T10:15:00Z", "99999999999999999999"] {
            assert_eq!(time_of(Some(bad), Some("field")), (None, false), "{bad}");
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
        // a name of megabytes is quoted cut, escapes and all
        for name in ["\u{1}".repeat(30 << 20), "n".repeat(30 << 20), "a b".repeat(1 << 20)] {
            let e = check_header(&name, "x").unwrap_err();
            assert!(e.len() < 200, "{} bytes: {}", e.len(), &e[..200]);
            assert!(e.contains(&format!("({} bytes)", name.len())), "{e}");
        }
    }

    #[test]
    fn the_bounds_hold() {
        let many = Envelope { headers: (0..=MAX_HEADERS).map(|i| (format!("h{i}"), "v".into())).collect(), ..Envelope::default() };
        assert!(many.check().unwrap_err().contains("65 headers"));
        let big = Envelope { key: Some("k".repeat(MAX_BYTES)), headers: vec![("h".into(), "v".into())], ..Envelope::default() };
        assert!(big.check().unwrap_err().contains("at most 16384"));
        let fine = Envelope { key: Some("k".into()), headers: vec![("h".into(), "v".into())], time: Some(1), ..Envelope::default() };
        assert!(fine.check().is_ok());
        assert!(Envelope { key: Some("a\nb".into()), ..Envelope::default() }.check().is_err());
    }

    #[test]
    fn what_a_key_or_a_header_value_can_carry() {
        let end = Some("a space at one of its ends");
        for (text, why) in [
            ("", None),
            ("0012", None),
            ("00 12", None),
            ("00\t12", None),
            ("00\u{a0}12", None),
            (" ", end),
            (" 0012", end),
            ("0012 ", end),
            ("\t0012", end),
            ("0012\t", end),
            ("0012\u{a0}", end),
            ("\u{2003}0012", end),
            ("00\n12", Some("a line break")),
            ("0012\r", Some("a line break")),
            ("00\u{0}12", Some("a line break")),
        ] {
            assert_eq!(uncarried(text), why, "{text:?}");
            let key = Envelope { key: Some(text.into()), ..Envelope::default() };
            assert_eq!(key.check().is_ok(), why.is_none(), "{text:?}");
            assert_eq!(check_header("h", text).is_ok(), why.is_none(), "{text:?}");
            let (own, left_out) = Envelope::own_headers_bounded([("h".to_string(), text.to_string())], 0);
            assert_eq!((own.len(), left_out), if why.is_none() { (1, 0) } else { (0, 1) }, "{text:?}");
        }
    }

    #[test]
    fn what_a_sink_does_not_carry_is_named() {
        let e = Envelope { key: Some("k".into()), headers: vec![("h".into(), "v".into())], time: Some(1), id: Some("i".into()), ..Envelope::default() };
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
    fn a_name_cut_inside_a_character_is_no_prefix() {
        // byte 5 of "natsé" and byte 6 of "vejasé" fall inside the é
        for name in ["natsé", "vejasé", "é", "trace\u{e9}parent"] {
            assert!(!reserved(name), "{name}");
        }
        assert!(reserved("NATS-é"));
    }

    #[test]
    fn what_a_message_came_with_is_bounded_as_an_emit_is() {
        // a name no flow could set, or too long, and a value with a NUL stay out
        let (own, left_out) = Envelope::own_headers_bounded(
            vec![
                ("bad name".to_string(), "v".to_string()),
                ("n".repeat(MAX_NAME + 1), "v".into()),
                ("nul".into(), "a\0b".into()),
                ("Nats-Msg-Id".into(), "1".into()),
                ("ok".into(), "v".into()),
            ],
            0,
        );
        assert_eq!((own, left_out), (vec![("ok".to_string(), "v".to_string())], 3));
        // the first MAX_HEADERS by name
        let many: Vec<(String, String)> = (0..MAX_HEADERS + 10).map(|i| (format!("h{i:03}"), "v".into())).collect();
        let (own, left_out) = Envelope::own_headers_bounded(many, 0);
        assert_eq!((own.len(), left_out), (MAX_HEADERS, 10));
        assert_eq!(own[0].0, "h000");
        // within MAX_BYTES with the key
        let big = vec![("a".to_string(), "x".repeat(MAX_BYTES / 2)), ("b".into(), "y".repeat(MAX_BYTES / 2))];
        let (own, left_out) = Envelope::own_headers_bounded(big, 10);
        assert_eq!((own.len(), left_out), (1, 1));
        // past MAX_SCANNED values, none is read
        let flood: Vec<(String, String)> = (0..MAX_SCANNED + 5).map(|i| (format!("f{i}"), "v".into())).collect();
        let (own, left_out) = Envelope::own_headers_bounded(flood, 0);
        assert_eq!((own.len(), left_out), (MAX_HEADERS, MAX_SCANNED + 5 - MAX_HEADERS));
    }

    #[test]
    fn a_repeated_header_is_joined_in_the_order_it_came() {
        let own = Envelope::own_headers(vec![
            ("b".to_string(), "1".to_string()),
            ("a".into(), "x".into()),
            ("b".into(), "2".into()),
            ("b".into(), "3".into()),
        ]);
        assert_eq!(own, vec![("a".to_string(), "x".to_string()), ("b".into(), "1, 2, 3".into())]);
        // joined with an empty one, what a flow reads can still be set on an emit
        let headers = Envelope::own_headers(vec![("a".to_string(), "x".to_string()), ("a".into(), String::new())]);
        let read = Envelope { headers, ..Envelope::default() }.to_value("vx.a")["headers"]["a"].clone();
        assert_eq!(read, "x,");
    }

    #[test]
    fn a_manifest_declares_what_its_sink_sends() {
        let can = Carries { key: true, headers: true, time: false, id: true };
        assert_eq!(Carries::declared(None, can), Ok(None));
        assert_eq!(Carries::declared(Some("body"), can), Ok(Some(Sends::Body)));
        assert_eq!(Carries::declared(Some(" Body "), can), Ok(Some(Sends::Body)));
        assert_eq!(
            Carries::declared(Some("key, headers"), can),
            Ok(Some(Sends::Parts(Carries { key: true, headers: true, ..Carries::NOTHING })))
        );
        assert!(Carries::declared(Some("key,time"), can).unwrap_err().contains("no place for"));
        assert!(Carries::declared(Some("key,partition"), can).unwrap_err().contains("\"partition\""));
    }

    #[test]
    fn a_sources_own_headers_are_read_and_never_sent_on() {
        let given = Envelope { headers: vec![("x-correlation-id".into(), "c-1".into())], implicit: true, ..Envelope::default() };
        assert!(given.sent_by(Carries::ALL).is_empty());
        assert!(given.not_carried(Carries::NOTHING).is_empty(), "nothing a flow set is dropped");
        let set = Envelope { implicit: false, ..given.clone() };
        assert_eq!(set.sent_by(Carries { headers: true, ..Carries::NOTHING }).headers, set.headers);
        assert_eq!(set.not_carried(Carries::NOTHING), vec!["headers"]);
        let e = Envelope { key: Some("k".into()), time: Some(1), id: Some("i".into()), ..set };
        let sent = e.sent_by(Carries { key: true, ..Carries::NOTHING });
        assert_eq!((sent.key.as_deref(), sent.headers.len(), sent.time, sent.id), (Some("k"), 0, None, None));
    }

    #[test]
    fn a_kept_envelope_comes_back_the_same() {
        let e = Envelope {
            repeats: vec![("h".into(), "a".into()), ("h".into(), "b".into())],
            key: Some("k".into()),
            headers: vec![("h".into(), "a, b".into())],
            time: Some(7),
            id: Some("s:1:0:u".into()),
            implicit: true,
            time_from_field: false,
        };
        assert_eq!(Envelope::from_kept(&e.to_kept()), e);
        // a shown run reads the header as the flow read it, joined
        assert_eq!(Envelope::from_kept(&e.to_kept()).to_value("vx.in")["headers"]["h"], "a, b");
        assert_eq!(Envelope::default().to_kept(), serde_json::Value::Null);
        // a time read from the payload says so, kept and back
        let field = Envelope { time_from_field: true, ..e.clone() };
        assert_eq!(field.to_kept()["time_source"], "field");
        assert_eq!(Envelope::from_kept(&field.to_kept()), field);
        assert!(e.to_kept().get("time_source").is_none());
        // with no time, the mark means nothing and is not kept
        let untimed = Envelope { time: None, time_from_field: true, ..e };
        assert!(untimed.to_kept().get("time_source").is_none());
        assert!(!Envelope::from_kept(&untimed.to_kept()).time_from_field);
    }

    #[test]
    fn a_repeated_header_is_kept_joined_in_the_order_it_came() {
        let e = Envelope {
            headers: vec![("b".into(), "1".into()), ("a".into(), "x".into()), ("b".into(), "2".into())],
            ..Envelope::default()
        };
        assert_eq!(e.to_kept()["headers"], serde_json::json!({"a": "x", "b": "1, 2"}));
        // read back as a message's own headers read: one name, its values joined
        let mut back = Envelope::from_kept(&e.to_kept()).headers;
        back.sort();
        assert_eq!(back, vec![("a".to_string(), "x".to_string()), ("b".into(), "1, 2".into())]);
    }

    #[test]
    fn the_time_source_follows_the_time_a_sink_sends() {
        let e = Envelope { time: Some(5), time_from_field: true, ..Envelope::default() };
        assert!(e.sent_by(Carries::ALL).time_from_field);
        let untimed = e.sent_by(Carries { key: true, ..Carries::NOTHING });
        assert_eq!((untimed.time, untimed.time_from_field), (None, false));
        // the name is the runtime's: no flow sets it, no source lets it in
        assert!(reserved(TIME_SOURCE));
        assert!(check_header(TIME_SOURCE, TIME_FROM_FIELD).unwrap_err().contains("the bus's or the runtime's"));
        let (own, left_out) = Envelope::own_headers_bounded(vec![(TIME_SOURCE.to_string(), TIME_FROM_FIELD.to_string())], 0);
        assert_eq!((own.len(), left_out), (0, 0));
    }
}
