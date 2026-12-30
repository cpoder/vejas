//! From a Kafka record to a bus message (ADR-0044, point 4).
//!
//! | Kafka record | Bus message |
//! |--------------|-------------|
//! | value | payload, byte for byte |
//! | a null value (a tombstone) | an empty payload with the header `Kafka-Tombstone: true`, which a flow reads in `envelope.headers` to tell a deleted key from an empty value; the hop says null. The header is the driver's: a producer's of that name stays in Kafka |
//! | key, UTF-8 text | key (`Vejas-Key`) |
//! | key, binary | not carried; the hop says so |
//! | a key with a line break, or with white space at an end ([`envelope::uncarried`]); a header value with one | not carried, or stays in Kafka; the hop says so |
//! | headers the bus takes | headers, in order, a repeated name kept |
//! | a header with a null value | a header with an empty value; the hop names it |
//! | a reserved name (`Nats-*`, `Vejas-*`), a binary value, a name that is not UTF-8 | stays in Kafka; the hop names it |
//! | `traceparent`, `tracestate` | the trace continues from them, sampled as the runtime samples (the producer's flag is not followed) |
//! | timestamp | `Vejas-Time` in ms, unless `TIME_FIELD` gives it (`Vejas-Time-Source: field`); none below 0 |
//! | topic, partition, offset | the id, `Nats-Msg-Id`, and the hop |

use std::fmt;

use bytes::Bytes;
use rskafka::chrono::DateTime;
use rskafka::client::partition::FetchedRecord;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use vejas_connector::envelope::{self, Envelope, MAX_BYTES, MAX_HEADERS, SHOWN_MAX};
use vejas_connector::trace;

/// The header a tombstone carries, for a flow to tell a deleted key from an
/// empty value.
pub(super) const TOMBSTONE: &str = "Kafka-Tombstone";

/// What stayed in Kafka is listed up to this many, then counted: a record
/// may carry thousands of headers, and the list goes to the hop, the events
/// and the trace record.
pub(super) const NOT_SENT_LISTED: usize = 16;

/// What a record becomes on the bus.
pub(super) struct Mapped {
    pub offset: i64,
    pub payload: Bytes,
    /// The value was null, a tombstone: the payload is empty.
    pub null: bool,
    pub envelope: Envelope,
    /// The trace the record's `traceparent` names.
    pub incoming: Option<trace::Context>,
    /// What stayed in Kafka, as the hop names it: `key (binary)`,
    /// `header x-sig (binary)`. 16 at most, then `and N more`; a name cut at
    /// 64 bytes once escaped.
    pub not_sent: Vec<String>,
    /// The headers sent empty for a null value, as the hop names them,
    /// within the same bounds: `header trace (null: sent empty)`.
    pub sent_empty: Vec<String>,
    /// Why the message has no time, or not the one `TIME_FIELD` names.
    pub time_note: Option<String>,
    /// The record's bytes as fetched: its key, value and headers.
    pub size: usize,
}

/// How one unit maps the records of one partition.
pub(super) struct Mapping<'a> {
    pub unit: &'a str,
    pub place: &'a str,
    pub topic: &'a str,
    pub partition: i32,
    pub time_field: Option<&'a str>,
}

impl Mapping<'_> {
    pub fn map(&self, record: FetchedRecord) -> Mapped {
        let id = self.id(&record);
        let FetchedRecord { offset, key, value, headers, timestamp_millis } = record;
        let size = key.as_ref().map_or(0, Vec::len)
            + value.as_ref().map_or(0, Vec::len)
            + headers.iter().map(|(name, value)| name.len() + value.as_ref().map_or(0, Vec::len)).sum::<usize>();
        let mut not_sent = Listed::default();
        let mut sent_empty = Listed::default();
        let key = match key.map(String::from_utf8) {
            None => None,
            Some(Err(_)) => {
                not_sent.push(|| "key (binary)".to_string());
                None
            }
            Some(Ok(key)) => match envelope::uncarried(&key) {
                Some(why) => {
                    not_sent.push(|| format!("key ({why})"));
                    None
                }
                None if key.len() > MAX_BYTES => {
                    not_sent.push(|| format!("key ({} bytes, past {MAX_BYTES})", key.len()));
                    None
                }
                None => Some(key),
            },
        };
        let (mut traceparent, mut tracestate) = (None, None);
        let mut carried: Vec<(String, String)> = Vec::new();
        let mut room = MAX_BYTES - key.as_ref().map_or(0, String::len);
        if value.is_none() {
            carried.push((TOMBSTONE.to_string(), "true".to_string()));
            room = room.saturating_sub(TOMBSTONE.len() + 4);
        }
        for (name, value) in headers {
            let name = match String::from_utf8(name) {
                Ok(name) => name,
                Err(e) => {
                    not_sent.push(|| format!("header {} (its name is not UTF-8 text)", shown_bytes(e.as_bytes())));
                    continue;
                }
            };
            if name.eq_ignore_ascii_case(trace::TRACEPARENT) {
                if traceparent.is_none() {
                    traceparent = value.and_then(|value| String::from_utf8(value).ok());
                }
                continue;
            }
            if name.eq_ignore_ascii_case(trace::TRACESTATE) {
                if tracestate.is_none() {
                    tracestate = value.and_then(|value| String::from_utf8(value).ok());
                }
                continue;
            }
            if envelope::reserved(&name) {
                not_sent.push(|| format!("header {} (reserved)", shown(&name)));
                continue;
            }
            if name.eq_ignore_ascii_case(TOMBSTONE) {
                not_sent.push(|| format!("header {} (the driver's: it marks a tombstone)", shown(&name)));
                continue;
            }
            let null = value.is_none();
            let Ok(value) = String::from_utf8(value.unwrap_or_default()) else {
                not_sent.push(|| format!("header {} (binary)", shown(&name)));
                continue;
            };
            if envelope::check_header(&name, &value).is_err() {
                not_sent.push(|| format!("header {} (not a header the bus takes)", shown(&name)));
                continue;
            }
            if carried.len() == MAX_HEADERS || name.len() + value.len() > room {
                not_sent.push(|| format!("header {} (past {MAX_HEADERS} headers or {MAX_BYTES} bytes)", shown(&name)));
                continue;
            }
            room -= name.len() + value.len();
            if null {
                sent_empty.push(|| format!("header {} (null: sent empty)", shown(&name)));
            }
            carried.push((name, value));
        }
        // the producer's trace, recorded as the runtime records: whether it
        // is traced is not the producer's to say
        let incoming = traceparent
            .and_then(|parent| trace::Context::parse(&parent, tracestate.as_deref()))
            .map(trace::Context::sampled_here);
        let mut time_note = None;
        let field = match (self.time_field, &value) {
            (Some(field), Some(value)) => field_time(value, field),
            _ => None,
        };
        let (time, time_from_field) = match field {
            Some(Some((time, number))) => {
                if number && time < SECONDS_BELOW {
                    time_note = seconds_note(self.time_field.unwrap_or_default(), time);
                }
                (Some(time), true)
            }
            found => {
                if found.is_some() {
                    time_note = Some(format!("{} holds no time", self.time_field.unwrap_or_default()));
                }
                match timestamp_millis {
                    Some(time) if time >= 0 => (Some(time), false),
                    Some(time) => {
                        let said = format!("no time: the record's timestamp is {time}");
                        time_note = Some(time_note.map_or(said.clone(), |note| format!("{note}; {said}")));
                        (None, false)
                    }
                    None => {
                        let said = "no time: the record's timestamp overflows".to_string();
                        time_note = Some(time_note.map_or(said.clone(), |note| format!("{note}; {said}")));
                        (None, false)
                    }
                }
            }
        };
        Mapped {
            offset,
            null: value.is_none(),
            payload: value.map(Bytes::from).unwrap_or_default(),
            envelope: Envelope {
                repeats: Vec::new(),
                key,
                headers: carried,
                time,
                id: Some(id),
                implicit: false,
                time_from_field,
            },
            incoming,
            not_sent: not_sent.into_list(),
            sent_empty: sent_empty.into_list(),
            time_note,
            size,
        }
    }

    /// The record's id on the bus (ADR-0044, point 3, in the form of
    /// ADR-0043): `kafka:<place>:<topic>:<partition>:<offset>:<hash>`. The place
    /// is in it because a stream drops a duplicate across all its subjects,
    /// and two units may read one topic. The hash, FNV-1a of the key, the
    /// value, the headers and the timestamp, keeps a topic that was recreated,
    /// whose offsets start again, from having its records dropped as copies of
    /// the old ones within the window. No header of the record gives the id.
    pub fn id(&self, record: &FetchedRecord) -> String {
        use std::hash::Hasher;
        fn part(h: &mut fnv::FnvHasher, bytes: Option<&[u8]>) {
            match bytes {
                None => h.write(&u64::MAX.to_le_bytes()),
                Some(bytes) => {
                    h.write(&(bytes.len() as u64).to_le_bytes());
                    h.write(bytes);
                }
            }
        }
        let mut h = fnv::FnvHasher::default();
        part(&mut h, record.key.as_deref());
        part(&mut h, record.value.as_deref());
        for (name, value) in &record.headers {
            h.write(b"h");
            part(&mut h, Some(name));
            part(&mut h, value.as_deref());
        }
        match record.timestamp_millis {
            Some(time) => {
                h.write(b"t");
                h.write(&time.to_le_bytes());
            }
            None => h.write(b"n"),
        }
        format!("kafka:{}:{}:{}:{}:{:016x}", self.place, self.topic, self.partition, record.offset, h.finish())
    }
}

/// What a hop says of a record's headers: listed up to `NOT_SENT_LISTED`,
/// then counted. Each entry is written only when it is listed.
#[derive(Default)]
struct Listed {
    listed: Vec<String>,
    more: usize,
}

impl Mapped {
    /// Take its headers off, for a record that fits the bus only without
    /// them: each is named among what stayed in Kafka.
    pub fn without_headers(&mut self) {
        let mut listed = Listed { listed: std::mem::take(&mut self.not_sent), more: 0 };
        for (name, _) in self.envelope.headers.drain(..) {
            listed.push(|| format!("header {} (no room on the bus beside the value)", shown(&name)));
        }
        self.not_sent = listed.into_list();
        self.sent_empty.clear();
    }
}

impl Listed {
    fn push(&mut self, entry: impl FnOnce() -> String) {
        if self.listed.len() < NOT_SENT_LISTED {
            self.listed.push(entry());
        } else {
            self.more += 1;
        }
    }

    fn into_list(mut self) -> Vec<String> {
        if self.more > 0 {
            self.listed.push(format!("and {} more", self.more));
        }
        self.listed
    }
}

/// A header name as a hop shows it: as it is when it is a plain token,
/// quoted and escaped otherwise, and cut at 64 bytes either way, the cut
/// saying how long it is.
fn shown(name: &str) -> String {
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_graphic()) {
        if name.len() <= SHOWN_MAX {
            return name.to_string();
        }
        // ASCII: any byte is a character's boundary
        return format!("{}\u{2026} ({} bytes)", &name[..SHOWN_MAX], name.len());
    }
    envelope::quoted(name, SHOWN_MAX)
}

/// [`shown`] for a name that is not UTF-8 text: what is no text in it shows
/// as U+FFFD. Only its beginning is converted: a name may take megabytes,
/// and three times as many once converted.
fn shown_bytes(name: &[u8]) -> String {
    let start = String::from_utf8_lossy(&name[..name.len().min(SHOWN_MAX + 1)]);
    let mut said = envelope::quoted(&start, SHOWN_MAX);
    if name.len() > SHOWN_MAX {
        // the start alone is past the bound, so it ends in its length
        said.truncate(said.rfind(" (").unwrap_or(said.len()));
        said.push_str(&format!(" ({} bytes)", name.len()));
    }
    said
}

/// What the hop says of a time that looks written in seconds.
fn seconds_note(field: &str, ms: i64) -> Option<String> {
    let day = DateTime::from_timestamp_millis(ms)?.date_naive();
    Some(format!("{field} {ms} read as milliseconds: {day}"))
}

/// A time a field holds: in ms, and whether the value writes it as a number.
pub(super) type FieldTime = (i64, bool);

/// Under this, a number of ms is a day before March 1973, and more likely a
/// time in seconds.
const SECONDS_BELOW: i64 = 100_000_000_000;

/// The time the top-level field `field` of a JSON object gives, in ms: an
/// RFC 3339 string or epoch milliseconds, at 0 or after. None when the value
/// is no JSON object or has no such field; `Some(None)` when the field holds
/// no time. The value is read without building it, its other fields skipped.
pub(super) fn field_time(value: &[u8], field: &str) -> Option<Option<FieldTime>> {
    let mut de = serde_json::Deserializer::from_slice(value);
    let found = Find(field).deserialize(&mut de).ok()?;
    de.end().ok()?;
    found
}

struct Find<'f>(&'f str);

impl<'de> DeserializeSeed<'de> for Find<'_> {
    type Value = Option<Option<FieldTime>>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Find<'_> {
    type Value = Option<Option<FieldTime>>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut found = None;
        while let Some(named) = map.next_key_seed(Named(self.0))? {
            if named && found.is_none() {
                found = Some(map.next_value_seed(Time)?);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(found)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
}

/// Whether a key is the field looked for, read in place.
struct Named<'f>(&'f str);

impl<'de> DeserializeSeed<'de> for Named<'_> {
    type Value = bool;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for Named<'_> {
    type Value = bool;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a key")
    }
    fn visit_str<E>(self, key: &str) -> Result<bool, E> {
        Ok(key == self.0)
    }
}

/// The time a field holds: None when it holds none.
struct Time;

impl<'de> DeserializeSeed<'de> for Time {
    type Value = Option<FieldTime>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Option<FieldTime>, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Time {
    type Value = Option<FieldTime>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a time")
    }
    fn visit_str<E>(self, text: &str) -> Result<Option<FieldTime>, E> {
        Ok(envelope::rfc3339_millis(text).filter(|ms| *ms >= 0).map(|ms| (ms, false)))
    }
    fn visit_i64<E>(self, ms: i64) -> Result<Option<FieldTime>, E> {
        Ok((ms >= 0).then_some((ms, true)))
    }
    fn visit_u64<E>(self, ms: u64) -> Result<Option<FieldTime>, E> {
        Ok(i64::try_from(ms).ok().map(|ms| (ms, true)))
    }
    fn visit_f64<E>(self, _: f64) -> Result<Option<FieldTime>, E> {
        Ok(None)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Option<FieldTime>, E> {
        Ok(None)
    }
    fn visit_unit<E>(self) -> Result<Option<FieldTime>, E> {
        Ok(None)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Option<FieldTime>, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Option<FieldTime>, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(name: &str, value: Option<&[u8]>) -> (Vec<u8>, Option<Vec<u8>>) {
        (name.as_bytes().to_vec(), value.map(<[u8]>::to_vec))
    }

    fn record(offset: i64) -> FetchedRecord {
        FetchedRecord {
            offset,
            key: Some(b"order-7".to_vec()),
            value: Some(br#"{"id":7}"#.to_vec()),
            headers: vec![],
            timestamp_millis: Some(1_764_000_000_123),
        }
    }

    fn mapping(time_field: Option<&str>) -> Mapping<'_> {
        Mapping { unit: "connector:orders_in", place: "connector:orders_in", topic: "orders", partition: 2, time_field }
    }

    #[test]
    fn a_record_maps_to_its_value_key_headers_time_and_id() {
        let mut r = record(41);
        r.headers = vec![
            header("eventType", Some(b"order.accepted")),
            header("tag", Some(b"a")),
            header("tag", Some(b"b")),
        ];
        let m = mapping(None).map(r.clone());
        assert_eq!(m.offset, 41);
        assert_eq!(&m.payload[..], br#"{"id":7}"#);
        assert!(!m.null);
        assert_eq!(m.envelope.key.as_deref(), Some("order-7"));
        // in order, a repeated name kept twice (ADR-0044, point 4)
        assert_eq!(
            m.envelope.headers,
            vec![
                ("eventType".to_string(), "order.accepted".to_string()),
                ("tag".to_string(), "a".to_string()),
                ("tag".to_string(), "b".to_string())
            ]
        );
        assert_eq!(m.envelope.time, Some(1_764_000_000_123));
        assert!(!m.envelope.time_from_field);
        let id = m.envelope.id.clone().unwrap();
        assert!(id.starts_with("kafka:connector:orders_in:orders:2:41:"), "{id}");
        assert_eq!(id, mapping(None).id(&r));
        assert!(m.not_sent.is_empty() && m.time_note.is_none());
        // key, value, and each header's name and value
        assert_eq!(m.size, 7 + 8 + (9 + 14) + (3 + 1) + (3 + 1));
    }

    // The id names the unit, and the hash of what the record holds: two units
    // reading one topic keep both copies, and a topic recreated, whose offsets
    // start again, is no copy of the old one (decision 2 of the plan).
    #[test]
    fn the_id_names_the_place_and_hashes_the_record() {
        let r = record(41);
        let one = mapping(None).id(&r);
        let other_unit = Mapping { place: "connector:audit_in", ..mapping(None) }.id(&r);
        assert_ne!(one, other_unit);
        let mut recreated = r.clone();
        recreated.value = Some(br#"{"id":8}"#.to_vec());
        assert_ne!(one, mapping(None).id(&recreated));
        assert_eq!(one[..one.len() - 16], mapping(None).id(&recreated)[..one.len() - 16]);
        let mut later = r.clone();
        later.timestamp_millis = Some(1);
        assert_ne!(one, mapping(None).id(&later));
        // a header that claims an id does not give it
        let mut claims = r.clone();
        claims.headers = vec![header("Nats-Msg-Id", Some(b"forged"))];
        let m = mapping(None).map(claims);
        assert!(m.envelope.id.unwrap().starts_with("kafka:"));
    }

    // A runtime that is upgraded sees its copies as copies: the id of a
    // record is what it was.
    #[test]
    fn the_id_of_a_record_with_headers_stays_the_same() {
        let mut r = record(41);
        r.headers = vec![header("eventType", Some(b"order.accepted")), header("tag", Some(b"a"))];
        assert_eq!(mapping(None).id(&r), "kafka:connector:orders_in:orders:2:41:61570348c35c5dbe");
    }

    #[test]
    fn reserved_and_binary_headers_stay_in_kafka_and_the_hop_names_them() {
        let mut r = record(1);
        r.key = Some(vec![0xff, 0x00, 0x10]);
        r.headers = vec![
            header("Nats-Msg-Id", Some(b"x")),
            header("Vejas-Time-Source", Some(b"field")),
            header("sig", Some(&[0xc3, 0x28])),
            header("bad name", Some(b"v")),
            header("ok", Some(b"line\nbreak")),
            header("kept", Some(b"yes")),
        ];
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.key, None);
        assert_eq!(m.envelope.headers, vec![("kept".to_string(), "yes".to_string())]);
        assert!(!m.envelope.time_from_field, "a record's header never sets the time's source");
        assert_eq!(
            m.not_sent,
            vec![
                "key (binary)",
                "header Nats-Msg-Id (reserved)",
                "header Vejas-Time-Source (reserved)",
                "header sig (binary)",
                "header \"bad name\" (not a header the bus takes)",
                "header ok (not a header the bus takes)",
            ]
        );
    }

    #[test]
    fn a_key_with_a_space_at_an_end_stays_in_kafka_and_the_hop_names_it() {
        for key in [" 0012", "0012 ", "0012\t", "0012\u{a0}"] {
            let mut r = record(1);
            r.key = Some(key.into());
            r.headers = vec![header("code", Some(key.as_bytes()))];
            let m = mapping(None).map(r);
            assert_eq!((m.envelope.key, m.envelope.headers.len()), (None, 0), "{key:?}");
            assert_eq!(m.not_sent, vec!["key (a space at one of its ends)", "header code (not a header the bus takes)"]);
        }
        let mut r = record(1);
        r.key = Some("00 12".into());
        assert_eq!(mapping(None).map(r).envelope.key.as_deref(), Some("00 12"));
    }

    #[test]
    fn a_null_header_is_sent_empty_and_a_name_that_is_no_text_stays() {
        let mut r = record(1);
        r.headers = vec![
            header("traceparent", None),
            header("tracestate", None),
            header("trace", None),
            (vec![b'c', b'a', b'f', 0xe9], Some(b"v".to_vec())),
            header("Nats-Msg-Id", None),
            header("kept", Some(b"")),
        ];
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.headers, vec![("trace".to_string(), String::new()), ("kept".to_string(), String::new())]);
        assert!(m.incoming.is_none());
        assert_eq!(m.sent_empty, vec!["header trace (null: sent empty)"]);
        assert_eq!(m.not_sent, vec!["header \"caf\u{fffd}\" (its name is not UTF-8 text)", "header Nats-Msg-Id (reserved)"]);
    }

    // A null value is hashed as an absent part, not as an empty one.
    #[test]
    fn a_null_header_and_an_empty_one_have_their_own_ids() {
        let id = |value: Option<&[u8]>| {
            let mut r = record(1);
            r.headers = vec![header("h", value)];
            mapping(None).id(&r)
        };
        assert_ne!(id(None), id(Some(b"")));
    }

    #[test]
    fn headers_past_the_bounds_stay_in_kafka() {
        let mut r = record(1);
        r.headers = (0..70).map(|i| header(&format!("h{i}"), Some(b"v"))).collect();
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.headers.len(), MAX_HEADERS);
        assert_eq!(m.not_sent.len(), 70 - MAX_HEADERS);
        let mut r = record(1);
        r.headers = vec![header("big", Some(&[b'a'; MAX_BYTES])), header("small", Some(b"v"))];
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.headers, vec![("small".to_string(), "v".to_string())]);
        assert!(m.not_sent[0].starts_with("header big (past"), "{:?}", m.not_sent);
        let mut r = record(1);
        r.key = Some(vec![b'k'; MAX_BYTES + 1]);
        assert_eq!(mapping(None).map(r).not_sent, vec![format!("key ({} bytes, past {MAX_BYTES})", MAX_BYTES + 1)]);
    }

    #[test]
    fn the_trace_continues_from_the_records_traceparent() {
        let mut r = record(1);
        r.headers = vec![
            header("traceparent", Some(b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")),
            header("tracestate", Some(b"congo=t61rcWkgMzE")),
        ];
        let m = mapping(None).map(r);
        let incoming = m.incoming.expect("a context");
        assert_eq!(incoming.trace_id, 0x4bf92f3577b34da6a3ce929d0e0e4736);
        assert_eq!(incoming.span_id, 0x00f067aa0ba902b7);
        assert_eq!(incoming.state.as_deref(), Some("congo=t61rcWkgMzE"));
        assert!(incoming.sampled);
        // the trace rides the bus as the bus writes it, not as a header
        assert!(m.envelope.headers.is_empty() && m.not_sent.is_empty());
    }

    // A producer's flag does not turn the record off: the runtime records
    // as its own setting says (the tests run with the default, all), and the
    // trace id is kept.
    #[test]
    fn a_producers_sampled_flag_is_not_followed() {
        let mut r = record(1);
        r.headers = vec![header("traceparent", Some(b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"))];
        let incoming = mapping(None).map(r).incoming.expect("a context");
        assert_eq!(incoming.trace_id, 0x4bf92f3577b34da6a3ce929d0e0e4736);
        assert!(incoming.sampled, "the producer's 00 is not followed");
    }

    // Kafka's -1 is no time (the review of #93): the message gets no
    // Vejas-Time, and the hop says why.
    #[test]
    fn a_time_below_zero_is_no_time() {
        let mut r = record(1);
        r.timestamp_millis = Some(-1);
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.time, None);
        assert_eq!(m.time_note.as_deref(), Some("no time: the record's timestamp is -1"));
        let mut r = record(1);
        r.timestamp_millis = None;
        let m = mapping(None).map(r);
        assert_eq!(m.envelope.time, None);
        assert_eq!(m.time_note.as_deref(), Some("no time: the record's timestamp overflows"));
        let mut r = record(1);
        r.timestamp_millis = Some(0);
        assert_eq!(mapping(None).map(r).envelope.time, Some(0));
    }

    #[test]
    fn a_null_value_is_an_empty_payload_said_null() {
        let mut r = record(1);
        r.value = None;
        r.headers = vec![header("kafka-tombstone", Some(b"false")), header("kept", Some(b"yes"))];
        let m = mapping(Some("ts")).map(r);
        assert!(m.null);
        assert!(m.payload.is_empty());
        assert_eq!(m.envelope.time, Some(1_764_000_000_123));
        // a flow tells a deleted key from an empty value by the header
        assert_eq!(
            m.envelope.headers,
            vec![(TOMBSTONE.to_string(), "true".to_string()), ("kept".to_string(), "yes".to_string())]
        );
        assert_eq!(m.not_sent, vec!["header kafka-tombstone (the driver's: it marks a tombstone)"]);
        // an empty value has no such header, nor a producer's of that name
        let mut r = record(1);
        r.value = Some(Vec::new());
        r.headers = vec![header("Kafka-Tombstone", Some(b"true"))];
        let m = mapping(None).map(r);
        assert!(!m.null);
        assert!(m.envelope.headers.is_empty());
    }

    // The review of #96: one record with a header name of 30 MiB took 556
    // MiB to say so, and the events ring kept 150 MiB of it. A name is shown
    // cut at 64 bytes once escaped, the cut giving its length, and 16 entries
    // are listed at most.
    #[test]
    fn what_stays_in_kafka_is_listed_within_bounds() {
        let mut r = record(1);
        let huge = "\u{1}".repeat(30 << 20);
        let long = "a".repeat(30 << 20);
        r.headers = vec![header(&huge, Some(b"v")), header(&long, Some(&[0xff]))];
        let m = mapping(None).map(r);
        assert_eq!(
            m.not_sent,
            vec![
                format!("header \"{}…\" ({} bytes) (not a header the bus takes)", "\\u{1}".repeat(12), huge.len()),
                format!("header {}… ({} bytes) (binary)", "a".repeat(64), long.len()),
            ]
        );
        let mut r = record(1);
        r.headers = vec![(vec![0xff; 30 << 20], None)];
        assert_eq!(
            mapping(None).map(r).not_sent,
            vec![format!("header \"{}…\" ({} bytes) (its name is not UTF-8 text)", "\u{fffd}".repeat(22), 30 << 20)]
        );
        let mut r = record(1);
        r.headers = (0..40).map(|i| header(&format!("nats-{i}"), Some(b"v"))).collect();
        let m = mapping(None).map(r);
        assert_eq!(m.not_sent.len(), NOT_SENT_LISTED + 1);
        assert_eq!(m.not_sent[NOT_SENT_LISTED - 1], "header nats-15 (reserved)");
        assert_eq!(m.not_sent[NOT_SENT_LISTED], "and 24 more");
    }

    #[test]
    fn time_field_gives_the_time_and_says_so() {
        let at = |value: &str| {
            let mut r = record(1);
            r.value = Some(value.as_bytes().to_vec());
            let m = mapping(Some("@timestamp")).map(r);
            (m.envelope.time, m.envelope.time_from_field, m.time_note)
        };
        assert_eq!(at(r#"{"@timestamp":"2026-11-27T10:15:00.123Z","x":[1,{"y":2}]}"#), (Some(1_795_774_500_123), true, None));
        assert_eq!(at(r#"{"x":{"@timestamp":5},"@timestamp":1795774500123}"#), (Some(1_795_774_500_123), true, None));
        // no such field, or no JSON: the record's time, said nothing of
        assert_eq!(at(r#"{"ts":"2026-11-27T10:15:00Z"}"#), (Some(1_764_000_000_123), false, None));
        assert_eq!(at("not json"), (Some(1_764_000_000_123), false, None));
        assert_eq!(at(r#"["@timestamp"]"#), (Some(1_764_000_000_123), false, None));
        // a field that holds no time: the record's, and the hop says why
        let (time, from_field, note) = at(r#"{"@timestamp":"yesterday"}"#);
        assert_eq!((time, from_field), (Some(1_764_000_000_123), false));
        assert_eq!(note.as_deref(), Some("@timestamp holds no time"));
        assert_eq!(at(r#"{"@timestamp":-5}"#).1, false);
        assert_eq!(at(r#"{"@timestamp":1.5e12}"#).1, false);
        // an escaped name is the name
        let (time, from_field, note) = at(r#"{"@timestamp":7}"#);
        assert_eq!((time, from_field), (Some(7), true));
        assert_eq!(note.as_deref(), Some("@timestamp 7 read as milliseconds: 1970-01-01"));
        // a number that looks written in seconds is read as ms, and said
        let note = at(r#"{"@timestamp":1793980000}"#).2;
        assert_eq!(note.as_deref(), Some("@timestamp 1793980000 read as milliseconds: 1970-01-21"));
        assert_eq!(at(r#"{"@timestamp":100000000000}"#).2, None);
        assert_eq!(at(r#"{"@timestamp":"1970-01-21T00:00:00Z"}"#).2, None);
    }
}
