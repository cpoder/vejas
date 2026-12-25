//! The dead-letter queue (ADR-0015), and the events that announce a dead letter
//! (ADR-0015, Amendment A).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use serde_json::Value;

use crate::bus;
use crate::clock::epoch_secs;
use crate::envelope::Envelope;
use crate::names::{self, Record};
use crate::trace;

// Poison messages are parked, not dropped, in a DEDICATED JetStream stream on a
// sibling root (<root>dlq.<unit>, never <root>.> — overlapping stream subjects are
// forbidden and the DLQ's retention must be independent of the hot path). The
// caller acks the original ONLY when to_dlq() returns Ok (publish-before-ack).

pub const DLQ_MAX_MSGS: i64 = 100_000;

/// Ensure the dead-letter stream exists (idempotent). Bounded + discard-oldest:
/// a full DLQ is itself an operator signal, never a silent unbounded growth.
/// Says the stream's name, when the bus says which it is.
pub fn ensure_dlq_stream(js: &bus::JetStream) -> Result<&'static str, String> {
    let name = names::stream_of(js, Record::Letters)?;
    let _ = js.add_stream(&bus::StreamConfig {
        name: name.to_string(),
        subjects: vec![format!("{}.>", names::here().dlq_root)],
        max_msgs: DLQ_MAX_MSGS,
        discard: bus::Discard::Old,
        ..Default::default()
    });
    Ok(name)
}

/// A unit name (e.g. "connector:sap_out", "flow:orders") as a NATS subject token.
pub fn dlq_unit_token(unit: &str) -> String {
    unit.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect()
}

/// A message that died, as its letter records it.
pub struct Died<'a> {
    pub unit: &'a str,
    /// Where the message came, or where the refused emit was going.
    pub subject: &'a str,
    pub attempts: i64,
    pub error: &'a str,
    pub payload: &'a [u8],
    /// The version (content hash) that failed it (ADR-0021). Empty for
    /// unversioned units.
    pub version: &'a str,
    pub trace: Option<&'a trace::Context>,
    /// The stream sequence of the message that died ([`bus::Delivery::message`]),
    /// which its replay names.
    pub message: Option<u64>,
    /// The durable consumer the unit read it with, whose filter a replay
    /// checks still takes the subject.
    pub consumer: &'a str,
    /// When the stream stored it ([`bus::Delivery::stored`]), in nanoseconds.
    pub stored: Option<i64>,
    /// The key, headers, time and id the message came with, which its replay
    /// sends back (ADR-0042, point 5).
    pub carried: &'a Envelope,
}

/// Park one poison message in the DLQ as a death envelope. Returns Ok only when
/// JetStream has stored it — the caller must ack the original only on Ok.
pub fn to_dlq(js: &bus::JetStream, died: &Died) -> Result<(), String> {
    let _ = ensure_dlq_stream(js);
    park(js, message_letter(died, epoch_secs()), died.unit, died.subject, died.attempts, died.version, died.trace, None).map(|_| ())
}

/// [`to_dlq`] under a fixed id, the letter's `Nats-Msg-Id` (ADR-0015,
/// Amendment D): the stream drops a second letter with the same id, and
/// keeps the first, only while its duplicate window lasts, 2 minutes on
/// `VEJAS_DLQ`. Ok(false) when it dropped this one so: the letter is stored
/// already, and it is not announced again.
pub fn to_dlq_once(js: &bus::JetStream, died: &Died, id: &str) -> Result<bool, String> {
    let _ = ensure_dlq_stream(js);
    park(js, message_letter(died, epoch_secs()), died.unit, died.subject, died.attempts, died.version, died.trace, Some(id))
}

/// What every letter of a whole message holds, written at `now`.
fn letter_of(died: &Died, now: u64) -> Value {
    let stored = died.stored.and_then(|nanos| u64::try_from(nanos / 1_000_000_000).ok());
    let mut letter = serde_json::json!({
        "original_subject": died.subject,
        "unit": died.unit,
        "attempts": died.attempts,
        "first_seen": stored.unwrap_or(now),
        "dead_at": now,
        "last_error": died.error,
        // The version that failed it: "this died under v1 — does it still
        // fail under the current version?"
        "version": died.version,
        // The message as text, replayed as it is when it is UTF-8, so JSON
        // and non-JSON alike re-inject faithfully; the panel pretty-prints it
        // if JSON.
        "payload": String::from_utf8_lossy(died.payload),
    });
    // bytes that are no text are kept whole beside it, and replayed
    if std::str::from_utf8(died.payload).is_err() {
        letter["payload_base64"] = bus::base64(died.payload).into();
    }
    if !died.carried.is_empty() {
        letter["carried"] = died.carried.to_kept();
    }
    letter
}

/// The letter of a message that died, as [`to_dlq`] parks it.
fn message_letter(died: &Died, now: u64) -> Value {
    let mut letter = letter_of(died, now);
    // The message that died, which its replay names (bus::REPLAY_OF): the
    // events ring reads the letter and its second chance as one message.
    letter["original_seq"] = died.message.into();
    // The durable the unit read it with: a replay goes ahead only while its
    // filter still takes `original_subject` (ADR-0015 Amendment C).
    letter["consumer"] = died.consumer.into();
    letter
}

/// Park an emit that a stream refused, when no redelivery of the message
/// behind it could send it again: the alert of a detect unit, whose engine has
/// taken that message in. `subject` is where the emit was going, and its
/// replay publishes it there, for every reader, not for the unit alone.
pub fn emit_to_dlq(js: &bus::JetStream, died: &Died) -> Result<(), String> {
    let _ = ensure_dlq_stream(js);
    let mut letter = letter_of(died, epoch_secs());
    letter["emit"] = true.into();
    park(js, letter, died.unit, died.subject, died.attempts, died.version, died.trace, None).map(|_| ())
}

/// Park what is known of a message whose body is not kept: one a source could
/// never store on the bus, and gave back to its broker, which keeps it if it
/// has somewhere to put it. `subject` is where it was going, `from` where it
/// came from in its protocol's words (a queue, a message id), `size` the bytes
/// of its body. The letter holds no payload, so it is marked `cut`: no replay
/// sends an empty event in its place.
pub fn unkept_to_dlq(
    js: &bus::JetStream,
    unit: &str,
    subject: &str,
    last_error: &str,
    size: usize,
    from: &[(&str, &str)],
) -> Result<(), String> {
    let _ = ensure_dlq_stream(js);
    let letter = unkept_letter(unit, subject, last_error, size, from, epoch_secs());
    park(js, letter, unit, subject, 1, "", None, None).map(|_| ())
}

/// The same, for a source that holds the beginning of the body: the letter
/// keeps what fits of it, to be read, and is `cut` all the same.
pub fn beginning_to_dlq(
    js: &bus::JetStream,
    unit: &str,
    subject: &str,
    last_error: &str,
    size: usize,
    from: &[(&str, &str)],
    beginning: &[u8],
) -> Result<(), String> {
    let made = ensure_dlq_stream(js);
    let mut letter = unkept_letter(unit, subject, last_error, size, from, epoch_secs());
    letter["payload"] = String::from_utf8_lossy(beginning).into_owned().into();
    // with no stream of letters, the first error says why
    park(js, letter, unit, subject, 1, "", None, None).map(|_| ()).map_err(|e| made.err().unwrap_or(e))
}

/// The letter [`unkept_to_dlq`] parks, written at `now`.
fn unkept_letter(
    unit: &str,
    subject: &str,
    last_error: &str,
    size: usize,
    from: &[(&str, &str)],
    now: u64,
) -> Value {
    let from: serde_json::Map<String, Value> = from
        .iter()
        .map(|(name, value)| (name.to_string(), Value::from(*value)))
        .collect();
    serde_json::json!({
        "original_subject": subject,
        "unit": unit,
        "attempts": 1,
        "first_seen": now,
        "dead_at": now,
        "last_error": last_error,
        "version": "",
        "payload": "",
        "cut": true,
        "size": size,
        "from": from,
    })
}

/// The text a letter keeps beside its bytes when both do not fit.
const BEGINNING: usize = 1024;

fn floor(text: &str, mut at: usize) -> usize {
    at = at.min(text.len());
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

/// What a letter keeps of its error, in bytes.
const LAST_ERROR: usize = 4096;
/// The same, of a letter that has nothing else left to cut.
const SHORT_ERROR: usize = 1024;

fn bounded(error: &mut String, most: usize) {
    if error.len() > most {
        error.truncate(floor(error, most - '…'.len_utf8()));
        error.push('…');
    }
}

/// An error as a letter keeps it: masked as the log is, and bounded. The
/// payload beside it stays whole, for the replay.
fn kept_error(error: &str) -> String {
    let mut error = crate::said::masked(error).into_owned();
    bounded(&mut error, LAST_ERROR);
    error
}

/// A letter and its JSON within `limit` bytes. Bytes that are no text are
/// kept whole for as long as they fit, beside the beginning of the text when
/// the whole text does not. Past that the letter is `cut`: the text is what
/// fits of it, to be read and not replayed, and the bytes are not there. With
/// no text left, what came with the message goes (`carried`), then the error
/// is cut to [`SHORT_ERROR`]: a letter is refused for its size only under a
/// limit of a few KB.
fn fitted(mut letter: Value, limit: usize) -> Result<(Value, Vec<u8>), String> {
    let written = |letter: &Value| serde_json::to_vec(letter).map_err(|e| e.to_string());
    let mut body = written(&letter)?;
    if body.len() > limit && letter.get("payload_base64").is_some() {
        let text = letter["payload"].as_str().unwrap_or_default().to_string();
        letter["payload"] = text[..floor(&text, BEGINNING)].into();
        body = written(&letter)?;
        if body.len() > limit {
            if let Some(fields) = letter.as_object_mut() {
                fields.remove("payload_base64");
            }
            letter["payload"] = text.into();
            letter["cut"] = true.into();
            body = written(&letter)?;
        }
    }
    while body.len() > limit {
        let text = letter["payload"].as_str().unwrap_or_default();
        if text.is_empty() {
            if letter.as_object_mut().and_then(|fields| fields.remove("carried")).is_none() {
                let Some(mut error) = letter["last_error"].as_str().filter(|e| e.len() > SHORT_ERROR).map(str::to_string) else {
                    return Err(format!("a letter of {} bytes without its payload is over the server's limit", body.len()));
                };
                bounded(&mut error, SHORT_ERROR);
                letter["last_error"] = error.into();
            }
            letter["cut"] = true.into();
            body = written(&letter)?;
            continue;
        }
        // escaping may make the text take more room in the letter than its bytes
        let keep = floor(text, text.len() * (limit - limit / 10) / body.len());
        let cut = text[..keep].to_string();
        letter["payload"] = cut.into();
        letter["cut"] = true.into();
        body = written(&letter)?;
    }
    Ok((letter, body))
}

type Places = fn(&str) -> Vec<(usize, usize)>;
static PLACES: OnceLock<Places> = OnceLock::new();
/// The places a letter names, at most: past that its whole payload is named.
const PLACES_MAX: usize = 64;

/// Where the runtime's masks would cut in a text, as sorted byte ranges that
/// do not overlap, on character boundaries: what a letter keeps of them.
pub fn places_with(find: Places) {
    let _ = PLACES.set(find);
}

/// The field `masked` of a letter: where its payload held a secret when it was
/// parked, `[[start, length], …]` in characters, or `"whole"`. Whoever shows
/// the letter takes what is there out of what it shows, whether or not it still
/// knows the value.
fn places_kept(payload: &str, places: &[(usize, usize)]) -> Option<Value> {
    if places.is_empty() {
        return None;
    }
    if places.len() > PLACES_MAX {
        return Some("whole".into());
    }
    let (mut byte, mut chars) = (0, 0);
    let kept: Vec<[usize; 2]> = places
        .iter()
        .filter_map(|&(start, end)| {
            chars += payload.get(byte..start)?.chars().count();
            let length = payload.get(start..end)?.chars().count();
            let at = chars;
            (byte, chars) = (end, chars + length);
            Some([at, length])
        })
        .collect();
    Some(kept.into())
}

/// Store a letter in the DLQ and announce it. The trace the message died in
/// (ADR-0034): a replay continues it, so the death and the second chance read
/// as one story. Never at the cost of the letter: if its headers push the
/// letter past the server's limit, it goes without them. Nor does a payload
/// near that limit cost the letter ([`fitted`]).
/// `id`, when given, is the letter's `Nats-Msg-Id`, and the limit leaves it
/// room. Ok(false) when the stream dropped the letter for a duplicate of one
/// with that id: nothing is announced then.
#[allow(clippy::too_many_arguments)]
fn park(
    js: &bus::JetStream,
    mut letter: Value,
    unit: &str,
    subject: &str,
    attempts: i64,
    version: &str,
    trace: Option<&trace::Context>,
    id: Option<&str>,
) -> Result<bool, String> {
    if let Some(Value::String(error)) = letter.get_mut("last_error") {
        *error = kept_error(error);
    }
    if let (Some(find), Some(payload)) = (PLACES.get(), letter["payload"].as_str()) {
        if let Some(masked) = places_kept(payload, &find(payload)) {
            letter["masked"] = masked;
        }
    }
    let headers = Envelope { id: id.map(str::to_string), ..Envelope::default() };
    let limit = js.room(&headers);
    let (mut letter, mut body) = fitted(letter, limit)?;
    if let Some(t) = trace {
        for (name, value) in [("traceparent", Some(t.traceparent())), ("tracestate", t.state.clone())] {
            let Some(value) = value else { continue };
            letter[name] = value.into();
            let traced = serde_json::to_vec(&letter).map_err(|e| e.to_string())?;
            if traced.len() > limit {
                break;
            }
            body = traced;
        }
    }
    let dlq_subject = format!("{}.{}", names::here().dlq_root, dlq_unit_token(unit));
    let duplicate = if headers.is_empty() {
        js.publish(&dlq_subject, body).map(|_| false).map_err(|e| e.to_string())
    } else {
        js.publish_carrying(&dlq_subject, body, &headers).map(|stored| stored.duplicate).map_err(|r| r.error)
    };
    if duplicate.inspect_err(|_| count_refused(unit))? {
        return Ok(false);
    }
    announce_dead_letter(js, unit, subject, attempts, version, trace);
    Ok(true)
}

/// The letters the queue did not take, by unit, since this process started:
/// each try counts.
static REFUSED: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

fn count_refused(unit: &str) {
    let mut refused = REFUSED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *refused.entry(unit.to_string()).or_default() += 1;
}

/// What [`REFUSED`] holds, for the metrics.
pub fn refused_letters() -> Vec<(String, u64)> {
    let refused = REFUSED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    refused.iter().map(|(unit, n)| (unit.clone(), *n)).collect()
}

//
// Nothing used to tell anyone that a message died: the self-healing loop waited
// for someone to open a session. Each dead letter is now announced on
// `<root>.dlq.events`, an ordinary subject, so waking a person or an agent is a
// flow or a sink, like every other notification here (ADR-0024). The event holds
// only what the runtime wrote itself, never the payload or the error text: a dead
// letter is untrusted content, and this is what wakes things up. A reader that
// needs the letter fetches it through `vejas_dlq`.

/// Dead letters of one unit not announced yet, and the last one's coordinates.
#[derive(Default)]
struct DlqAnnouncement {
    last_sent: u64,
    count: u64,
    subject: String,
    attempts: i64,
    version: String,
    /// The trace of the last letter: the event continues it, so whatever it
    /// wakes shows up in that trace.
    trace: Option<trace::Context>,
    /// Not before this: a publish that failed.
    again_at: u64,
}

static DLQ_ANNOUNCEMENTS: OnceLock<Mutex<HashMap<String, DlqAnnouncement>>> = OnceLock::new();
static DLQ_FLUSHER: AtomicBool = AtomicBool::new(false);
/// The connection of the last letter, for what is published at a stop.
static DLQ_LAST: Mutex<Option<bus::JetStream>> = Mutex::new(None);
/// How long after a publish that failed it is tried again.
const AGAIN_AFTER: u64 = 5;

fn dlq_announcements() -> &'static Mutex<HashMap<String, DlqAnnouncement>> {
    DLQ_ANNOUNCEMENTS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn dlq_events_subject() -> String {
    format!("{}.dlq.events", names::here().root)
}

/// At most one event per unit per this many seconds, so that a burst of poison
/// wakes a reader once and not ten thousand times. 0 announces every letter.
fn dlq_event_gap() -> u64 {
    std::env::var("VEJAS_DLQ_EVENT_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(60)
}

/// The events due now. Each carries `count`, the dead letters it stands for, so
/// the window delays news without losing any.
fn take_due_dlq_events(
    pending: &mut HashMap<String, DlqAnnouncement>,
    now: u64,
    gap: u64,
) -> Vec<(Value, Option<trace::Context>)> {
    pending
        .iter_mut()
        .filter(|(_, a)| a.count > 0 && now >= a.again_at && (a.again_at > 0 || now.saturating_sub(a.last_sent) >= gap))
        .map(|(unit, a)| {
            let event = serde_json::json!({
                "transition": "dead-lettered", "ts": now, "unit": unit,
                "subject": a.subject, "attempts": a.attempts, "version": a.version,
                "count": a.count,
                "trace_id": a.trace.as_ref().map(|t| format!("{:032x}", t.trace_id)),
            });
            a.last_sent = now;
            a.count = 0;
            a.again_at = 0;
            (event, a.trace.take())
        })
        .collect()
}

/// Best-effort, like the proposal events: the letter is stored and the caller
/// goes on to ack, whatever happens to its announcement. One that fails gives
/// its count back to the window, to be tried again.
fn publish_dlq_events(js: &bus::JetStream, due: Vec<(Value, Option<trace::Context>)>) {
    for (event, trace) in due {
        let body = serde_json::to_vec(&event).unwrap_or_default();
        let published = match &trace {
            Some(trace) => js.publish_traced(&dlq_events_subject(), body, trace),
            None => js.publish(&dlq_events_subject(), body),
        };
        if let Err(e) = published {
            eprintln!("[vejas] dead-letter event not published: {e}");
            let mut pending = dlq_announcements().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            put_back(&mut pending, &event, trace, epoch_secs());
            drop(pending);
            start_flusher(js);
        }
    }
}

/// Count an event that was not published again in its unit's window. Letters
/// that came since keep their own coordinates.
fn put_back(pending: &mut HashMap<String, DlqAnnouncement>, event: &Value, trace: Option<trace::Context>, now: u64) {
    let text = |field: &str| event[field].as_str().unwrap_or_default().to_string();
    let a = pending.entry(text("unit")).or_default();
    if a.count == 0 {
        a.subject = text("subject");
        a.attempts = event["attempts"].as_i64().unwrap_or(0);
        a.version = text("version");
        a.trace = trace;
    }
    a.count += event["count"].as_u64().unwrap_or(0);
    a.again_at = now + AGAIN_AFTER;
}

/// What the windows hold goes out every second, once it is due: what a window
/// held back must leave if no letter follows it, and what failed must be
/// tried again.
fn start_flusher(js: &bus::JetStream) {
    if DLQ_FLUSHER.swap(true, Ordering::SeqCst) {
        return;
    }
    let js = js.clone();
    let flusher = thread::Builder::new().name("dlq-events".into()).spawn(move || {
        while crate::RUNNING.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_secs(1));
            let due = {
                let mut pending = dlq_announcements().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                take_due_dlq_events(&mut pending, epoch_secs(), dlq_event_gap())
            };
            publish_dlq_events(&js, due);
        }
    });
    if flusher.is_err() {
        DLQ_FLUSHER.store(false, Ordering::SeqCst);
    }
}

/// Publish what the windows still hold, for `within` at most: at a stop, once
/// no unit writes a letter any more, and before the connections close.
pub fn announce_at_stop(within: Duration) {
    let Some(js) = DLQ_LAST.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone() else { return };
    let due = {
        let mut pending = dlq_announcements().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // every window is due, whatever its time
        pending.values_mut().for_each(|a| a.again_at = 0);
        take_due_dlq_events(&mut pending, epoch_secs(), 0)
    };
    if due.is_empty() {
        return;
    }
    let (done, told) = std::sync::mpsc::channel();
    let publisher = thread::Builder::new().name("dlq-events-end".into()).spawn(move || {
        publish_dlq_events(&js, due);
        let _ = done.send(());
    });
    if publisher.is_ok() {
        let _ = told.recv_timeout(within);
    }
}

/// What the announcement keeps of a letter's trace: the ids, not the caller's
/// `tracestate`. That is text from outside, and the event holds only what the
/// runtime wrote.
fn announced_trace(trace: Option<&trace::Context>) -> Option<trace::Context> {
    trace.map(|t| trace::Context { state: None, ..t.clone() })
}

fn announce_dead_letter(
    js: &bus::JetStream,
    unit: &str,
    subject: &str,
    attempts: i64,
    version: &str,
    trace: Option<&trace::Context>,
) {
    // A reader of these events that keeps failing dead-letters them in turn. If
    // that were announced too, the reader would feed itself forever.
    if subject == dlq_events_subject() {
        return;
    }
    let gap = dlq_event_gap();
    *DLQ_LAST.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(js.clone());
    let due = {
        let mut pending = dlq_announcements().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let a = pending.entry(unit.to_string()).or_default();
        a.count += 1;
        a.subject = subject.to_string();
        a.attempts = attempts;
        a.version = version.to_string();
        a.trace = announced_trace(trace);
        take_due_dlq_events(&mut pending, epoch_secs(), gap)
    };
    publish_dlq_events(js, due);
    // What the window held back must still go out if no letter follows it.
    if gap > 0 {
        start_flusher(js);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_letter_keeps_its_places_in_characters_and_64_at_most() {
        let payload = "é secret é secret";
        let at = |from: usize| (from, from + 6);
        let kept = super::places_kept(payload, &[at(3), at(13)]).unwrap();
        assert_eq!(kept, serde_json::json!([[2, 6], [11, 6]]));
        assert_eq!(super::places_kept(payload, &[]), None);
        assert_eq!(super::places_kept(&"x".repeat(200), &[(0, 1); 65]).unwrap(), "whole");
    }
    use super::*;

    fn died<'a>(payload: &'a [u8], carried: &'a Envelope) -> Died<'a> {
        Died {
            unit: "flow:a",
            subject: "vx.in",
            attempts: 5,
            error: "boom",
            payload,
            version: "v1",
            trace: None,
            message: Some(7),
            consumer: "flow_a",
            stored: Some(900_000_000_123),
            carried,
        }
    }

    #[test]
    fn a_payload_that_is_no_text_is_kept_whole_while_it_fits() {
        let bytes = [b'M', 0xfc, b'l', b'l'].repeat(1000);
        let none = Envelope::default();
        let letter = message_letter(&died(&bytes, &none), 1000);
        assert_eq!((letter["first_seen"].as_u64(), letter["dead_at"].as_u64()), (Some(900), Some(1000)));
        let whole = bus::base64(&bytes);
        // room for both
        let (kept, _) = fitted(letter.clone(), 100_000).unwrap();
        assert_eq!(kept["payload_base64"], whole.as_str());
        assert_eq!(kept["payload"], String::from_utf8_lossy(&bytes).as_ref());
        // room for the bytes and the beginning of the text
        let (kept, body) = fitted(letter.clone(), 8000).unwrap();
        assert!(body.len() <= 8000);
        assert_eq!(kept["payload_base64"], whole.as_str());
        assert!(kept["payload"].as_str().unwrap().len() <= BEGINNING && kept.get("cut").is_none());
        // room for neither: cut, to be read and not replayed
        let (kept, body) = fitted(letter, 3000).unwrap();
        assert!(body.len() <= 3000);
        assert!(kept.get("payload_base64").is_none() && kept["cut"] == true);
        assert!(kept["payload"].as_str().unwrap().len() > BEGINNING);
    }

    #[test]
    fn a_text_payload_is_the_letter_s_alone() {
        let none = Envelope::default();
        let letter = message_letter(&died("Straße".as_bytes(), &none), 1000);
        assert_eq!(letter["payload"], "Straße");
        assert!(letter.get("payload_base64").is_none() && letter.get("carried").is_none());
    }

    #[test]
    fn a_header_given_twice_keeps_each_value_in_the_letter() {
        let both = [("X-Tag".to_string(), "a".to_string()), ("X-Tag".to_string(), "b".to_string())];
        let carried = Envelope {
            headers: vec![("X-One".into(), "1".into()), ("X-Tag".into(), "a, b".into())],
            repeats: both.to_vec(),
            ..Envelope::default()
        };
        let kept = message_letter(&died(b"x", &carried), 1000)["carried"].clone();
        assert_eq!(kept["headers"], serde_json::json!({"X-One": "1", "X-Tag": "a, b"}));
        assert_eq!(kept["repeats"], serde_json::json!([["X-Tag", "a"], ["X-Tag", "b"]]));
        let back = Envelope::from_kept(&kept);
        assert_eq!(back, carried);
        assert_eq!(back.each_header(), [("X-One".to_string(), "1".to_string()), both[0].clone(), both[1].clone()]);
    }

    fn letter(pending: &mut HashMap<String, DlqAnnouncement>, unit: &str) {
        let a = pending.entry(unit.to_string()).or_default();
        a.count += 1;
        a.subject = "vx.in".into();
    }

    #[test]
    fn a_burst_of_dead_letters_is_one_event_that_counts_them() {
        let mut pending = HashMap::new();
        letter(&mut pending, "flow:a");
        let first = take_due_dlq_events(&mut pending, 1000, 60);
        assert_eq!(first.len(), 1, "the first letter is news at once");
        assert_eq!(first[0].0["count"], 1);
        for _ in 0..3 {
            letter(&mut pending, "flow:a");
        }
        assert!(take_due_dlq_events(&mut pending, 1030, 60).is_empty(), "inside the window");
        let held = take_due_dlq_events(&mut pending, 1060, 60);
        assert_eq!(held[0].0["count"], 3, "the window delays news, it loses none");
        assert!(take_due_dlq_events(&mut pending, 2000, 60).is_empty(), "nothing pending");
    }

    #[test]
    fn the_event_carries_the_trace_of_the_last_letter() {
        let mut pending = HashMap::new();
        letter(&mut pending, "flow:t");
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let caller = trace::Context::parse(tp, Some("vendor=text from outside")).unwrap();
        let kept = announced_trace(Some(&caller)).unwrap();
        assert_eq!((kept.trace_id, kept.span_id), (caller.trace_id, caller.span_id));
        assert_eq!(kept.state, None, "the caller's tracestate is not announced");
        pending.get_mut("flow:t").unwrap().trace = Some(kept);
        let due = take_due_dlq_events(&mut pending, 1000, 0);
        assert_eq!(due[0].0["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(due[0].1.as_ref().map(|t| t.traceparent()).as_deref(), Some(tp));
        letter(&mut pending, "flow:t");
        let next = take_due_dlq_events(&mut pending, 2000, 0);
        assert!(next[0].1.is_none() && next[0].0["trace_id"].is_null(), "taken once, not repeated");
    }

    #[test]
    fn units_are_windowed_apart_and_zero_means_every_letter() {
        let mut pending = HashMap::new();
        letter(&mut pending, "flow:a");
        take_due_dlq_events(&mut pending, 1000, 60);
        letter(&mut pending, "flow:a");
        letter(&mut pending, "flow:b");
        let due = take_due_dlq_events(&mut pending, 1001, 60);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].0["unit"], "flow:b");
        assert_eq!(take_due_dlq_events(&mut pending, 1001, 0).len(), 1, "gap 0 lets flow:a through");
    }

    #[test]
    fn a_letter_with_no_text_left_to_cut_drops_what_came_with_the_message_then_most_of_its_error() {
        let carried = Envelope { headers: vec![("h".into(), "v".repeat(5000))], ..Envelope::default() };
        let mut letter = letter_of(&died(b"", &carried), 1000);
        let (kept, body) = fitted(letter.clone(), 2000).unwrap();
        assert!(body.len() <= 2000 && kept["cut"] == true && kept.get("carried").is_none());
        assert_eq!(kept["last_error"], "boom");
        letter["last_error"] = "e".repeat(4000).into();
        let (kept, body) = fitted(letter, 2000).unwrap();
        assert!(body.len() <= 2000 && kept.get("carried").is_none());
        assert_eq!(kept["last_error"].as_str().unwrap().len(), SHORT_ERROR);
    }

    #[test]
    fn an_event_that_was_not_published_counts_again_and_is_due_five_seconds_later() {
        let mut pending = HashMap::new();
        letter(&mut pending, "flow:a");
        letter(&mut pending, "flow:a");
        let (event, trace) = take_due_dlq_events(&mut pending, 1000, 60).remove(0);
        put_back(&mut pending, &event, trace, 1000);
        letter(&mut pending, "flow:a");
        assert!(take_due_dlq_events(&mut pending, 1004, 60).is_empty());
        let due = take_due_dlq_events(&mut pending, 1005, 60);
        assert_eq!((due.len(), due[0].0["count"].as_u64()), (1, Some(3)));
    }

    #[test]
    fn a_letters_error_is_bounded() {
        assert_eq!(kept_error("boom"), "boom");
        let kept = kept_error(&"é".repeat(LAST_ERROR));
        assert!(kept.len() <= LAST_ERROR && kept.ends_with("é…"), "{}", kept.len());
    }

    #[test]
    fn a_letter_without_its_body_says_where_it_came_from_and_is_never_replayed() {
        let from = [("queue", "orders"), ("message_id", "m-1")];
        let letter = unkept_letter("connector:vx.in", "vx.in", "too big", 70_000, &from, 1000);
        assert_eq!(letter["payload"], "");
        assert_eq!(letter["cut"], true, "a replay would send an empty event");
        assert_eq!(letter["size"], 70_000);
        let named = serde_json::json!({"queue": "orders", "message_id": "m-1"});
        assert_eq!(letter["from"], named);
        assert_eq!(letter["last_error"], "too big");
        assert_eq!(letter["unit"], "connector:vx.in");
        assert_eq!(letter["original_subject"], "vx.in");
        assert_eq!(letter["attempts"], 1);
        assert_eq!(letter["dead_at"], 1000);
    }
}
