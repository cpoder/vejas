//! The dead letters' doors.

use super::*;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use std::collections::{BTreeMap, VecDeque};
use vejas_connector::names::{self, Record};

// ───────────────────────── dead-letter queue (ADR-0015) ─────────────────────────
/// Is there a dead-letter stream yet? Asked without making one.
pub(crate) fn dlq_exists() -> bool {
    let url = vejas_connector::bus_url!();
    bus::connect(&url)
        .map(|nc| nc.jetstream())
        .and_then(|js| js.stream_state_if_any(names::stream_of(&js, Record::Letters)?))
        .is_ok_and(|state| state.is_some())
}

/// A connection, and the name of the stream the letters are in.
pub(crate) fn dlq_js() -> Result<(bus::JetStream, &'static str), String> {
    let url = vejas_connector::bus_url!();
    let js = bus::connect(&url)?.jetstream();
    let stream = connectors::ensure_dlq_stream(&js)?;
    Ok((js, stream))
}

/// The trace record's stream, read on the runtime's shared connection: an
/// operator's or an agent's question, a few requests. Writing it has a
/// connection of its own (record.rs).
pub(crate) fn record_js() -> Result<bus::JetStream, String> {
    let url = vejas_connector::bus_url!();
    Ok(bus::connect(&url)?.jetstream())
}

/// What the record says when it has nothing to say.
pub(crate) fn record_absent(e: &str) -> bool {
    e.contains("stream not found")
}

/// A letter as its stream holds it: its sequence, when it was stored, and
/// what it says, Null for a message that is no JSON.
struct Letter {
    seq: u64,
    stored: Option<i64>,
    says: Value,
}

/// The subjects that hold this deployment's letters: all of them, or a
/// unit's. Two names can share a token, so a unit's reader compares the
/// letter's `unit` too.
fn letter_filters(unit: Option<&str>) -> Vec<String> {
    let mut filters = names::here().filters(Record::Letters);
    if let Some(unit) = unit {
        for filter in &mut filters {
            filter.pop(); // the `>`
            filter.push_str(&connectors::dlq_unit_token(unit));
        }
    }
    filters
}

/// The first letter at `from` or after it on `filters`: one request a filter,
/// whatever sequences are missing in between.
fn next_letter(js: &bus::JetStream, stream: &str, filters: &[String], from: u64) -> Result<Option<Letter>, String> {
    let mut first: Option<bus::HeldMessage> = None;
    for filter in filters {
        let next = js.next_message(stream, filter, from)?;
        first = first.into_iter().chain(next).min_by_key(|m| m.sequence);
    }
    Ok(first.map(|m| {
        let bytes = STANDARD.decode(&m.payload).unwrap_or_default();
        Letter { seq: m.sequence, stored: m.stored, says: serde_json::from_slice(&bytes).unwrap_or(Value::Null) }
    }))
}

/// The letter at `seq`, if it is there and one of `filters`.
fn letter_at(js: &bus::JetStream, stream: &str, filters: &[String], seq: u64) -> Result<Option<Letter>, String> {
    Ok(next_letter(js, stream, filters, seq)?.filter(|letter| letter.seq == seq))
}

/// The letters on `filters` from `from` to `until`, one at a time.
fn each_letter(
    js: &bus::JetStream,
    stream: &str,
    filters: &[String],
    mut from: u64,
    until: u64,
    mut then: impl FnMut(Letter),
) -> Result<(), String> {
    while from <= until {
        let Some(letter) = next_letter(js, stream, filters, from)?.filter(|letter| letter.seq <= until) else { break };
        from = letter.seq + 1;
        then(letter);
    }
    Ok(())
}

/// A letter as pages and agents are shown it: masked, its payload cut, and in
/// place of bytes that are no text their length. None for a message that is
/// no letter.
pub(crate) fn letter_shown(seq: u64, mut says: Value, scrub: &record::Shown) -> Option<Value> {
    let fields = says.as_object_mut()?;
    fields.insert("seq".into(), json!(seq));
    let bytes = fields.remove("payload_base64").and_then(|held| STANDARD.decode(held.as_str()?).ok());
    // beside its bytes, the text may be their beginning alone: it is masked
    // as a text that was cut is
    let beginning = bytes.as_ref().is_some_and(|bytes| {
        fields["payload"].as_str().is_some_and(|text| text.len() < String::from_utf8_lossy(bytes).len())
    });
    if beginning {
        fields.insert("cut".into(), true.into());
    }
    // where it held a secret when it was parked, whether or not the masks
    // still know the value. What is there is taken out once the rules on names
    // have read the payload, which has to be as it was for them.
    let places = fields.remove("masked");
    if places.as_ref().and_then(Value::as_str) == Some("whole") {
        if let Some(payload) = fields.get_mut("payload") {
            *payload = record::TAKEN_OUT.into();
        }
    }
    let payload = fields.get("payload").and_then(Value::as_str);
    let pieces = payload.zip(places.as_ref()).map(|(payload, places)| pieces_at(payload, places)).unwrap_or_default();
    let long = payload.is_some_and(|text| text.len() > record::INPUT_MAX);
    let cut = long || fields.get("cut") == Some(&Value::Bool(true));
    let mut shown = as_shown_with(says, scrub);
    // the trace's id beside its `traceparent`, as `vejas_trace` takes it: of
    // the one shown, so that it names nothing the other does not
    let carried = shown["traceparent"].as_str().and_then(|tp| trace::Context::parse(tp, None));
    if let (Some(carried), Some(fields)) = (carried, shown.as_object_mut()) {
        fields.insert("trace_id".into(), format!("{:032x}", carried.trace_id).into());
    }
    if !pieces.is_empty() {
        let held = scrub.only(&pieces);
        let fields = shown.as_object_mut()?;
        if let Some(Value::String(payload)) = fields.get_mut("payload") {
            *payload = held.text(payload, cut);
        }
        if let Some(carried) = fields.get_mut("carried") {
            *carried = held.json(carried);
        }
    }
    let fields = shown.as_object_mut()?;
    if beginning {
        fields.remove("cut");
    }
    if let Some(bytes) = bytes {
        fields.insert("bytes".into(), json!(bytes.len()));
    }
    Some(shown)
}

/// The pieces of `payload` that a letter's field `masked` names
/// (`vejas_connector::dlq`), those of `PREFIX_MIN` bytes or more. A letter cut
/// to fit holds its beginning alone, so a place may end past it.
fn pieces_at(payload: &str, places: &Value) -> Vec<String> {
    let mut chars = payload.chars();
    let (mut pieces, mut at) = (Vec::new(), 0);
    for place in places.as_array().into_iter().flatten() {
        let (Some(start), Some(length)) = (place[0].as_u64(), place[1].as_u64()) else { continue };
        let (start, length) = (start as usize, length as usize);
        let Some(before) = start.checked_sub(at) else { continue };
        if before > 0 {
            chars.nth(before - 1);
        }
        let piece: String = chars.by_ref().take(length).collect();
        at = start.saturating_add(length);
        if piece.len() >= record::PREFIX_MIN {
            pieces.push(piece);
        }
    }
    pieces
}

/// List dead letters as they are shown, newest first (each carries its stream
/// `seq` for replay/purge), and count those the queue holds. The stream is read in blocks from its end, each
/// from its start: a block with no letter costs one request, and the next one
/// is twice as long.
pub(crate) fn dlq_list(limit: usize) -> Result<(Vec<Value>, u64), String> {
    let (js, stream) = dlq_js()?;
    let state = js.stream_state(stream)?;
    let mut out = Vec::new();
    if state.last_seq == 0 || state.messages == 0 {
        return Ok((out, 0));
    }
    let (scrub, filters) = (record::shown(), letter_filters(None));
    let (first, mut end) = (state.first_seq.max(1), state.last_seq);
    let whole = (limit as u64).max(1);
    let mut block = whole;
    while out.len() < limit && end >= first {
        let start = end.saturating_sub(block - 1).max(first);
        let room = limit - out.len();
        let mut newest = VecDeque::new();
        each_letter(&js, stream, &filters, start, end, |letter| {
            if let Some(shown) = letter_shown(letter.seq, letter.says, &scrub) {
                if newest.len() == room {
                    newest.pop_front();
                }
                newest.push_back(shown);
            }
        })?;
        block = if newest.is_empty() { block.saturating_mul(2) } else { whole };
        out.extend(newest.into_iter().rev());
        if start == first {
            break;
        }
        end = start - 1;
    }
    Ok((out, state.messages))
}

/// What a request on the letters names, by the route or by the tool: one
/// letter, one unit's, or all of them; of the two last, up to a sequence when
/// the request names one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Asked {
    One(u64),
    Unit(String, Option<u64>),
    All(Option<u64>),
}

/// The three forms of a request on the letters, as a refusal says them.
const FORMS: &str = r#"name the letters with exactly one of {"seq": 5}, {"unit": "flow:orders"} or {"all": true}; the last two take "up_to": 42, the last sequence to touch"#;

impl Asked {
    /// The request's object, read strictly: nothing but `{"all": true}` is
    /// read as every letter.
    pub(crate) fn read(request: &Value) -> Result<Asked, String> {
        let refused = |why: String| format!("{why}: {FORMS}");
        let Some(fields) = request.as_object() else {
            return Err(refused("the request is not an object".into()));
        };
        if let Some(other) = fields.keys().find(|name| !["seq", "unit", "all", "up_to"].contains(&name.as_str())) {
            let other = vejas_connector::envelope::quoted(other, vejas_connector::envelope::SHOWN_MAX);
            return Err(refused(format!("{other} is no field of this request")));
        }
        // a whole number as a manifest's numbers are read, `5.0` too
        let sequence = |name: &str, value: &Value| {
            vejas_connector::number(value)
                .or_else(|| value.as_f64().filter(|n| n.fract() == 0.0 && *n < 9e15).map(|n| n as u64))
                .filter(|seq| *seq >= 1)
                .ok_or_else(|| refused(format!("`{name}` is a whole number from 1")))
        };
        let up_to = fields.get("up_to").map(|value| sequence("up_to", value)).transpose()?;
        let mut fields = fields.iter().filter(|(name, _)| *name != "up_to");
        let (Some((name, value)), None) = (fields.next(), fields.next()) else {
            return Err(refused("`seq`, `unit` and `all`: one of them, and one only".into()));
        };
        match name.as_str() {
            "seq" if up_to.is_some() => Err(refused("`up_to` goes with `unit` or `all`".into())),
            "seq" => sequence("seq", value).map(Asked::One),
            "unit" => value
                .as_str()
                .filter(|unit| !unit.is_empty())
                .map(|unit| Asked::Unit(unit.to_string(), up_to))
                .ok_or_else(|| refused("`unit` is a unit's name".into())),
            _ => (value == &Value::Bool(true)).then_some(Asked::All(up_to)).ok_or_else(|| refused("`all` is true".into())),
        }
    }

    fn seq(&self) -> Option<u64> {
        match self {
            Asked::One(seq) => Some(*seq),
            _ => None,
        }
    }

    fn unit(&self) -> Option<&str> {
        match self {
            Asked::Unit(unit, _) => Some(unit),
            _ => None,
        }
    }

    fn up_to(&self) -> Option<u64> {
        match self {
            Asked::Unit(_, up_to) | Asked::All(up_to) => *up_to,
            Asked::One(_) => None,
        }
    }

    /// The last sequence a request on several letters touches, of a queue that
    /// ends at `last`: a letter that came after `up_to` stays.
    fn until(&self, last: u64) -> u64 {
        self.up_to().map_or(last, |up_to| up_to.min(last))
    }
}

/// Record a replay or a purge, best-effort like the live-promote path: a purge
/// in particular leaves no other trace. `said` is what became of the letters.
/// What takes them one by one records that it begins, with how many it chose,
/// and what it did once it ends: a process that is killed leaves the first.
fn dlq_audit(js: &bus::JetStream, kind: &str, actor: &str, asked: &Asked, said: Value) {
    let unit = asked.unit();
    let mut record = json!({"ts": now_secs(), "actor": actor, "kind": kind, "unit": unit, "seq": asked.seq()});
    if let Some(up_to) = asked.up_to() {
        record["up_to"] = json!(up_to);
    }
    if let (Some(record), Value::Object(said)) = (record.as_object_mut(), said) {
        record.extend(said);
    }
    if let Err(e) = connectors::to_audit(js, unit.unwrap_or("dlq"), &record) {
        eprintln!("[vejas] {kind}: audit not written: {e}");
    }
}

/// The order a replay sends letters back in, from each one's `original_seq`
/// and sequence: the order their events came on the bus, so that a flow that
/// takes its messages one by one runs them as they first came, whatever order
/// they died in. By the message that died (the first one's when a replay died
/// again); the letters that name none (an emit's, or one written before) come
/// after, in the order they died.
pub(crate) fn in_bus_order(mut letters: Vec<(Option<u64>, u64)>) -> Vec<u64> {
    letters.sort_by_key(|&(original, seq)| (original.unwrap_or(u64::MAX), seq));
    letters.into_iter().map(|(_, seq)| seq).collect()
}

/// What a replay reads of a letter.
struct Parked {
    subject: String,
    payload: Vec<u8>,
    // The trace the letter died in (ADR-0034): the replay continues it.
    died_in: Option<trace::Context>,
    // The message that died: the replay names it, the same event.
    original: Option<u64>,
    // When its event arrived, in milliseconds: the replay says it.
    received: Option<i64>,
    // The unit it died in: the replay is for it alone.
    unit: String,
    version: String,
    // The durable it read the message with; none in a letter written before.
    consumer: Option<String>,
    // An emit a stream refused: its replay is for every reader of the subject.
    emit: bool,
    // The letter does not hold the message whole: it can be read, not replayed.
    cut: bool,
    // It never held it: the source left the message where it came from.
    unkept: bool,
    // The key, headers, time and id the message came with (ADR-0042).
    carried: vejas_connector::Envelope,
}

fn parked(says: &Value) -> Result<Parked, String> {
    let text = |field: &str| says[field].as_str().unwrap_or("").to_string();
    Ok(Parked {
        subject: text("original_subject"),
        payload: match says["payload_base64"].as_str() {
            Some(bytes) => STANDARD.decode(bytes).map_err(|e| format!("the letter's bytes cannot be read ({e}). Discard it."))?,
            None => text("payload").into_bytes(),
        },
        died_in: says["traceparent"].as_str().and_then(|tp| trace::Context::parse(tp, says["tracestate"].as_str())),
        original: says["original_seq"].as_u64(),
        // a letter that says none was written with the second it was stored
        received: says["received"]
            .as_str()
            .and_then(vejas_connector::envelope::rfc3339_millis)
            .or_else(|| says["first_seen"].as_i64().and_then(|seconds| seconds.checked_mul(1000))),
        unit: text("unit"),
        version: text("version"),
        consumer: says["consumer"].as_str().map(str::to_string),
        emit: says["emit"].as_bool().unwrap_or(false),
        cut: says["cut"].as_bool().unwrap_or(false),
        unkept: says["from"].is_object(),
        carried: vejas_connector::Envelope::from_kept(&says["carried"]),
    })
}

/// Why a letter cannot be replayed as it is, when it cannot.
fn not_replayable(letter: &Parked, seq: u64, units: &HashSet<String>) -> Option<String> {
    let Parked { subject, payload, original, unit, emit, cut, unkept, .. } = letter;
    // An alert goes only where the runtime publishes: under its root.
    if let Some(Err(why)) = emit.then(|| vejas_connector::subject::own(vejas_connector::subject::root(), subject)) {
        return Some(format!("seq {seq}: {why}. Discard it, or publish its payload by hand."));
    }
    if subject.is_empty() {
        return Some(format!("seq {seq}: the letter names no subject. Discard it."));
    }
    if *unkept && payload.is_empty() {
        // a message the bus refused for good at a source: the broker
        // kept it, in the dead-letter exchange of its queue if it has one
        return Some(format!(
            "seq {seq}: the letter holds no payload: the bus refused the message for good where it came in, and its source left it with its broker. Discard the letter."
        ));
    }
    if *cut {
        let kept = match original {
            Some(n) => format!(" The message that died stays in the stream as sequence {n} until its retention removes it."),
            None => String::new(),
        };
        return Some(format!(
            "seq {seq}: the letter holds only a part of a message too large to keep whole, so a replay would send another event.{kept} Discard the letter."
        ));
    }
    // An emit a stream refused is for every reader of its subject: no unit
    // or consumer of its own to check.
    if !emit && !units.contains(unit) {
        return Some(if unit.is_empty() {
            format!("seq {seq}: the letter names no unit. Discard it, or publish its payload by hand.")
        } else {
            format!("seq {seq}: no unit {unit} to take it. Restore the unit, or discard the letter.")
        });
    }
    None
}

/// A unit that is on its way and has not named what it reads.
#[derive(Debug, PartialEq)]
struct YetToSay;

/// Whether a unit with this status, and these subjects, has yet to say what it
/// reads: it was just loaded, or is starting again.
fn yet_to_say(status: &str, reads: &[String]) -> bool {
    reads.is_empty() && ["starting", "waiting", "running"].iter().any(|start| status.starts_with(start))
}

/// The subjects a unit reads, from `look`: its status and subjects, None when
/// this runtime runs no unit of that name. While it has yet to say them, it is
/// looked at again every 50 ms, for what is left of `patience` and while
/// `goes_on`. None: it names none, and will not for now.
fn said_reads(
    mut look: impl FnMut() -> Option<(String, Vec<String>)>,
    patience: &mut Duration,
    goes_on: impl Fn() -> bool,
) -> Result<Option<Vec<String>>, YetToSay> {
    loop {
        let Some((status, reads)) = look() else { return Ok(None) };
        if !yet_to_say(&status, &reads) {
            return Ok(Some(reads).filter(|reads| !reads.is_empty()));
        }
        if patience.is_zero() || !goes_on() {
            return Err(YetToSay);
        }
        let pause = Duration::from_millis(50).min(*patience);
        thread::sleep(pause);
        *patience -= pause;
    }
}

/// An error when a consumer of the unit that is asked about, as `own` tells
/// from its name, is missing from the list: a person asks again.
fn whole_for(stream: &str, listed: &bus::ConsumerList, own: impl Fn(&str) -> bool) -> Result<(), String> {
    let lacking: Vec<&str> = listed.missing.iter().map(String::as_str).filter(|name| own(name)).collect();
    if lacking.is_empty() {
        return Ok(());
    }
    Err(bus::not_whole(stream, &lacking))
}

/// The subjects that the consumers of `unit` read, `read_with` being the one a
/// dead letter names, asked when it has none of them.
fn subjects_read(js: &bus::JetStream, stream: &str, unit: &str, read_with: &str) -> Result<Vec<String>, String> {
    let kind = if unit.starts_with("connector:") { Kind::Connector } else { Kind::Flow };
    let durable = durable_of(&kind, unit);
    let listed = js.consumers(stream)?;
    let place = connectors::places::FILES.known(unit);
    let of_place = durable_of(&kind, &place);
    whole_for(stream, &listed, |name| is_named_after(name, &durable) || is_named_after(name, &of_place))?;
    let all = listed.consumers;
    let mut names: Vec<String> = unit_consumers(&all, unit, &place, &durable)
        .into_iter()
        .map(|consumer| consumer.name)
        .chain(all.iter().filter_map(|c| c["name"].as_str()).filter(|name| vejas_connector::durable::is_of_subject(&durable, name)).map(str::to_string))
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        names.push(read_with.to_string());
    }
    let mut subjects = Vec::new();
    for name in names {
        let filters = js.consumer_filters(stream, &name)?;
        // one with no filter reads all
        if filters.is_empty() {
            subjects.push(">".to_string());
        }
        subjects.extend(filters);
    }
    Ok(subjects)
}

/// `POST /units/start` (ADR-0047): give a flow, a sink or a rule without state
/// what its subjects hold from a place on. The request is
/// `{"unit": …, "from": "first" | {"seq": n} | {"time": RFC 3339}}`.
pub(crate) fn start_unit(body: &Value, actor: &str) -> Result<Value, (u16, String)> {
    let asked = |why: &str| (422, why.to_string());
    let unit = body["unit"].as_str().ok_or_else(|| asked("name the unit: {\"unit\": \"flow:orders\", \"from\": \"first\"}"))?;
    let unread = |why: String| (503, why);
    let js = record_js().map_err(unread)?;
    let stream = &vejas_connector::names::here().stream;
    let detect = unit.starts_with("detect:");
    let kind = if unit.starts_with("connector:") { Kind::Connector } else { Kind::Flow };
    let mut durable = durable_of(&kind, unit);
    let listed = js.consumers(stream).map_err(unread)?;
    // a bridge names its unit after the durable it reads
    let bridge = unit.strip_prefix("connector:").filter(|name| !name.starts_with("flow") && !name.starts_with("detect"));
    let own = |name: &str| is_named_after(name, &durable) || bridge.is_some_and(|bridge| is_named_after(name, bridge));
    whole_for(stream, &listed, own).map_err(unread)?;
    let all = listed.consumers;
    let of = |durable: &str| -> Vec<Value> {
        let theirs = |info: &&Value| {
            let name = info["name"].as_str().unwrap_or_default();
            name == durable
                || vejas_connector::durable::is_of_subject(durable, name)
                || (detect && info["config"]["metadata"]["vejas_unit"] == unit)
        };
        all.iter().filter(theirs).cloned().collect()
    };
    let mut theirs = of(&durable);
    if let Some(bridge) = bridge.filter(|_| theirs.is_empty()) {
        (durable, theirs) = (bridge.to_string(), of(bridge));
    }
    if theirs.is_empty() {
        return Err((404, format!("{unit} has no consumer on {stream}")));
    }
    if detect {
        theirs = without_state(theirs);
        if theirs.is_empty() {
            return Err((409, format!("it keeps a state: {unit} goes on from where its state stands")));
        }
    }
    let state = js.stream_state(stream).map_err(unread)?;
    let from = match (body["from"].as_str(), body["from"]["seq"].as_u64(), body["from"]["time"].as_str()) {
        (Some("first"), None, None) => None,
        (None, Some(seq), None) if (1..=state.last_seq + 1).contains(&seq) => Some(seq),
        (None, None, Some(time)) => {
            let nanos = vejas_connector::envelope::rfc3339_nanos(time).ok_or_else(|| asked("`time` is no RFC 3339 time"))?;
            Some(js.last_stored_by(stream, nanos.saturating_sub(1)).map_err(unread)? + 1)
        }
        _ => {
            return Err(asked(&format!(
                "`from` is \"first\", {{\"seq\": n}} with n from 1 to {}, or {{\"time\": \"2026-12-01T00:00:00Z\"}}",
                state.last_seq + 1
            )))
        }
    };
    let messages = vejas_connector::durable::start_again(&js, stream, unit, &durable, &theirs, from).map_err(unread)?;
    let from = from.unwrap_or_else(|| state.first_seq.max(1));
    let record = json!({"ts": now_secs(), "actor": actor, "kind": "unit-start", "unit": unit, "seq": from, "count": messages});
    if let Err(e) = connectors::to_audit(&js, unit, &record) {
        eprintln!("[vejas] unit-start: audit not written: {e}");
    }
    eprintln!("[vejas] {unit} reads from stream seq {from} on, as asked: {messages} messages wait");
    Ok(json!({"ok": true, "unit": unit, "from": from, "messages": messages}))
}

/// Of the consumers of a rule, those of a version without state: the ones that
/// say its text. A version with state deletes them, so none says that the rule
/// keeps one now. The consumer of its last holding says none and is left alone.
fn without_state(mut theirs: Vec<Value>) -> Vec<Value> {
    theirs.retain(|info| info["config"]["metadata"]["vejas_text"].is_string());
    theirs
}

/// Replay dead letters: re-publish each to its ORIGINAL subject (where the
/// corrected flow reprocesses it), then remove it from the DLQ. Publish-before-
/// delete, so a failed re-inject keeps the dead letter. One, a unit's or all
/// of them ([`Asked`]), in the order their events came ([`in_bus_order`]),
/// read once for that order and once more to send each: one payload is held
/// at a time. A replay goes to the unit whose letter it is, and to no other
/// consumer of the subject (ADR-0015 Amendment C): a letter whose unit is no
/// longer declared stays, as nothing would take its replay; one whose unit was
/// renamed goes to it under its new name. It is published
/// under the letter's own id, so that the stream keeps one copy of two
/// replays of one letter.
pub(crate) fn dlq_replay(root: &Path, registry: &Registry, asked: &Asked, actor: &str) -> Result<Value, String> {
    let (js, letters) = dlq_js()?;
    let filters = letter_filters(asked.unit());
    let order = match asked {
        Asked::One(seq) => vec![*seq],
        _ => {
            let mut order = Vec::new();
            let last = asked.until(js.stream_state(letters)?.last_seq);
            each_letter(&js, letters, &filters, 1, last, |letter| {
                if asked.unit().is_none_or(|unit| letter.says["unit"].as_str() == Some(unit)) {
                    order.push((letter.says["original_seq"].as_u64(), letter.seq));
                }
            })?;
            in_bus_order(order)
        }
    };
    let (mut n, mut errs) = (0u64, Vec::new());
    let mut died_under: BTreeMap<String, u64> = BTreeMap::new();
    // the units declared now: a removed one stays in the registry, stopped
    let units: HashSet<String> = scan_all(root).into_iter().map(|spec| spec.name).collect();
    let stream = names::here().stream.as_str();
    // the subjects of each unit's consumers, read once
    let mut theirs: HashMap<String, Result<Vec<String>, String>> = HashMap::new();
    // the names that units had before, read once where a letter needs them
    let mut learned: Option<Result<(), String>> = None;
    let many = asked.seq().is_none();
    if many {
        dlq_audit(&js, "dlq-replay", actor, asked, json!({"state": "begun", "letters": order.len()}));
    }
    // the process waits for the replay to say where it ended
    let _owing = Owing::new("dlq:replay");
    let mut left = 0;
    // how long the whole call waits for units to say what they read
    let mut patience = Duration::from_secs(5);
    for (at, &s) in order.iter().enumerate() {
        if !RUNNING.load(Ordering::SeqCst) {
            left = order.len() - at;
            break;
        }
        let found = match letter_at(&js, letters, &filters, s) {
            Ok(Some(found)) => found,
            Ok(None) if asked.seq().is_some() => return Err(format!("no letter at seq {s}")),
            Ok(None) => {
                errs.push(format!("seq {s}: no letter there any more"));
                continue;
            }
            Err(e) => {
                errs.push(format!("seq {s}: {e}"));
                continue;
            }
        };
        let mut letter = match parked(&found.says) {
            Ok(letter) => letter,
            Err(e) => {
                errs.push(format!("seq {s}: {e}"));
                continue;
            }
        };
        // the letter of a renamed unit is for the one that it is now, also when
        // a new one has that name since
        if !units.contains(&letter.unit) || !vejas_connector::durable::was_there(&letter.unit, found.stored) {
            if let Err(e) = learned.get_or_insert_with(|| vejas_connector::durable::learn_names(&js, stream)) {
                errs.push(format!("seq {s}: {e}"));
                continue;
            }
        }
        if let Some(unit) = vejas_connector::durable::now_called(&letter.unit, found.stored) {
            letter.unit = unit;
        }
        if let Some(why) = not_replayable(&letter, s, &units) {
            errs.push(why);
            continue;
        }
        let Parked { subject: subj, payload, died_in, original, unit: of_unit, version, consumer, emit, mut carried, received, .. } = letter;
        // A fix that moved the unit to another subject would leave the replay to
        // no one: the other consumers of this one ack it unread. The subjects
        // it reads now are those of the unit this runtime runs, else those of
        // all the unit's consumers.
        if let Some(consumer) = consumer.filter(|_| !emit) {
            let look = || {
                let units = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let state = units.get(&of_unit)?.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                Some((state.status.clone(), state.reads.clone()))
            };
            let filters = match said_reads(look, &mut patience, || RUNNING.load(Ordering::SeqCst)) {
                Ok(Some(reads)) => Ok(reads),
                Ok(None) => theirs.entry(of_unit.clone()).or_insert_with(|| subjects_read(&js, stream, &of_unit, &consumer)).clone(),
                Err(YetToSay) if !RUNNING.load(Ordering::SeqCst) => {
                    left = order.len() - at;
                    break;
                }
                Err(YetToSay) => {
                    errs.push(format!("seq {s}: {of_unit} has just been loaded and has not said yet what it reads. Replay it again in a moment."));
                    continue;
                }
            };
            match filters {
                Ok(f) if f.iter().any(|p| connectors::subject_matches(p, &subj)) => {}
                Ok(_) => {
                    errs.push(format!("seq {s}: {of_unit} no longer reads {subj}. Discard the letter, or publish its payload where it reads now."));
                    continue;
                }
                Err(e) => {
                    errs.push(format!("seq {s}: {of_unit} has no consumer to take it ({e}). Start the unit, then replay."));
                    continue;
                }
            }
        }
        let hop = trace::Hop::begin(died_in);
        let start_nanos = metrics::now_nanos();
        // The message goes back as it came, its key, headers, time and id with
        // it (ADR-0042, point 5), under the letter's own id: the stream stored
        // the message's, and would drop a replay under it as a duplicate
        // within its window. A refused emit keeps its id: it was never stored.
        let letter_id = format!("dlq:{letters}:{s}:{}", found.stored.unwrap_or(0) / 1_000_000);
        let published = if emit {
            if carried.id.is_none() {
                carried.id = Some(letter_id);
            }
            js.publish_answered(&subj, &payload, &hop.context(), &carried).map_err(|refusal| refusal.error)
        } else {
            js.publish_replay_with(&subj, &payload, &hop.context(), &of_unit, (original, received), &carried, &letter_id)
        };
        if metrics::wants(hop.sampled, published.is_err()) {
            let span = metrics::Span::hop(&hop, metrics::Kind::Producer, "dlq:replay", start_nanos)
                .messaging("send", &subj)
                .attr("vejas.dlq.seq", s);
            let span = if version.is_empty() { span } else { span.attr("vejas.dlq.died_under", version.as_str()) };
            record::end(
                match &published {
                    Ok(_) => span,
                    Err(e) => span.failed(e.clone()),
                },
                record::Extras::new().emits(vec![subj.clone()]).input(&payload).envelope(Some(carried.clone())),
            );
        }
        match published {
            Ok(stored) if stored.duplicate => {
                // it was sent: the letter goes, if the other replay left it
                let _ = take_away(&js, letters, s, bus::Erase::AsItIs);
                errs.push(format!("seq {s}: another replay has just sent it"));
            }
            Ok(_) => {
                n += 1;
                if !version.is_empty() {
                    *died_under.entry(version).or_default() += 1;
                }
                if let Err(e) = take_away(&js, letters, s, bus::Erase::AsItIs) {
                    // gone already is as good as removed
                    if !matches!(letter_at(&js, letters, &filters, s), Ok(None)) {
                        errs.push(format!("seq {s}: sent again, but the letter is still there ({e}): discard it, a second replay would run it twice"));
                    }
                }
            }
            Err(e) => errs.push(format!("seq {s}: {e}")),
        }
    }
    let mut said = json!({"count": n});
    if many {
        said["state"] = "done".into();
    }
    if !died_under.is_empty() {
        said["died_under"] = json!(died_under);
    }
    dlq_audit(&js, "dlq-replay", actor, asked, said);
    let mut answer = json!({"replayed": n, "errors": errs});
    if left > 0 {
        answer["left"] = left.into();
    }
    Ok(answer)
}

/// Delete a letter that was replayed or discarded: the queue did not drop it.
/// What a replayed one holds is on its stream again; a discarded one may go for
/// what it holds, and is written over.
fn take_away(js: &bus::JetStream, stream: &str, seq: u64, disk: bus::Erase) -> Result<(), String> {
    js.delete_message(stream, seq, disk)?;
    dlq_gauge::took(1);
    Ok(())
}

/// Whether `unit` is one of the units `declared`, and none of the others has
/// its letters on the same subject. Two flows, two detects or two sinks never
/// do (`durable_clashes`); two sources can, `a.b` and `a_b`.
fn subject_is_its_own<'a>(unit: &str, declared: impl Iterator<Item = &'a str>) -> bool {
    let token = connectors::dlq_unit_token(unit);
    let mut found = false;
    let alone = declared.into_iter().filter(|name| connectors::dlq_unit_token(name) == token).all(|name| {
        found = true;
        name == unit
    });
    found && alone
}

/// Discard dead letters without replaying: one, a unit's or all of them
/// ([`Asked`]). A declared unit with a subject of its own has it purged by
/// the stream at once; any other unit's letters are told apart one by one.
pub(crate) fn dlq_purge(root: &Path, asked: &Asked, actor: &str) -> Result<Value, String> {
    let (js, stream) = dlq_js()?;
    let filters = letter_filters(asked.unit());
    let by_subject = match asked {
        Asked::All(_) => true,
        Asked::Unit(unit, _) => subject_is_its_own(unit, scan_all(root).iter().map(|spec| spec.name.as_str())),
        Asked::One(_) => false,
    };
    let mut n = 0u64;
    let mut one_by_one = false;
    if by_subject {
        // a purge is told the first sequence to keep
        let keep_from = asked.up_to().map(|up_to| up_to.saturating_add(1));
        for filter in &filters {
            let purged = js.purge_subjects(stream, filter, keep_from)?;
            dlq_gauge::took(purged);
            n += purged;
        }
    } else if let Asked::One(seq) = asked {
        letter_at(&js, stream, &filters, *seq)?.ok_or_else(|| format!("no letter at seq {seq}"))?;
        take_away(&js, stream, *seq, bus::Erase::WrittenOver)?;
        n = 1;
    } else {
        let last = asked.until(js.stream_state(stream)?.last_seq);
        let mut chosen = Vec::new();
        each_letter(&js, stream, &filters, 1, last, |letter| {
            if letter.says["unit"].as_str() == asked.unit() {
                chosen.push(letter.seq);
            }
        })?;
        one_by_one = true;
        dlq_audit(&js, "dlq-purge", actor, asked, json!({"state": "begun", "letters": chosen.len()}));
        n = chosen.into_iter().filter(|&seq| take_away(&js, stream, seq, bus::Erase::WrittenOver).is_ok()).count() as u64;
    }
    let mut said = json!({"count": n});
    if one_by_one {
        said["state"] = "done".into();
    }
    dlq_audit(&js, "dlq-purge", actor, asked, said);
    Ok(json!({"purged": n}))
}

// ───────────────────────── http ─────────────────────────

// ───────────────────────── MCP server ─────────────────────────
//
// The runtime IS the MCP server: JSON-RPC 2.0 over POST /mcp. The whole
// platform is drivable by any agent — inspect, edit, generate, run — and a
// flow/service that declares `tool "..."` is exposed as a first-class MCP tool
// (call it, it runs on the arguments and returns its emits). New tools are
// added by writing new flows; the MCP surface grows with the platform.

/// Curate a golden test from a real processed event (candidate 4.4): take the
/// event a flow actually handled (from the trace ring), re-run the flow on it to
/// capture what it ACTUALLY emitted — that is the contract, "real traffic becomes
/// the test" — and write a golden case under tests/vjs/. The generated name is
/// prefixed `curated_` so it never collides with the hand-written NN_ cases.
pub(crate) fn golden_from_event(root: &Path, flow_unit: &str, seq: u64, ts: Option<u64>) -> Result<Value, Refused> {
    // the stored input for this flow+seq: the ring keeps the event's bytes,
    // or says where the stream holds them
    let entry = ring().unit(flow_unit).find(|e| e.seq == seq).cloned();
    let none = "no stored event for that flow/seq (ring rotated, or a non-JSON event)";
    // a runtime started again gives the places to other events
    if ts.is_some_and(|ts| entry.as_ref().is_none_or(|e| e.ts != ts)) {
        return Err(Refused(409, "this event is no longer kept: nothing was saved".into()));
    }
    let (event, came) = {
        let entry = entry.ok_or(none)?;
        let data = entry.event_bytes()?.ok_or(none)?;
        (Message::of(&data).event().clone(), entry.received())
    };
    // map the unit back to its flow file (repo-relative)
    let file = vjs_files(root)
        .into_iter()
        .map(|(p, _)| p)
        .find(|p| flow_proc_name(root, p) == flow_unit)
        .ok_or("flow not found for that unit")?;
    let rel = file
        .strip_prefix(root)
        .unwrap_or(&file)
        .to_string_lossy()
        .to_string();
    // the case goes into the repository: a credential of the event does not,
    // and the run it records reads the event as every shadow run does
    let flow = versions::on_file(&file)?;
    let prog = flow.prog.clone()?;
    let (event, hidden) = shadow_input(&event, &record::shown(), &vjs::event_reads(&prog));
    // re-run to capture the real emits and answer (deterministic — the flow is pure),
    // with their options; the ring keeps no envelope, so the run is given an
    // empty one, as the case's run will be
    let came = came.unwrap_or_else(now_millis);
    let Shown { emits: expect_emits, respond, received } = shown_emits(root, &file, &flow, &event, None, came)?;
    let stem = file
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let mut case = json!({ "flow": rel, "input": event, "expect_emits": expect_emits });
    if let Some(respond) = respond {
        case["expect_respond"] = respond;
    }
    if let Some(at) = received {
        case["received"] = vjs::instant_text(at)?.into();
    }
    let dir = root.join("tests").join("vjs");
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let body = serde_json::to_string_pretty(&case).unwrap_or_default();
    let name = new_case(&dir, &stem, seq, &body)?;
    Ok(with_hidden(json!({"ok": true, "case": name, "flow": rel, "expect_emits": expect_emits.len()}), hidden))
}

/// A golden case in a file of its own: `curated_<stem>_<n>.json`, the first
/// number from `from` that no case has, so that none replaces another.
fn new_case(dir: &Path, stem: &str, from: u64, body: &str) -> Result<String, String> {
    use std::io::Write;
    for n in from.. {
        let name = format!("curated_{stem}_{n}.json");
        match fs::OpenOptions::new().write(true).create_new(true).open(dir.join(&name)) {
            Ok(mut file) => return file.write_all(body.as_bytes()).map(|()| name).map_err(|e| e.to_string()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("no number is free for this case".into())
}

#[cfg(test)]
mod tests {
    /// A replay says when the event arrived: what the letter says, and for a
    /// letter that has no such field, the second its message was stored.
    #[test]
    fn a_letter_says_when_its_event_arrived() {
        let received = |letter: serde_json::Value| parked(&letter).unwrap().received;
        let both = json!({"received": "2027-01-01T00:39:12.123Z", "first_seen": 1_798_763_999u64});
        assert_eq!(received(both), Some(1_798_763_952_123));
        assert_eq!(received(json!({"first_seen": 1_798_763_952u64})), Some(1_798_763_952_000));
        assert_eq!(received(json!({})), None);
    }

    #[test]
    fn a_unit_that_was_just_loaded_is_waited_for_until_it_says_what_it_reads() {
        for status in ["starting", "waiting", "running", "running (exec-sink, leader)"] {
            assert!(yet_to_say(status, &[]), "{status}");
            assert!(!yet_to_say(status, &["vx.a".into()]), "{status}");
        }
        for status in ["stopped", "failed", "restarting", "standby", "standby (nats)", "serving (api)", "held", "rebuilding"] {
            assert!(!yet_to_say(status, &[]), "{status}");
        }
        let unit = |status: &str, reads: &[&str]| Some((status.to_string(), reads.iter().map(|r| r.to_string()).collect::<Vec<_>>()));
        // it says it at the third look
        let mut looks = 0;
        let late = || {
            looks += 1;
            if looks < 3 { unit("starting", &[]) } else { unit("running", &["vx.b"]) }
        };
        let mut patience = Duration::from_secs(5);
        assert_eq!(said_reads(late, &mut patience, || true), Ok(Some(vec!["vx.b".into()])));
        assert_eq!(patience, Duration::from_millis(4900));
        // one that never says it takes what is left, and no more
        let mut patience = Duration::from_millis(60);
        assert_eq!(said_reads(|| unit("waiting", &[]), &mut patience, || true), Err(YetToSay));
        assert_eq!(patience, Duration::ZERO);
        // a stop ends the wait
        let mut patience = Duration::from_secs(5);
        assert_eq!(said_reads(|| unit("starting", &[]), &mut patience, || false), Err(YetToSay));
        assert_eq!(patience, Duration::from_secs(5));
        assert_eq!(said_reads(|| unit("failed", &[]), &mut patience, || true), Ok(None));
        assert_eq!(said_reads(|| None, &mut patience, || true), Ok(None));
    }

    #[test]
    fn a_rule_that_keeps_no_state_starts_again_the_consumers_that_say_its_text() {
        let holding = serde_json::json!({"name": "detect-r-1-x", "config": {"metadata": {"vejas_unit": "detect:r"}}});
        let text = serde_json::json!({"name": "detect_r", "config": {"metadata": {"vejas_text": "0 detect:r"}}});
        let left = super::without_state(vec![holding.clone(), text.clone()]);
        assert_eq!(left, [text]);
        assert!(super::without_state(vec![holding]).is_empty(), "it keeps a state");
    }

    use super::*;

    #[test]
    fn a_case_saved_as_a_test_keeps_its_file() {
        let dir = std::env::temp_dir().join(format!("vejas-cases-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(new_case(&dir, "route", 0, "one"), Ok("curated_route_0.json".into()));
        assert_eq!(new_case(&dir, "route", 0, "two"), Ok("curated_route_1.json".into()));
        assert_eq!(fs::read_to_string(dir.join("curated_route_0.json")).unwrap(), "one");
        fs::remove_dir_all(&dir).unwrap();
    }

    /// The letter of `payload` as it is shown, its places those of `held`,
    /// values that the masks of this process do not know.
    fn shown_after(payload: &str, held: &[&str]) -> Value {
        let mut places: Vec<[usize; 2]> = held
            .iter()
            .map(|value| {
                let at = payload.find(value).unwrap();
                [payload[..at].chars().count(), value.chars().count()]
            })
            .collect();
        places.sort_unstable();
        let says = json!({"unit": "flow:a", "payload": payload, "masked": places});
        letter_shown(1, says, &record::shown()).unwrap()
    }

    #[test]
    fn what_a_letter_held_is_taken_out_once_the_rules_on_names_have_read_it() {
        let pair = r#""name":"password","value":"made-up-plain-5""#;
        let number = format!(r#"{{"n":48213975064,{pair}}}"#);
        let masked = r#"{"n":"<secret>","name":"password","value":"<masked>"}"#;
        let shown = shown_after(&number, &["48213975064"]);
        assert_eq!((shown["payload"].as_str(), shown.get("masked")), (Some(masked), None));
        // the same as JSON in a string of JSON
        let inside = json!({"body": number}).to_string();
        assert_eq!(shown_after(&inside, &["48213975064"])["payload"], json!({"body": masked}).to_string());
        // a flag stays, as the masks of now leave one
        let flag = shown_after(&format!(r#"{{"on":false,{pair}}}"#), &["false"]);
        assert_eq!(flag["payload"], r#"{"on":false,"name":"password","value":"<masked>"}"#);
        let escaped = format!(r#"{{"k":"first0part\nsecond0part",{pair}}}"#);
        assert_eq!(
            shown_after(&escaped, &[r"first0part\nsecond0part"])["payload"],
            r#"{"k":"<secret>","name":"password","value":"<masked>"}"#
        );
        // characters are counted, not bytes
        let shown = shown_after(r#"{"a":"é0ld-v4lue","b":"0ld-v4lue"}"#, &["0ld-v4lue"]);
        assert_eq!(shown["payload"], r#"{"a":"é<secret>","b":"<secret>"}"#);
        // what the letter carries beside its payload is read the same way
        let says = json!({"unit": "flow:a", "payload": "id 0ld-v4lue", "masked": [[3, 9]],
            "carried": {"key": "order-0ld-v4lue"}});
        let shown = letter_shown(1, says, &record::shown()).unwrap();
        assert_eq!(shown["payload"], "id <secret>");
        assert_eq!(shown["carried"]["key"], "order-<secret>");
    }

    #[test]
    fn a_letter_past_the_cap_loses_the_start_of_what_it_held() {
        let value = "made-up-0ld-v4lue-of-the-store";
        // the cap falls 12 characters into the value
        let fill = "a ".repeat((record::INPUT_MAX - 12) / 2);
        for payload in [format!("{fill}{value} and more"), format!(r#"{{"k":"{}{value}","n":1}}"#, &fill[6..])] {
            let shown = shown_after(&payload, &[value]);
            let text = shown["payload"].as_str().unwrap();
            assert!(!text.contains("made-up") && text.ends_with('…'), "{}", &text[text.len() - 60..]);
        }
    }

    #[test]
    fn a_letter_whose_places_name_nothing_reads_as_it_is() {
        for places in [json!([[2, 9]]), json!([[5, 1], [0, 1], "x"]), json!("x"), json!([])] {
            let says = json!({"unit": "flow:a", "payload": "abcdefg", "masked": places});
            assert_eq!(letter_shown(1, says, &record::shown()).unwrap()["payload"], "abcdefg", "{places}");
        }
        let says = json!({"unit": "flow:a", "payload": "abcdefg", "masked": "whole"});
        assert_eq!(letter_shown(1, says, &record::shown()).unwrap()["payload"], "<secret>");
    }

    #[test]
    fn a_unit_is_purged_by_its_subject_only_when_it_has_it_to_itself() {
        let declared = ["flow:orders", "connector:crm.out", "connector:crm_out"];
        for (unit, own) in [
            ("flow:orders", true),
            ("flow:gone", false),
            ("connector:crm.out", false),
            ("connector:crm_out", false),
            ("flow_orders", false),
        ] {
            assert_eq!(subject_is_its_own(unit, declared.into_iter()), own, "{unit}");
        }
    }

    #[test]
    fn a_letter_is_shown_without_its_bytes() {
        let says = json!({"unit": "flow:a", "payload": "M\u{fffd}ller", "payload_base64": "TfxsbGVy"});
        let shown = letter_shown(3, says, &record::shown()).unwrap();
        assert_eq!((shown["seq"].as_u64(), shown["bytes"].as_u64()), (Some(3), Some(6)));
        assert!(shown.get("payload_base64").is_none(), "{shown}");
        assert_eq!(shown["payload"], "M\u{fffd}ller", "the whole text is not shown as cut");
        assert!(letter_shown(4, Value::Null, &record::shown()).is_none());
    }

    #[test]
    fn a_request_on_letters_names_which_ones() {
        let read = |text: &str| Asked::read(&serde_json::from_str(text).unwrap());
        for (request, named) in [
            (r#"{"seq": 5}"#, Asked::One(5)),
            (r#"{"seq": 5.0}"#, Asked::One(5)),
            (r#"{"seq": "5"}"#, Asked::One(5)),
            (r#"{"unit": "flow:orders"}"#, Asked::Unit("flow:orders".into(), None)),
            (r#"{"all": true}"#, Asked::All(None)),
            (r#"{"all": true, "up_to": 42}"#, Asked::All(Some(42))),
            (r#"{"up_to": 42.0, "unit": "flow:orders"}"#, Asked::Unit("flow:orders".into(), Some(42))),
        ] {
            assert_eq!(read(request), Ok(named), "{request}");
        }
        for (request, said) in [
            ("null", "not an object"),
            ("[]", "not an object"),
            (r#""all""#, "not an object"),
            ("{}", "one of them"),
            (r#"{"seq": 5, "unit": "flow:orders"}"#, "one of them"),
            (r#"{"seq": 5, "all": true}"#, "one of them"),
            (r#"{"flow": "flow:orders"}"#, "\"flow\" is no field"),
            (r#"{"sequence": 5}"#, "\"sequence\" is no field"),
            (r#"{"seq": 5, "flow": "flow:orders"}"#, "\"flow\" is no field"),
            (r#"{"seq": 0}"#, "`seq`"),
            (r#"{"seq": -1}"#, "`seq`"),
            (r#"{"seq": 5.5}"#, "`seq`"),
            (r#"{"seq": "five"}"#, "`seq`"),
            (r#"{"seq": null}"#, "`seq`"),
            (r#"{"unit": ""}"#, "`unit`"),
            (r#"{"unit": 5}"#, "`unit`"),
            (r#"{"all": false}"#, "`all`"),
            (r#"{"all": "true"}"#, "`all`"),
            (r#"{"up_to": 42}"#, "one of them"),
            (r#"{"seq": 5, "up_to": 42}"#, "`up_to` goes with"),
            (r#"{"all": true, "up_to": 0}"#, "`up_to`"),
            (r#"{"all": true, "up_to": null}"#, "`up_to`"),
        ] {
            let why = read(request).expect_err(request);
            assert!(why.contains(said) && why.contains(r#"{"all": true}"#), "{request}: {why}");
        }
    }
}
