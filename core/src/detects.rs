//! The rules' units.

use super::*;
use vejas_connector::environment;
use vejas_connector::subject::{self, covers, meet};

mod attempt;
mod batch;
mod end;
mod letters;
mod position;
mod reader;
mod rebuild;
mod room;
#[cfg(test)]
mod room_tests;
mod silence;
mod start;
mod turn;
use attempt::*;
use batch::*;
use end::*;
use letters::*;
use position::*;
use reader::*;
use rebuild::*;
pub(crate) use room::*;
use silence::*;
use start::*;
use turn::*;

/// What settling a run needs of the flow it ran in.
pub(crate) struct Unit<'a> {
    pub(crate) handle: &'a Handle,
    pub(crate) file: &'a Arc<str>,
    pub(crate) version: &'a Arc<str>,
    pub(crate) overlay_of: Option<&'a Arc<str>>,
    pub(crate) js: &'a bus::JetStream,
    pub(crate) stream: &'a str,
    pub(crate) durable: &'a str,
    pub(crate) memory: &'a memory::Bucket,
    pub(crate) runs: &'a Runs<'a>,
}

/// A message a detect unit's engine took in, and its alerts, held until the
/// batch is confirmed.
pub(crate) struct Alerted {
    msg: bus::Message,
    /// Where its alerts are in the batch.
    emits: std::ops::Range<usize>,
    held: Held,
    /// Its alerts the batch could not hold, already dead letters.
    parked: Vec<String>,
    hop: trace::Hop,
    start_nanos: u128,
    secs: f64,
    observing: bool,
}

/// What names the alerts that a message raised, or that silence raised after
/// it (ADR-0043, point 1). A unit that starts again from its last snapshot
/// reads the message again and raises them again, under the same ids: the
/// stream drops the copies it holds.
pub(crate) struct AlertIds<'a> {
    /// `<stream>:<sequence>` of the message, and `:t` after it for what silence
    /// raised: the id of an alert is `<message>:<number>:<unit>:<hash>`
    /// ([`record::emit_id`]).
    pub(crate) message: String,
    /// When the stream stored it, which the hash holds: a server back without
    /// its last writes gives their sequences to other messages, whose alerts
    /// are no copies.
    stored: Option<i64>,
    unit: &'a str,
    /// How many of its alerts had each hash so far.
    alike: std::collections::HashMap<u64, usize>,
}

impl<'a> AlertIds<'a> {
    /// None with emit ids off, or no stream sequence.
    fn of(msg: &bus::Message, stream: &str, unit: &'a str) -> Option<AlertIds<'a>> {
        let delivery = emit_ids_on().then(|| msg.delivery()).flatten()?;
        Some(AlertIds::at(stream, delivery.message(), delivery.stored, unit))
    }

    /// Of the message at `seq`, stored at `stored`.
    pub(crate) fn at(stream: &str, seq: u64, stored: Option<i64>, unit: &'a str) -> AlertIds<'a> {
        AlertIds { message: format!("{stream}:{seq}"), stored, unit, alike: Default::default() }
    }

    /// Of what silence raises after the last message the engine was fed, the one
    /// at `seq`, stored at `stored`, with the alerts it raised since then in
    /// `alike`. As it runs, the unit raises them while nothing comes; as it
    /// reads its messages again, with the next one: after the same message
    /// both times. (Two alerts alike in every byte, raised one after the other
    /// in the same silence, have one id when a snapshot and a crash come
    /// between them, as the number starts again with the process.)
    pub(crate) fn after(
        stream: &str,
        seq: u64,
        stored: Option<i64>,
        unit: &'a str,
        alike: std::collections::HashMap<u64, usize>,
    ) -> AlertIds<'a> {
        AlertIds { message: format!("{stream}:{seq}:t"), stored, unit, alike }
    }

    /// The id of the message's next alert, with its number and its hash. The
    /// number is its place among those of the message with the same hash, 0
    /// for the first: two alerts alike have two ids, and the order in which
    /// the engine raises the others, which a restore can change, is in none.
    pub(crate) fn next(&mut self, subject: &str, payload: &[u8]) -> (String, usize, u64) {
        let hash = emit_hash(subject, payload, None, self.stored);
        let alike = self.alike.entry(hash).or_insert(0);
        let number = *alike;
        *alike += 1;
        (record::emit_id(&self.message, number, self.unit, hash), number, hash)
    }
}

/// What the batch holds of a run's alerts: where each goes, and when they
/// have ids what those start with, then each one's number and hash (ADR-0043).
#[derive(Default)]
pub(crate) struct Held {
    subjects: Vec<String>,
    ids: Option<String>,
    /// The unit that the ids name: its place (ADR-0047).
    unit: String,
    numbers: Vec<usize>,
    hashes: Vec<u64>,
    stray: Vec<Stray>,
}

/// An alert whose `.to()` computed a subject that nothing is published on: it
/// is not held, and the caller writes its dead letter ([`park_stray`]).
pub(crate) struct Stray {
    subject: String,
    payload: Vec<u8>,
    id: Option<String>,
    error: String,
}

impl Held {
    /// The id of the alert at `n`, when they have ids.
    fn id(&self, n: usize) -> Option<String> {
        let (number, hash) = self.numbers.get(n).zip(self.hashes.get(n))?;
        Some(record::emit_id(self.ids.as_deref()?, *number, &self.unit, *hash))
    }

    /// What the trace record says of the alerts' ids, with the places of the
    /// `copies` the stream dropped. None when they have none.
    /// `name` is the unit's own, as its span says it.
    fn options(&mut self, name: &str, copies: Vec<usize>) -> Option<record::EmitOptions> {
        let ids = self.ids.take()?;
        Some(record::EmitOptions {
            ids: Some(ids),
            unit: (self.unit != name).then(|| std::mem::take(&mut self.unit)),
            numbers: std::mem::take(&mut self.numbers),
            hashes: std::mem::take(&mut self.hashes),
            duplicates: copies,
            count: self.subjects.len(),
            options: Vec::new(),
        })
    }
}

/// Hold the alerts of one run of a detect unit in the batch, under their
/// `ids` unless a timer raised them. They leave all together or not at all
/// (ADR-0032): the first one the batch will not hold, a payload over the
/// server's limit, takes the others back out, and is the error. One whose
/// computed topic is not under the root is set aside alone (`Held::stray`).
pub(crate) fn hold_alerts(
    outbox: &mut bus::Batch,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    carried: &trace::Context,
    mut ids: Option<&mut AlertIds>,
) -> Result<Held, String> {
    let first = outbox.held();
    // what the numbers were before, for the letters of a run that does not
    // leave (`park_run`); empty for a message's, which allocates nothing
    let before = ids.as_ref().map(|ids| ids.alike.clone());
    let mut all = Held { subjects: Vec::with_capacity(emits.len()), ..Default::default() };
    if let Some(ids) = &ids {
        all.ids = Some(ids.message.clone());
        all.unit = ids.unit.to_string();
    }
    for emit in emits {
        let Named { subject, payload, id } = Named::of(emit, subj_root, stem, &mut ids);
        // a topic the program writes is judged at load (`under_the_root`)
        if emit.sink.as_ref().is_some_and(|sink| sink.dynamic_topic) {
            if let Err(why) = subject::own(subj_root, &subject) {
                let error = format!("publish {why}");
                all.stray.push(Stray { subject, payload, id: id.map(|(id, ..)| id), error });
                continue;
            }
        }
        let held = match id {
            None => outbox.publish_traced(&subject, payload, carried),
            Some((id, number, hash)) => {
                all.numbers.push(number);
                all.hashes.push(hash);
                let envelope = vejas_connector::Envelope { id: Some(id), ..Default::default() };
                outbox.publish_with(&subject, payload, carried, &envelope)
            }
        };
        if let Err(e) = held {
            outbox.rollback(first);
            if let (Some(ids), Some(before)) = (ids, before) {
                ids.alike = before;
            }
            return Err(format!("publish {subject}: {e}"));
        }
        all.subjects.push(subject);
    }
    Ok(all)
}

/// One alert of a run as it is sent: where to, its payload whole, and its id
/// with the id's number and hash, when it has one.
struct Named {
    subject: String,
    payload: Vec<u8>,
    id: Option<(String, usize, u64)>,
}

impl Named {
    fn of(emit: &varpulis_engine::Emit, subj_root: &str, stem: &str, ids: &mut Option<&mut AlertIds>) -> Named {
        let subject = emit_subject(emit, subj_root, stem);
        let payload = emit.to_payload();
        let id = ids.as_mut().map(|ids| ids.next(&subject, &payload));
        Named { subject, payload, id }
    }
}

/// The alerts of a run that the batch would not hold: none left, and each is a
/// dead letter under its id, the one too large cut to fit (see
/// `confirm_alerts`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn park_run(
    js: &bus::JetStream,
    unit: &str,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    error: &str,
    version: &str,
    carried: &trace::Context,
    mut ids: Option<&mut AlertIds>,
) -> Result<(), String> {
    for emit in emits {
        let Named { subject, payload, id } = Named::of(emit, subj_root, stem, &mut ids);
        let id = id.as_ref().map(|(id, ..)| id.as_str());
        alert_letter(js, unit, version, &subject, &payload, error, Some(carried), id)?;
    }
    eprintln!("[vejas] {unit}: {error}: none of the run's {} alerts left, each is a dead letter", emits.len());
    Ok(())
}

/// The letters of the alerts of a run that [`hold_alerts`] set aside, each
/// with its own reason, which are given back for the run's record.
pub(crate) fn park_stray(
    js: &bus::JetStream,
    unit: &str,
    held: &mut Held,
    version: &str,
    carried: &trace::Context,
) -> Result<Vec<String>, String> {
    let mut said = Vec::new();
    for Stray { subject, payload, id, error } in std::mem::take(&mut held.stray) {
        alert_letter(js, unit, version, &subject, &payload, &error, Some(carried), id.as_deref())?;
        eprintln!("[vejas] {unit}: {error}: the alert is a dead letter");
        said.push(error);
    }
    Ok(said)
}

/// The dead letter of one alert, whose replay publishes it where it was going.
/// Under the alert's `id`, a run that raises it again writes no second one.
/// An error means that it is not kept.
#[allow(clippy::too_many_arguments)]
fn alert_letter(
    js: &bus::JetStream,
    unit: &str,
    version: &str,
    subject: &str,
    payload: &[u8],
    error: &str,
    trace: Option<&trace::Context>,
    id: Option<&str>,
) -> Result<(), String> {
    let died = connectors::Died {
        unit,
        subject,
        attempts: 1,
        error,
        payload,
        version,
        trace,
        message: None,
        consumer: "",
        stored: None,
        received: None,
        carried: &Default::default(),
    };
    let written = match id {
        Some(id) => connectors::emit_to_dlq_once(js, &died, id),
        None => connectors::emit_to_dlq(js, &died).map(|()| true),
    }
    .map_err(|de| format!("{error}, and its dead letter failed: {de} (the unit starts again)"))?;
    if written {
        metrics::inc_dead_letter(unit);
    }
    Ok(())
}

/// Confirm the alerts of a detect unit's batch. A message its engine has
/// taken in must not come back to it, where it would count twice, so an alert
/// is never sent again by delivering its message again. One the stream refuses
/// is a dead letter of its own (ADR-0015), whose replay publishes it where it
/// was going, and its message is acked. One the stream dropped for a copy of
/// one it holds is stored: an earlier run of its message raised it. An error
/// means the batch is not confirmed, or a refused alert could not be kept: the
/// unit starts again, with a new engine, and its messages come back to it. A
/// unit with a snapshot replays from it and sends the alerts again, under the
/// ids they had (ADR-0043): the stream drops those it stored within its
/// duplicate window (at least once past it, ADR-0031). One whose program keeps
/// state without a store starts empty, as after any crash.
///
/// Alerts the stream refuses for the state of the bus, full or with no
/// leader, are sent again until it stores them ([`Waiter::wait`]): the unit
/// holds meanwhile, and their messages are acked only then. `about` tells
/// what sends one again as it was; with no `waiter`, they are letters too.
pub(crate) fn confirm_alerts(
    outbox: &mut bus::Batch,
    js: &bus::JetStream,
    unit: &str,
    version: &str,
    about: impl Fn(usize) -> Option<About>,
    waiter: Option<&Waiter>,
) -> Result<Confirmed, String> {
    let answered = outbox
        .confirm_answered()
        .map_err(|e| format!("flush before ack failed: {e} (the unit starts again)"))?;
    let mut parked = Vec::with_capacity(answered.refused.len());
    let mut waiting = Vec::new();
    for r in answered.refused {
        let about = about(r.index);
        if let (true, Some(_), Some(about)) = (r.of_the_bus, waiter, &about) {
            waiting.push((About { trace: about.trace.clone(), id: about.id.clone(), message: about.message.clone() }, r));
            continue;
        }
        let error = format!("publish {}: {}", r.subject, r.error);
        let (trace, id) = (about.as_ref().map(|a| &a.trace), about.as_ref().and_then(|a| a.id.as_deref()));
        alert_letter(js, unit, version, &r.subject, &r.payload, &error, trace, id)?;
        eprintln!("[vejas] {unit}: {error}: the alert is a dead letter");
        parked.push((r.index, error));
    }
    if !answered.duplicates.is_empty() {
        metrics::inc_emit_duplicates(unit, answered.duplicates.len() as u64);
    }
    let mut duplicates = answered.duplicates;
    if let (false, Some(waiter)) = (waiting.is_empty(), waiter) {
        let waited = waiter.wait(outbox, waiting)?;
        duplicates.extend(waited.duplicates);
        parked.extend(waited.parked);
    }
    Ok(Confirmed { parked, duplicates })
}

/// The alerts of a confirmed batch that the stream did not store now, by their
/// place in the batch.
pub(crate) struct Confirmed {
    /// Those it refused, each a dead letter, with the refusal.
    parked: Vec<(usize, String)>,
    /// Those it holds already, by their id (ADR-0043).
    duplicates: Vec<usize>,
}

impl Confirmed {
    /// Of a run's alerts, `emits`, the places of those the stream held
    /// already: the run raised them before.
    fn copies(&self, emits: &std::ops::Range<usize>) -> Vec<usize> {
        self.duplicates.iter().filter(|index| emits.contains(index)).map(|index| index - emits.start).collect()
    }
}

/// What names a detect unit in its default subject: its package and itself,
/// `<package>.<unit>`, or `<unit>` outside a package.
pub(crate) fn subject_stem(unit: &str) -> String {
    unit.split_once(':').map_or(unit, |(_, named)| named).replace(':', ".")
}

/// Where a detect unit publishes an emit: the subject its `.to()` names, else
/// `<root>.detect.<unit>.<stream>`, `<unit>` as [`subject_stem`] gives it.
pub(crate) fn emit_subject(emit: &varpulis_engine::Emit, subj_root: &str, stem: &str) -> String {
    emit.sink
        .as_ref()
        .and_then(|s| s.topic.clone())
        .unwrap_or_else(|| format!("{subj_root}.detect.{stem}.{}", emit.stream))
}

/// The alerts of a run with no message in hand, from the batch that holds
/// them to the bus's answer: what silence closed (`detects::silence`), or the
/// timers that came due. Each such run starts a trace of its own, and its
/// alerts take the path of a message's: held, confirmed, a dead letter when
/// refused. Those of a timer have no id, as no message names them: a crash
/// before the next snapshot raises them again, and the stream stores them
/// again.
pub(crate) struct Unprompted {
    timer: bool,
    /// How many alerts it raised, and where those that the batch holds are.
    raised: u64,
    emits: std::ops::Range<usize>,
    held: Held,
    /// Why the batch holds none of them: each is a dead letter already.
    parked: Option<String>,
    hop: trace::Hop,
    start_nanos: u128,
    secs: f64,
}

impl Unprompted {
    /// Hold the alerts of such a run in the batch: a timer's when they have no
    /// `ids` to be given.
    fn hold(
        outbox: &mut bus::Batch,
        unit: &Attempt,
        emits: &[varpulis_engine::Emit],
        mut ids: Option<&mut AlertIds>,
        timer: bool,
    ) -> Result<Unprompted, String> {
        let Attempt { handle, js, subj_root, stem, version, .. } = *unit;
        let hop = trace::Hop::begin(None);
        let carried = hop.context();
        let (start_nanos, began) = (metrics::now_nanos(), Instant::now());
        let first = outbox.held();
        let (held, parked) = match hold_alerts(outbox, emits, subj_root, stem, &carried, ids.as_deref_mut()) {
            Ok(mut held) => {
                let stray = park_stray(js, &handle.spec.name, &mut held, version, &carried)?;
                (held, stray.into_iter().next())
            }
            Err(error) => {
                park_run(js, &handle.spec.name, emits, subj_root, stem, &error, version, &carried, ids)?;
                (Held::default(), Some(error))
            }
        };
        let secs = began.elapsed().as_secs_f64();
        Ok(Unprompted { timer, raised: emits.len() as u64, emits: first..outbox.held(), held, parked, hop, start_nanos, secs })
    }

    /// Confirm them now, with no message behind them to ack.
    fn publish(self, outbox: &mut bus::Batch, unit: &Attempt) -> Result<(), String> {
        let Attempt { handle, js, version, .. } = *unit;
        // No message to deliver again stands behind them: see `confirm_alerts`.
        let about = |index: usize| {
            Some(About { trace: self.hop.context(), id: self.held.id(index - self.emits.start), message: None })
        };
        let confirmed = confirm_alerts(outbox, js, &handle.spec.name, version, about, Some(&Waiter { unit, messages: &[] }));
        self.settled(unit, confirmed.as_ref());
        confirmed.map(|_| ())
    }

    /// Count them and record their run, once the bus answered for the batch.
    fn settled(mut self, unit: &Attempt, confirmed: Result<&Confirmed, &String>) {
        let Attempt { handle, version, .. } = *unit;
        let name = &handle.spec.name;
        let mut lost = self.parked.take();
        let mut copies = Vec::new();
        if let Ok(confirmed) = confirmed {
            let refused = confirmed.parked.iter().find(|(index, _)| self.emits.contains(index));
            lost = lost.or(refused.map(|(_, e)| e.clone()));
            copies = confirmed.copies(&self.emits);
        }
        let dead = lost.is_some();
        if let Err(e) = confirmed {
            lost = Some(e.clone());
        }
        if self.timer {
            metrics::observe_timer_emits(name, self.raised);
        } else {
            metrics::observe_tick_emits(name, self.raised);
        }
        // its alerts are a hop of the unit, in the ring as a message's are
        let subject = self.held.subjects.first().map_or("", String::as_str);
        record_trace(name, subject, lost.is_none(), lost.clone(), self.held.subjects.clone(), String::new(), None, Some(&self.hop), None);
        // Copies are in the record, sampled or not, as a flow's are.
        if !metrics::wants(self.hop.sampled, lost.is_some() || !copies.is_empty()) {
            return;
        }
        let span = metrics::Span::hop(&self.hop, metrics::Kind::Producer, name, self.start_nanos);
        let span = own_time(span, self.secs, confirmed.is_ok())
            .attr("vejas.flow.version", metrics::Attr::Computed(version.clone()))
            .attr("vejas.emits", self.raised);
        let span = if self.timer { span.attr("vejas.timer", true) } else { span };
        let span = if copies.is_empty() { span } else { span.attr("vejas.emit.duplicates", copies.len() as i64) };
        let span = if dead { span.attr("vejas.dlq", true) } else { span };
        let options = self.held.options(name, copies);
        record::end(
            match lost {
                Some(e) => span.failed(e),
                None => span,
            },
            record::Extras::new().emits(self.held.subjects).options(options),
        );
    }
}

/// The timers' clock in an engine snapshot, if their schedules had started.
pub(crate) fn timer_clock_of(snapshot: &[u8]) -> Option<varpulis_engine::DateTime<varpulis_engine::Utc>> {
    let v: Value = serde_json::from_slice(snapshot).ok()?;
    let ns = v.get("timers")?.get("clock_ns")?.as_i64()?;
    Some(varpulis_engine::DateTime::from_timestamp_nanos(ns))
}

/// A wall clock that stepped back behind the timers' clock: nothing fires
/// until it catches up, by the size of the step. Said once an attempt, on the
/// log and, within the losses' once-a-minute limit, on `<root>.flow.events`.
#[derive(Default)]
pub(crate) struct ClockWatch {
    said: bool,
}

impl ClockWatch {
    fn check(
        &mut self,
        unit: &str,
        clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
        now: varpulis_engine::DateTime<varpulis_engine::Utc>,
        js: &bus::JetStream,
        subj_root: &str,
    ) {
        let Some(step) = clock.filter(|c| now < *c).map(|c| (c - now).num_milliseconds()) else {
            return;
        };
        if self.said {
            return;
        }
        self.said = true;
        eprintln!(
            "[vejas] {unit}: the wall clock is {step} ms behind the timers' clock: \
             no timer fires until it catches up"
        );
        if metrics::clock_step_news(unit) {
            let event = json!({ "transition": "clock_back", "ts": now_secs(), "unit": unit, "step_ms": step });
            if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), serde_json::to_vec(&event).unwrap_or_default()) {
                eprintln!("[vejas] {unit}: clock_back event not published: {e}");
            }
        }
    }
}

/// The time a message's headers give a detect unit's engine (ADR-0044, point
/// 4), from the values of `Vejas-Time` and `Vejas-Time-Source`, read as the
/// connector crate reads every envelope's (`envelope::time_of`):
///
/// - `Vejas-Time` with `Vejas-Time-Source: field` overrides the payload: the
///   operator named that field at the source (kafka-in's `TIME_FIELD`), and
///   the choice wins over the time fields the payload happens to carry;
/// - `Vejas-Time` alone, the record's time, is a fallback: it comes after the
///   payload's time fields and before the time the bus stored the message;
/// - no header, or a value that is not an integer, gives no time: the
///   payload's fields, then the time the bus stored the message. A header
///   never fails a message or makes a dead letter of it;
/// - a record's time below 0 gives none, as kafka-in reads a record's (Kafka
///   writes -1 for no time). A time read from a field counts whatever its
///   sign: it was a time in the payload;
/// - a time outside the engine's clocks, years 1677 to 2262, gives none.
///
/// Who can set them: a flow cannot set `Vejas-Time-Source`, a name of the
/// runtime's that an emit's options refuse at load (`vjs.rs`,
/// `a_literal_options_doc_is_checked_before_the_run`). It can set
/// `Vejas-Time`, an emit's `time`, which is a fallback. Anything that
/// publishes on the bus directly can set both: that is the bus's trust
/// boundary, the one that already lets it publish any event a detect reads.
pub(crate) fn time_hint(time: Option<&str>, source: Option<&str>) -> varpulis_engine::TimeHint {
    use varpulis_engine::{DateTime, TimeHint};
    let hint = match vejas_connector::envelope::time_of(time, source) {
        (Some(ms), true) => DateTime::from_timestamp_millis(ms).map(TimeHint::Override),
        (Some(ms), false) if ms >= 0 => DateTime::from_timestamp_millis(ms).map(TimeHint::Fallback),
        _ => None,
    };
    hint.unwrap_or_default().in_range()
}

/// A detect unit (ADR-0031): a VPL program run by the embedded Varpulis engine.
///
/// One durable pull consumer per unit, over every `.from()` subject, read by
/// one thread into one channel; the engine runs on this thread, in event
/// time, over the stream's order. Emits are published before the messages
/// that caused them are acked (ADR-0002), exactly as a flow's are. An emit
/// whose stream has a `.to(<connector>, topic: "...")` goes to that subject;
/// one without goes to `<subject root>.detect.<unit>.<stream>`, a packaged
/// unit's to `<subject root>.detect.<package>.<unit>.<stream>`.
///
/// Payloads follow the Varpulis connectors' rules: a string `event_type`
/// names the event type, else the `.from()` binding's. An event's time is
/// taken in this order (ADR-0044, point 4), and every `.within()` and window
/// is judged against it, not the clock:
///
/// 1. the message's `Vejas-Time` when its `Vejas-Time-Source` is `field`:
///    the operator named that field at the source (kafka-in's `TIME_FIELD`),
///    and the choice wins over the names a payload happens to use;
/// 2. the first of the payload's `@timestamp`, `ts`, `timestamp`, `UtcTime`
///    and `TimeCreated` that holds a time in its form (the detects page lists
///    the forms);
/// 3. the message's `Vejas-Time`, the record's time, so that a backlog read
///    after an outage keeps its order and spacing;
/// 4. the time the bus stored the message.
///
/// No event is read later than the bus stored it: one stamped by a clock that
/// is ahead is read at the time it was stored.
///
/// A payload whose time fields hold no time in their forms takes the
/// record's time when the message has one, counted in
/// `times_unreadable_replaced`; without one it goes at the latest time the
/// unit has read, marked `@time_unreadable` and counted in
/// `times_unreadable`. [`time_hint`] reads the two headers, and says who can
/// set them. They are stored in the stream with the message, so a replay
/// reads the same times and gives the same alerts.
///
/// The unit's own emits carry no `Vejas-Time` (`hold_alerts` publishes the
/// payload and the trace): a detect that reads another's alerts takes each
/// one's time from its `timestamp`, the time its pattern completed, and an
/// alert marked `@time_unreadable` stays marked.
///
/// State (windows, open sequences) lives in the engine. A unit with state
/// snapshots it and, after a crash, restores the snapshot and replays what
/// was acked since (ADR-0031, points 4 and 5); a stateless one (a
/// threshold, a filter) resumes at its ack floor, as a flow does.
///
/// A panic restarts the unit. One on a message gets that message fed once
/// more, once a snapshot stands for the messages before it, and a second one
/// on it makes it a dead letter; two on the restore of a snapshot drop it
/// ([`PanicGuard`], ADR-0015 Amendment D).
pub(crate) fn supervise_detect(handle: Arc<Handle>, root: PathBuf) {
    let url = vejas_connector::bus_url!();
    let stream = vejas_connector::names::here().stream.clone();
    let subj_root = vejas_connector::names::here().root.clone();
    // Snapshot cadence (ADR-0031 point 4): whichever comes first, at a batch
    // boundary with nothing left for redelivery.
    let snapshot_every = Duration::from_secs(environment::number("VEJAS_SNAPSHOT_SECS"));
    let snapshot_every_acks = environment::number("VEJAS_SNAPSHOT_ACKS");
    // A window whose sources go quiet closes about this long after its end,
    // and an absence about this long after its deadline: once a source has
    // sent nothing for the grace, its event time moves on with the bus's clock
    // (varpulis `Program::set_idle_grace`), told with each message and while
    // the unit has nothing to read (`detects::silence`). 0 turns it off: the
    // unit is then judged in event time alone.
    let idle_grace = match environment::number("VEJAS_IDLE_CLOSE_SECS") {
        0 => None,
        secs => Some(Duration::from_secs(secs)),
    };
    let settings = Settings { url, stream, subj_root, snapshot_every, snapshot_every_acks, idle_grace };
    let mut delay = Duration::from_secs(1);
    // Where the unit panicked, kept across its attempts: a panic unwinds
    // everything an attempt holds.
    let mut guard = PanicGuard::default();
    // the log says the place of a renamed rule once
    let mut told = false;
    'outer: loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        health::run_starts(&handle.spec.name);
        let began = Instant::now();
        // A panic put on a message, and what gives that message back.
        let mut on_message = false;
        let mut give_back: Vec<bus::Keeper> = Vec::new();
        let attempt = caught(|| attempt(&handle, &root, &settings, &mut guard, &mut told));
        let failure = match attempt {
            Ok(Ok(Ended::Stopped)) => break 'outer,
            // no restart and no pause: the next attempt stands by
            Ok(Ok(Ended::LeaseLost)) => {
                set_state(&handle, |st| {
                    st.status = "standby".into();
                    st.consumer = None;
                });
                delay = Duration::from_secs(1);
                continue 'outer;
            }
            // only another text of the file can load: the unit waits for a
            // reload, which stops it
            Ok(Ok(Ended::Refused { why })) => {
                eprintln!("[vejas] {}: {why}", handle.spec.name);
                set_state(&handle, |st| {
                    st.status = "failed".into();
                    st.last_error.say(Some(why));
                });
                while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(200));
                }
                break 'outer;
            }
            Ok(Err(e)) => {
                eprintln!("[vejas] {}: {e}", handle.spec.name);
                e
            }
            Err(text) => {
                // The guard reads what the engine was taking in: the next
                // attempt feeds that message once more, or dead-letters it,
                // or passes it, or rebuilds the state without the snapshot.
                metrics::inc_detect_panic(&handle.spec.name);
                let blame = guard.panicked(&text);
                on_message = match blame {
                    Blame::Message { panics, .. } => (1..=MessageGuard::LIMIT).contains(&panics),
                    Blame::Rebuild { .. } => true,
                    Blame::Restore { .. } | Blame::Elsewhere => false,
                };
                give_back = guard.message.give_back();
                eprintln!("[vejas] {}: {}", handle.spec.name, blame.said(&text));
                format!("panic: {text}")
            }
        };
        set_state(&handle, |st| {
            st.status = "restarting".into();
            st.restarts += 1;
            st.last_error.say(Some(failure));
        });
        // a batch the bus did not confirm starts the unit again: one
        // that ran a while since its last start starts again soon, and so
        // does one that got past a message it could not read
        if began.elapsed() >= Duration::from_secs(60) || std::mem::take(&mut guard.got_past) {
            delay = Duration::from_secs(1);
        }
        // A panic put on a message starts the unit again after a second,
        // with no backoff: the guard bounds its restarts, two for each
        // message. The message in hand goes back to the bus a second after
        // the failure, whatever the pause, and comes back at once rather
        // than after its ack wait (`pause_after`).
        pause_after(&handle, on_message, &mut delay, give_back);
    }
    set_state(&handle, |st| {
        st.status = "stopped".into();
    });
}

/// What one program of a detect unit has lost without an error, each kind
/// the engine counts (`LossCounters`; the detects page lists them all),
/// handed to `/metrics` and `/topology` as deltas, kind by kind through
/// `LossCounters::iter`: two programs of the same unit may
/// overlap for a moment across a reload, and each adds only what it lost
/// itself. Every loss but those of `metrics::COUNTED_ONLY` is also said on
/// the log and as a `losses` event on `<root>.flow.events`: the first, then
/// at most one a minute, and the last one held back is said once the minute
/// has passed.
pub(crate) struct LossWatch {
    last: metrics::Losses,
    flush_at: Option<Instant>,
}

impl LossWatch {
    fn new(unit: &str) -> Self {
        metrics::declare_detect(unit);
        LossWatch { last: metrics::Losses::default(), flush_at: None }
    }

    /// Cheap when nothing moved: one compare of the counters, no lock. A
    /// `Program` does not reload, so its `streams_reset` stays 0: the unit
    /// counts its own (`LossWatch::reset`).
    fn report(&mut self, unit: &str, program: &varpulis_engine::Program, js: &bus::JetStream, subj_root: &str) {
        let cur = program.losses();
        let said = if cur != self.last {
            let delta = cur.zip_with(self.last, u64::saturating_sub);
            self.last = cur;
            metrics::add_losses(unit, delta)
        } else if self.flush_at.is_some_and(|t| Instant::now() >= t) {
            metrics::flush_losses(unit)
        } else {
            return;
        };
        self.news(unit, said, js, subj_root);
    }

    /// What the engine lost so far is counted already: it read again what the
    /// unit had read (`detects::rebuild`).
    fn starts_from(&mut self, program: &varpulis_engine::Program) {
        self.last = program.losses();
    }

    /// `streams` streams start again without what they held: the unit
    /// dropped a snapshot of another version of its program, or one that its
    /// engine does not take back and that the stream does not give back
    /// either (`detects::rebuild`). Or the unit found the bus stream made
    /// again since its snapshot, counted once: it keeps its state and reads
    /// the new stream from its first message, past what the old one held
    /// after the snapshot.
    fn reset(&mut self, unit: &str, streams: u64, js: &bus::JetStream, subj_root: &str) {
        let mut delta = metrics::Losses::default();
        delta.streams_reset = streams;
        let said = metrics::add_losses(unit, delta);
        self.news(unit, said, js, subj_root);
    }

    /// The attempt ends: what the rate limit holds back is said now.
    fn last(&mut self, unit: &str, js: &bus::JetStream, subj_root: &str) {
        self.news(unit, metrics::last_losses(unit), js, subj_root);
    }

    fn news(&mut self, unit: &str, said: metrics::LossNews, js: &bus::JetStream, subj_root: &str) {
        self.flush_at = match said {
            metrics::LossNews::Say(total) => {
                say_losses(unit, total, js, subj_root);
                None
            }
            metrics::LossNews::Later(at) => Some(at),
            metrics::LossNews::Quiet => None,
        };
    }
}

pub(crate) fn say_losses(unit: &str, total: metrics::Losses, js: &bus::JetStream, subj_root: &str) {
    eprintln!("[vejas] {unit}: {}", losses_line(&total));
    let body = serde_json::to_vec(&losses_event(unit, &total)).unwrap_or_default();
    if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), body) {
        eprintln!("[vejas] {unit}: losses event not published: {e}");
    }
}

/// The losses that the once-a-minute limit holds back for a unit that a stop
/// gives up on: its thread, which says them as it ends, has not ended. On the
/// log alone: the stop's time is over, and the bus may not answer.
pub(crate) fn say_losses_given_up(unit: &str) {
    if let metrics::LossNews::Say(total) = metrics::last_losses(unit) {
        eprintln!("[vejas] {unit}: {}", losses_line(&total));
    }
}

/// The `losses` event of a unit on `<root>.flow.events`: each kind the engine
/// counts, with its total, zeros included.
pub(crate) fn losses_event(unit: &str, total: &metrics::Losses) -> Value {
    let mut event = json!({ "transition": "losses", "ts": now_secs(), "unit": unit });
    for (kind, n) in total.iter() {
        event[kind] = json!(n);
    }
    event
}

/// A unit's losses as `/topology` shows them: each kind the engine counts,
/// with its total, zeros included.
pub(crate) fn losses_json(total: &metrics::Losses) -> Value {
    total.iter().map(|(kind, n)| (kind.to_string(), json!(n))).collect()
}

/// The log line of a unit's losses: each kind it lost any of, with its total.
pub(crate) fn losses_line(total: &metrics::Losses) -> String {
    let kinds: Vec<String> = total.iter().filter(|(_, n)| *n > 0).map(|(kind, n)| format!("{kind}={n}")).collect();
    format!(
        "the engine lost without an error, since start: {} (see vejas_detect_losses_total)",
        kinds.join(" ")
    )
}

/// The streams a snapshot holds the state of: each one with a sequence, a
/// window or a join, listed whether it holds anything or not. `None` when the
/// snapshot is not JSON.
pub(crate) fn stateful_streams(state: &[u8]) -> Option<std::collections::BTreeSet<String>> {
    let v = serde_json::from_slice::<serde_json::Value>(state).ok()?;
    Some(
        ["sase_states", "window_states", "join_states"]
            .iter()
            .filter_map(|k| v.get(k).and_then(|m| m.as_object()))
            .flat_map(|m| m.keys().cloned())
            .collect(),
    )
}

/// How many streams start again without what they held when a unit drops
/// `old`, a snapshot of another version of its program: each stream that
/// `program`, the new version, keeps state for and `old` held the state of.
/// A stream the new version no longer declares is not counted, as the engine
/// counts a reload. A snapshot that is not JSON counts every stream the new
/// version keeps state for.
pub(crate) fn reset_streams(old: &[u8], program: &varpulis_engine::Program) -> u64 {
    let new = program.snapshot().ok().and_then(|s| stateful_streams(&s)).unwrap_or_default();
    match stateful_streams(old) {
        Some(old) => new.intersection(&old).count() as u64,
        None => new.len() as u64,
    }
}

/// Whether a snapshot is left and the state read again, for its joins: only
/// when the stream can give all of it back.
pub(crate) fn read_again_for_joins(told: Option<i64>, program: &varpulis_engine::Program) -> bool {
    joins_not_saved(told, program) > 0 && program.reach().is_some()
}

/// How many joins of `program` a snapshot holds empty: v0.8.0 fed none, and
/// its snapshots do not say what their engine had been told.
pub(crate) fn joins_not_saved(told: Option<i64>, program: &varpulis_engine::Program) -> u64 {
    let join = |node: &&varpulis_engine::GraphNode| node.config["source_type"] == "join";
    match told {
        Some(_) => 0,
        None => program.graph().map_or(1, |graph| graph.nodes.iter().filter(join).count() as u64),
    }
}

/// `VEJAS_DETECT_MAX_RUNS`: how many runs a pattern of a detect unit keeps
/// open at once (per partition for a partitioned one). Unset, the engine's
/// default (10 000) holds. At it, runs make room or new ones are not opened,
/// and `runs_dropped` counts those whose matches may be missing.
pub(crate) fn detect_max_runs() -> Option<usize> {
    environment::set("VEJAS_DETECT_MAX_RUNS").map(|n| usize::try_from(n).unwrap_or(usize::MAX))
}

/// How a detect unit's VPL is compiled: its `timer()`s run on the wall clock,
/// which the host owns and drives with `fire_due` (see `supervise_detect`).
pub(crate) fn detect_options() -> varpulis_engine::CompileOptions {
    varpulis_engine::CompileOptions::new().timer_clock(varpulis_engine::TimerClock::Host)
}

/// Compile a detect unit's VPL as the unit runs it.
pub(crate) fn compile_detect(src: &str) -> Result<varpulis_engine::Program, String> {
    let program = varpulis_engine::Program::compile_with(src, &detect_options()).map_err(|e| e.to_string())?;
    under_the_root(&program, subject::root())?;
    let sources: Vec<(String, String)> =
        program.sources().iter().filter_map(|from| Some((from.topic_override.clone()?, from.event_type.clone()))).collect();
    filters(&sources)?;
    Ok(program)
}

/// The subjects a unit's consumers read, from its `.from()`s, each a subject
/// and the type of what comes on it: those that no other covers, in their
/// order.
///
/// A message has one type: two types whose subjects overlap are refused. So
/// is one type on two subjects that overlap with neither covering the other,
/// which the server refuses in one consumer.
pub(crate) fn filters(sources: &[(String, String)]) -> Result<Vec<String>, String> {
    let mut read: Vec<String> = Vec::new();
    for (at, (subject, event_type)) in sources.iter().enumerate() {
        for (other, other_type) in sources[..at].iter().filter(|(other, _)| meet(subject, other).is_some()) {
            if other_type != event_type {
                return Err(format!(
                    "events {other_type} reads {other} and events {event_type} reads {subject}, which overlap, and a \
                     message has one type: read it as one type, and tell them apart with `.where()`"
                ));
            }
            if !covers(subject, other) && !covers(other, subject) {
                return Err(format!(
                    "events {event_type} reads {other} and {subject}, which overlap and neither covers the other: \
                     name one subject that covers both, or two that do not overlap"
                ));
            }
        }
        if !read.iter().any(|kept| covers(kept, subject)) {
            read.retain(|kept| !covers(subject, kept));
            read.push(subject.clone());
        }
    }
    Ok(read)
}

/// The topics a program names are under the root: those it reads, and those a
/// `.to()` writes as a text.
fn under_the_root(program: &varpulis_engine::Program, root: &str) -> Result<(), String> {
    for from in program.sources() {
        if let Some(topic) = &from.topic_override {
            subject::reads(root, topic)
                .map_err(|e| format!("events {}, .from({}): topic {e}", from.event_type, from.connector_name))?;
        }
    }
    for to in program.sinks() {
        if let Some(topic) = &to.topic {
            subject::own(root, topic).map_err(|e| format!("stream {}, .to({}): topic {e}", to.stream, to.connector_name))?;
        }
    }
    Ok(())
}

/// The verdict a detect unit would give its VPL at load (`vpl-check`, the MCP
/// `vejas_vpl_check`): the same options, so a `timer()` validates as it runs.
/// A program the engine takes comes with its warnings, one text each as the
/// engine writes it (`line:col: warning[CODE] message`, then its hint).
pub(crate) fn check_detect(src: &str) -> Result<Vec<String>, String> {
    compile_detect(src).map(|program| program.warnings().to_vec())
}

/// Whether the program has state worth a snapshot: a sequence, a window or a
/// join. Read off a snapshot of the freshly compiled program: the engine lists
/// every such operator in it, with or without anything in flight. A snapshot
/// that is not JSON is taken as stateful.
pub(crate) fn program_is_stateful(program: &varpulis_engine::Program) -> bool {
    let Ok(bytes) = program.snapshot() else {
        return true;
    };
    stateful_streams(&bytes).map_or(true, |streams| !streams.is_empty())
}

/// Where an attempt of a detect unit keeps its snapshots: the store, and the
/// object of its holding of the lease, or of its name alone when it runs
/// unleased (`connectors::snapshot_object`).
pub(crate) struct SnapshotStore<'a> {
    objects: bus::Objects,
    /// The unit's place, which its snapshots are kept under.
    place: String,
    /// The digest of its program's text, which they say ([`connectors::Snapshot::text`]).
    text: String,
    object: String,
    /// The attempt's lease; none when it runs unleased, and then it deletes
    /// no snapshot.
    lease: Option<&'a lease::Lease>,
    /// The unit's snapshots behind the first this attempt stored are
    /// deleted (`connectors::snapshot_prune`).
    pruned: std::cell::Cell<bool>,
}

/// Take the unit's snapshot standing where its engine stands, on the bus
/// stream `stream_created` names, and store it under the object of the
/// attempt's holding. Once the first is stored, those that stand no further
/// go, of any holding and version, which no start restores again, once a
/// renewal says the attempt still holds its lease: once an attempt, as what
/// stands behind one a holder stored stays behind those that follow.
fn snapshot_unit(
    store: &SnapshotStore,
    unit: &str,
    version: &str,
    stream_created: Option<i64>,
    program: &varpulis_engine::Program,
    stand: &Stand,
) -> Result<usize, String> {
    let t0 = Instant::now();
    #[cfg(feature = "test-faults")]
    faults::snapshot()?;
    let state = program.snapshot().map_err(|e| e.to_string())?;
    let bytes = state.len();
    let snap = connectors::Snapshot {
        version: version.to_string(),
        text: Some(store.text.clone()),
        seq: stand.seq,
        taken_at: now_secs(),
        stream_created,
        stored: stand.stored,
        era: stand.era,
        looked: stand.read_to(),
        fed: stand.fed_before(),
        // always said: 0 for nothing yet
        told: Some(stand.told.unwrap_or(0)),
        state,
    };
    connectors::snapshot_put(&store.objects, &store.object, &snap)?;
    metrics::observe_snapshot(unit, stand.seq, bytes, t0.elapsed().as_secs_f64());
    if !store.pruned.get() {
        let fence = || store.lease.is_some_and(|held| held.fence());
        let fence: Option<&dyn Fn() -> bool> = store.lease.map(|_| &fence as &dyn Fn() -> bool);
        match connectors::snapshot_prune(&store.objects, &store.place, &store.object, &snap, fence) {
            Ok(_) => store.pruned.set(true),
            Err(e) => eprintln!("[vejas] {unit}: {e} (its next snapshot tries again)"),
        }
    }
    Ok(bytes)
}

/// The consumer a detect unit reads under the holding `holding` of its lease
/// (`lease::Lease::holding`), from its `durable`: `detect_seq` reads
/// `detect-seq-41-9f3a2c1b0e7d6a54`. No durable begins `detect-`, as every
/// detect unit's name begins `detect:`, and no two holdings have the same
/// name: it is never another holding's, nor another unit's, under a lease or
/// not.
pub(crate) fn holding_consumer(durable: &str, holding: &str) -> String {
    format!("detect-{}-{holding}", durable.strip_prefix("detect_").unwrap_or(durable))
}

/// Whether `name` is by itself a consumer of the unit whose durable is
/// `durable`: the durable, one of a subject, or one of a holding
/// ([`holding_consumer`]). Of one that did not answer, its name is all there is.
pub(crate) fn is_named_after(name: &str, durable: &str) -> bool {
    let holding = |rest: &str| {
        rest.split_once('-').is_some_and(|(took, seed)| {
            !took.is_empty() && took.bytes().all(|b| b.is_ascii_digit()) && seed.len() == 16 && seed.bytes().all(|b| b.is_ascii_hexdigit())
        })
    };
    name == durable
        || vejas_connector::durable::is_of_subject(durable, name)
        || name.strip_prefix(&holding_consumer(durable, "")).is_some_and(holding)
}

/// One of the consumers of the bus stream a detect unit read.
#[derive(Clone)]
pub(crate) struct UnitConsumer {
    pub(crate) name: String,
    /// The holding of the lease it was read under (`vejas_term`); none for
    /// the unit's durable, read unleased.
    pub(crate) holding: Option<String>,
    /// The stream sequence it acked everything up to (`bus::consumer_floor`).
    pub(crate) floor: u64,
    /// The subjects it reads.
    filters: Vec<String>,
    /// Where it stands when it has messages to give out, or gave some that are
    /// not acked: at its floor, or right before the first of them once the
    /// stream was asked ([`start::before_what_is_left`]).
    behind: Option<u64>,
    /// A version with state read it, and acked some of what it was given:
    /// a snapshot of the unit holds what that left in its engine. Never a
    /// durable of a subject, which a unit without state reads.
    pub(crate) held: bool,
    /// A version without state reads it: its metadata say a text, or it is a
    /// durable of a subject. A durable of v0.8.0 says neither.
    stateless: bool,
    /// It acked some of what it was given.
    acked: bool,
    /// When the server made it.
    created: Option<std::time::SystemTime>,
    /// As the bus describes it.
    pub(crate) info: Value,
}

/// Of the consumers `all` describes (`JetStream::consumers`), those of the
/// unit `unit` at `place`, of any holding: the ones that say this place; those
/// that name it and say no place, as 0.10.0 made them; and `durable` where its
/// metadata say neither. The one made last first.
pub(crate) fn unit_consumers(all: &[Value], unit: &str, place: &str, durable: &str) -> Vec<UnitConsumer> {
    let mut owned: Vec<UnitConsumer> = all
        .iter()
        .filter_map(|c| {
            let name = c["name"].as_str()?;
            let metadata = &c["config"]["metadata"];
            let of = metadata["vejas_unit"].as_str();
            let ours = match metadata["vejas_place"].as_str() {
                Some(at) => at == place,
                None => of.map_or(name == durable, |of| of == unit),
            };
            let of_subject = vejas_connector::durable::is_of_subject(durable, name);
            let acked = c["ack_floor"]["consumer_seq"].as_u64().is_some_and(|acked| acked > 0);
            let floor = bus::consumer_floor(c);
            let left = c["num_pending"].as_u64().unwrap_or(0) + c["num_ack_pending"].as_u64().unwrap_or(0);
            ours.then(|| UnitConsumer {
                name: name.to_string(),
                holding: metadata["vejas_term"].as_str().map(str::to_string),
                floor,
                filters: bus::filters_of(&c["config"]),
                behind: (left > 0).then_some(floor),
                held: of.is_some() && !of_subject && acked,
                stateless: of_subject || !metadata["vejas_text"].is_null(),
                acked,
                created: bus::consumer_created(c),
                info: c.clone(),
            })
        })
        .collect();
    owned.sort_by(|a, b| (b.created, &b.name).cmp(&(a.created, &a.name)));
    owned
}

#[cfg(test)]
mod join_tests {
    use super::{compile_detect, joins_not_saved, read_again_for_joins};

    #[test]
    fn a_join_saved_by_0_8_0_is_told_from_what_this_version_saves() {
        let head = "connector Bus = nats(url: \"x\")\nevent A:\n    id: str\nevent B:\n    id: str\n\
                    stream As = A\n    .from(Bus, topic: \"vx.a\")\nstream Bs = B\n    .from(Bus, topic: \"vx.b\")\n";
        let rule = |body: &str| compile_detect(&format!("{head}{body}    .emit(i: As.id)\n    .to(Bus, topic: \"vx.out\")\n")).unwrap();
        let join = |how: &str| rule(&format!("stream S = {how}(As, Bs)\n    .on(As.id == Bs.id)\n    .window(1m)\n"));
        let none = compile_detect(head).unwrap();
        let rows = [
            ("a join of 0.8.0", join("join"), None, true),
            ("a left_join of 0.8.0", join("left_join"), None, true),
            ("no join, 0.8.0", none, None, false),
            ("a join of this version, told nothing", join("join"), Some(0), false),
            ("a join of this version", join("left_join"), Some(7), false),
        ];
        for (what, program, told, reads_again) in rows {
            assert_eq!(joins_not_saved(told, &program) > 0, reads_again, "{what}");
            assert_eq!(read_again_for_joins(told, &program), reads_again, "{what}");
        }
        // a window beside the join: nothing gives it back, the snapshot stays
        let beside = rule(
            "stream W = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n    .to(Bus, topic: \"vx.w\")\n\
             stream S = join(As, Bs)\n    .on(As.id == Bs.id)\n    .window(1m)\n",
        );
        assert_eq!(joins_not_saved(None, &beside), 1);
        assert!(!read_again_for_joins(None, &beside));
    }
}

#[cfg(test)]
mod subject_tests {
    use super::{filters, subject_stem};

    #[test]
    fn a_rules_consumers_read_each_subject_once_and_one_type_each() {
        let from = |all: &[(&str, &str)]| {
            filters(&all.iter().map(|(subject, of)| (subject.to_string(), of.to_string())).collect::<Vec<_>>())
        };
        let read = |all: &[&str]| Ok(all.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(from(&[("vx.a", "A"), ("vx.b", "B"), ("vx.a.c", "C")]), read(&["vx.a", "vx.b", "vx.a.c"]));
        assert_eq!(from(&[("vx.a", "A"), ("vx.a", "A")]), read(&["vx.a"]));
        assert_eq!(from(&[("vx.a.x", "A"), ("vx.b", "A"), ("vx.a.*", "A"), ("vx.a.>", "A")]), read(&["vx.b", "vx.a.>"]));
        assert_eq!(from(&[("vx.>", "A"), ("vx.a", "A")]), read(&["vx.>"]));
        assert_eq!(from(&[("vx.a.*", "A"), ("vx.a", "A"), ("vx.*", "B"), ("vx.a.b.c", "C")]).map(|_| ()), Err(
            "events A reads vx.a and events B reads vx.*, which overlap, and a message has one type: read it as one \
             type, and tell them apart with `.where()`".to_string()
        ));
        for (one, other) in [("vx.auth", "vx.auth"), ("vx.auth", "vx.>"), ("vx.*.a", "vx.b.*"), ("vx.a.>", "vx.*.b")] {
            let why = from(&[(one, "A"), (other, "B")]).unwrap_err();
            assert!(why.contains(one) && why.contains(other) && why.contains("events A") && why.contains("events B"), "{why}");
        }
        let why = from(&[("vx.*.a", "A"), ("vx.b.*", "A")]).unwrap_err();
        assert!(why.contains("neither covers the other"), "{why}");
    }

    #[test]
    fn a_packaged_rule_names_its_package_in_its_subject() {
        assert_eq!(subject_stem("detect:shop"), "shop");
        assert_eq!(subject_stem("detect:acme:shop"), "acme.shop");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flows::hold::tests::Server;

    /// `cargo test detects::tests -- --ignored`.
    #[test]
    #[ignore = "starts a nats-server"]
    fn an_alert_whose_computed_topic_is_not_under_the_root_alone_is_a_dead_letter() {
        let server = Server::start();
        let mut program = compile_detect(
            "connector Bus = nats(url: \"x\")\nevent T:\n    dest: str\n\n\
             stream Routed = T\n    .emit(dest: dest)\n    .to(Bus, topic: dest)\n",
        )
        .unwrap();
        let now = varpulis_engine::Utc::now();
        let long = format!("vx.{}", "a".repeat(1022));
        let strays = ["", "vx.a b", "vx.a\nb", "vx.a..b", "vx..a", "vx.a.", "vx.*", "vx.>", "other.a", "vx", &long];
        let mut emits = Vec::new();
        for (n, to) in ["vx.out.a.b"].iter().chain(&strays).chain(&["vx.out.last"]).enumerate() {
            let event = serde_json::to_vec(&serde_json::json!({"dest": to, "n": n})).unwrap();
            emits.extend(program.feed_json_at("T", &event, time_hint(None, None), now).unwrap());
        }
        assert_eq!(emits.len(), strays.len() + 2);
        // twice, as a unit does that reads the message again after a crash
        for _ in 0..2 {
            let mut outbox = server.nc.batch_stored("vx");
            let mut ids = AlertIds::at("T", 1, Some(1), "detect:routed");
            let carried = trace::Hop::begin(None).context();
            let mut held = hold_alerts(&mut outbox, &emits, "vx", "routed", &carried, Some(&mut ids)).unwrap();
            assert_eq!(held.subjects, ["vx.out.a.b", "vx.out.last"]);
            let said = park_stray(&server.js, "detect:routed", &mut held, "v1", &carried).unwrap();
            assert_eq!(said.len(), strays.len());
            for (said, to) in said.iter().zip(&strays) {
                let why = subject::own("vx", to).unwrap_err();
                assert_eq!(said, &format!("publish {why}"), "{to:?}");
            }
            confirm_alerts(&mut outbox, &server.js, "detect:routed", "v1", |_| None, None).unwrap();
        }
        let (mut stored, mut from) = (Vec::new(), 1);
        while let Some(message) = server.js.next_message("T", "vx.out.>", from).unwrap() {
            from = message.sequence + 1;
            stored.push(message.subject);
        }
        assert_eq!(stored, ["vx.out.a.b", "vx.out.last"], "one copy of each");
        let letters = vejas_connector::names::stream_of(&server.js, vejas_connector::names::Record::Letters).unwrap();
        assert_eq!(server.js.stream_state(letters).unwrap().messages, strays.len() as u64);
    }

    /// The record of a run names the unit of its ids only where it is not the
    /// unit's own name.
    #[test]
    fn the_record_is_told_the_place_of_a_renamed_unit() {
        let held = || Held { ids: Some("VEJAS:7".into()), unit: "detect:was".into(), numbers: vec![0], hashes: vec![5], ..Default::default() };
        assert_eq!(held().id(0).as_deref(), Some("VEJAS:7:0:detect:was:0000000000000005"));
        let said = |name: &str| held().options(name, Vec::new()).unwrap().unit;
        assert_eq!((said("detect:now").as_deref(), said("detect:was")), (Some("detect:was"), None));
    }
}

#[cfg(test)]
mod mark_tests {
    use super::unit_consumers;
    use serde_json::json;

    /// A consumer that a rule without state reads alone says its text and its
    /// unit, and is not one of a rule with state.
    #[test]
    fn a_stateless_rules_mark_does_not_say_that_it_held_state() {
        let consumer = |name: &str, metadata, acked| {
            json!({"name": name, "config": {"filter_subject": "vx.a", "metadata": metadata},
                   "ack_floor": {"consumer_seq": acked, "stream_seq": 3}})
        };
        let one = |name, metadata, acked| unit_consumers(&[consumer(name, metadata, acked)], "detect:r", "detect:r", "detect_r");
        let read = |metadata| one("detect_r", metadata, 3);
        let mark = json!({"vejas_text": "9f2c41d07a3e0000 detect:r"});
        let (marked, unmarked) = (read(mark.clone()), read(json!({})));
        // what says that a version without state reads it
        assert!(marked[0].stateless && !unmarked[0].stateless);
        assert!(one("detect-r-0123456789ab", json!({"vejas_unit": "detect:r"}), 3)[0].stateless);
        assert!(!one("detect-r-41-9f3a2c1b0e7d6a54", json!({"vejas_unit": "detect:r"}), 3)[0].stateless);
        let unread = &one("detect_r", mark, 0)[0];
        assert!(marked[0].acked && unread.stateless && !unread.acked);
        assert!(!marked[0].held);
        assert_eq!((marked[0].floor, &marked[0].filters, &marked[0].holding), (unmarked[0].floor, &unmarked[0].filters, &unmarked[0].holding));
        assert_eq!(marked[0].held, unmarked[0].held);
    }
}
