//! How much room the runtime's stream has under its limit, in bytes or in
//! messages. The look of `waiting.rs` gives what the stream holds: it is in
//! `/metrics`, and a stream that fills, and one that is full for sources, are
//! said in a line and on `<root>.dlq.events`. From nine tenths of the limit on
//! sources wait, and what is left is for what flows and rules send. Nothing is
//! said or held of a stream that lets go of its oldest messages to stay under
//! its limit: that one is never full.

use super::*;
use crate::waiting::{STREAM_LOOK_AGAIN, STREAM_LOOK_EVERY};
use vejas_connector::names;

/// A stream is filling from this share of its limit on, and is said to be
/// again only once it went under the next, in percent.
const FILLING: u64 = 80;
const FILLED_NO_MORE: u64 = 70;
/// It is full for sources from this share on: they wait.
const FULL: u64 = 90;
/// From this share on the next look comes soon, so that sources neither pass
/// [`FULL`] by much nor wait long once the stream went under it.
const NEAR: u64 = 85;
/// The shortest time to the next look that a stream which fills asks for.
const SOONEST: Duration = Duration::from_secs(1);

/// What the last look saw.
static SEEN: Mutex<Option<bus::Fill>> = Mutex::new(None);
static LOOKS: Mutex<Looks> = Mutex::new(Looks { filling: false, full: false, last: None });

/// A size as a person reads it, in powers of ten.
pub(crate) fn size(bytes: u64) -> String {
    let units = [(1_000_000_000_000, "TB"), (1_000_000_000, "GB"), (1_000_000, "MB"), (1_000, "kB")];
    let Some((unit, name)) = units.into_iter().find(|(unit, _)| bytes >= *unit) else { return format!("{bytes} B") };
    // one decimal, cut: what is held is never shown as the limit before it is
    let tenths = bytes / (unit / 10);
    match tenths % 10 {
        0 => format!("{} {name}", tenths / 10),
        tenth => format!("{}.{tenth} {name}", tenths / 10),
    }
}

/// What was said, so that each thing is said once, and what gives the pace at
/// which the stream fills.
struct Looks {
    filling: bool,
    full: bool,
    /// When the last look was, and what part of its limit the stream held then.
    last: Option<(Instant, f64)>,
}

#[derive(Debug, PartialEq)]
enum Event {
    Filling,
    Full,
}

/// How much of its nearer limit a stream that refuses new messages holds.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Part {
    percent: u64,
    /// The same share as a fraction of the limit, for the pace: a large stream
    /// grows by less than one percent between two looks.
    held: f64,
    /// The nearer limit is the one in messages.
    in_messages: bool,
}

impl Part {
    fn of(fill: &bus::Fill) -> Part {
        let of = |held: u64, max: Option<u64>| {
            let max = max.filter(|&max| max > 0 && fill.refuses_new);
            max.map_or((0, 0.0), |max| (held.saturating_mul(100) / max, held as f64 / max as f64))
        };
        let (bytes, messages) = (of(fill.bytes, fill.max_bytes), of(fill.state.messages, fill.max_msgs));
        let (percent, held) = if messages.1 > bytes.1 { messages } else { bytes };
        Part { percent, held, in_messages: messages.1 > bytes.1 }
    }

    /// Sources wait.
    fn full(self) -> bool {
        self.percent >= FULL
    }
}

/// The time to the next look that a stream asks for, which held the fraction
/// `before` of its limit one look ago, `between` that long, and holds `held`
/// now. One that fills is looked at again in half the time that it needs to
/// reach [`FULL`] at that pace, [`SOONEST`] at least and [`STREAM_LOOK_EVERY`] at
/// most; from [`NEAR`] on, [`STREAM_LOOK_AGAIN`] at most. None: it asks for nothing.
fn pause(before: f64, held: f64, between: Duration) -> Option<Duration> {
    let (full, near) = (FULL as f64 / 100.0, NEAR as f64 / 100.0);
    let paced = (held > before && held < full).then(|| {
        let half = between.as_secs_f64() * (full - held) / (held - before) / 2.0;
        Duration::from_secs_f64(half.max(SOONEST.as_secs_f64()).min(STREAM_LOOK_EVERY.as_secs_f64()))
    });
    paced.into_iter().chain((held >= near).then_some(STREAM_LOOK_AGAIN)).min()
}

impl Looks {
    /// [`pause`] from the look before this one, made at `at`, to this one.
    /// Once sources go on again the next look comes after [`SOONEST`]: all that
    /// waited comes at once, and a stream that has just shrunk gives no pace.
    fn pace(&mut self, part: Part, at: Instant) -> Option<Duration> {
        let (then, before) = self.last.replace((at, part.held)).unwrap_or((at, part.held));
        let full = FULL as f64 / 100.0;
        if before >= full && part.held < full {
            return Some(SOONEST);
        }
        pause(before, part.held, at.saturating_duration_since(then))
    }

    fn look(&mut self, fill: &bus::Fill) -> Option<Event> {
        let part = Part::of(fill).percent;
        self.filling &= part >= FILLED_NO_MORE;
        self.full &= part >= FILLING;
        if part >= FULL && !self.full {
            (self.filling, self.full) = (true, true);
            Some(Event::Full)
        } else if part >= FILLING && !self.filling {
            self.filling = true;
            Some(Event::Filling)
        } else {
            None
        }
    }
}

/// The line of an event.
fn line(stream: &str, fill: &bus::Fill, event: &Event) -> String {
    let (held, limit, raise) = match Part::of(fill).in_messages {
        true => (fill.state.messages.to_string(), format!("{} messages", fill.max_msgs.unwrap_or(0)), "the stream's max_msgs"),
        false => (size(fill.bytes), size(fill.max_bytes.unwrap_or(0)), "VEJAS_STREAM_MAX_BYTES"),
    };
    let (what, then) = match event {
        Event::Filling => ("is filling", format!(". From {FULL} % on, webhooks get 503 and sources wait")),
        Event::Full => ("is full", ", and keeps the rest for what flows send. Webhooks get 503 and sources wait".to_string()),
    };
    format!(
        "[vejas] stream {stream} {what}: it holds {held} of the {limit} it may{then}. \
         Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or raise {raise}"
    )
}

/// Take in what the stream holds now: make sources wait or go on, and say what
/// there is to say. The longest that the next look may wait, where the stream's
/// fill says one.
pub(crate) fn look(js: &bus::JetStream, stream: &str, fill: &bus::Fill) -> Option<Duration> {
    *SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(*fill);
    let part = Part::of(fill);
    js.keep_for_flows(part.full());
    let mut looks = LOOKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (next, event) = (looks.pace(part, Instant::now()), looks.look(fill));
    drop(looks);
    let Some(event) = event else { return next };
    eprintln!("{}", line(stream, fill, &event));
    let transition = match event {
        Event::Filling => "stream_filling",
        Event::Full => "stream_full",
    };
    let mut said = json!({"ts": now_secs(), "transition": transition, "bytes": fill.bytes, "limit": fill.max_bytes});
    if part.in_messages {
        (said["messages"], said["max_msgs"]) = (fill.state.messages.into(), fill.max_msgs.into());
    }
    // one of each is kept by the bus, whatever the number of instances
    let id = format!("{stream}:{}:{transition}:{}", fill.state.created.unwrap_or(0), fill.state.first_seq);
    let envelope = vejas_connector::Envelope { id: Some(id), ..Default::default() };
    let subject = format!("{}.dlq.events", names::here().root);
    // the event is on the stream itself, which may have no room for it
    if let Err(refused) = js.publish_carrying(&subject, serde_json::to_vec(&said).unwrap_or_default(), &envelope) {
        eprintln!("[vejas] the {transition} event not published: {}", refused.error);
    }
    next
}

/// The stream's lines of `/metrics`.
pub(crate) fn room_metrics(out: &mut String) {
    let Some(fill) = *SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner) else { return };
    let mut line = |name: &str, help: &str, value: u64| {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"));
    };
    line("vejas_stream_bytes", "Bytes the runtime's stream holds.", fill.bytes);
    if let Some(max) = fill.max_bytes {
        line("vejas_stream_max_bytes", "Bytes the runtime's stream holds at most.", max);
    }
}

#[cfg(test)]
#[path = "tests/room.rs"]
mod tests;
