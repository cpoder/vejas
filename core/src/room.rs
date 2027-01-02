//! How much room the runtime's stream has under its limit in bytes. The look
//! of `waiting.rs` gives what the stream holds: it is in `/metrics`, and a
//! stream that fills, and one that is full, are said in a line and on
//! `<root>.dlq.events`. Nothing is said of a stream that lets go of its oldest
//! messages to stay under its limit: that one is never full.

use super::*;
use vejas_connector::names;

/// A stream is filling from this share of its limit on, and is said to be
/// again only once it went under the next, in percent.
const FILLING: u64 = 80;
const FILLED_NO_MORE: u64 = 70;
/// It is full from this share on. A message is refused where it does not fit,
/// so a stream that refuses stands a message's size under its limit.
const FULL: u64 = 99;

/// What the last look saw.
static SEEN: Mutex<Option<bus::Fill>> = Mutex::new(None);
static LOOKS: Mutex<Looks> = Mutex::new(Looks { filling: false, full: false });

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

/// What was said, so that each thing is said once.
struct Looks {
    filling: bool,
    full: bool,
}

#[derive(Debug, PartialEq)]
enum Event {
    Filling,
    Full,
}

impl Looks {
    fn look(&mut self, fill: &bus::Fill) -> Option<Event> {
        let limit = fill.max_bytes.filter(|&max| max > 0 && fill.refuses_new);
        let part = limit.map_or(0, |max| fill.bytes.saturating_mul(100) / max);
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
    let (held, limit) = (size(fill.bytes), size(fill.max_bytes.unwrap_or(0)));
    let what = match event {
        Event::Filling => "is filling",
        Event::Full => "is full",
    };
    let then = match event {
        Event::Filling => "Full, it refuses what comes and loses nothing",
        Event::Full => "It refuses what comes and loses nothing of what it holds",
    };
    format!(
        "[vejas] stream {stream} {what}: it holds {held} of the {limit} it may. {then}. \
         Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or raise VEJAS_STREAM_MAX_BYTES"
    )
}

/// Take in what the stream holds now, and say what there is to say.
pub(crate) fn look(js: &bus::JetStream, stream: &str, fill: &bus::Fill) {
    *SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(*fill);
    let Some(event) = LOOKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).look(fill) else { return };
    eprintln!("{}", line(stream, fill, &event));
    let transition = match event {
        Event::Filling => "stream_filling",
        Event::Full => "stream_full",
    };
    let said = json!({"ts": now_secs(), "transition": transition, "bytes": fill.bytes, "limit": fill.max_bytes});
    // one of each is kept by the bus, whatever the number of instances
    let id = format!("{stream}:{}:{transition}:{}", fill.state.created.unwrap_or(0), fill.state.first_seq);
    let envelope = vejas_connector::Envelope { id: Some(id), ..Default::default() };
    let subject = format!("{}.dlq.events", names::here().root);
    // the event is on the stream itself, which may have no room for it
    if let Err(refused) = js.publish_carrying(&subject, serde_json::to_vec(&said).unwrap_or_default(), &envelope) {
        eprintln!("[vejas] the {transition} event not published: {}", refused.error);
    }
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
