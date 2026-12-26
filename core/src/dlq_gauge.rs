//! How full the dead-letter queue is: one thread looks at its stream every
//! 30 s. What it sees is in `/metrics` and the topology; a queue that fills,
//! and one that drops its oldest letters, say so on `<root>.dlq.events`.

use super::*;
use vejas_connector::names::{self, Record};

const LOOK_EVERY: Duration = Duration::from_secs(30);
/// How often at most the letters dropped are said.
const DROPPED_EVERY: Duration = Duration::from_secs(600);
/// The queue is filling from this share of its bound on, and is said to be
/// again only once it went under the other, in percent.
const FILLING: u64 = 80;
const FILLED_NO_MORE: u64 = 70;

/// What the last look saw, and the letters dropped since the process started.
static SEEN: Mutex<Option<bus::Fill>> = Mutex::new(None);
static DROPPED: AtomicU64 = AtomicU64::new(0);
/// The letters this process took away itself since then: a replay's, a purge's.
static TAKEN: AtomicU64 = AtomicU64::new(0);

pub(crate) fn took(letters: u64) {
    TAKEN.fetch_add(letters, Ordering::Relaxed);
}

fn seen() -> std::sync::MutexGuard<'static, Option<bus::Fill>> {
    SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The part of its bound the queue holds, in percent, by its letters or by its
/// bytes, whichever is nearer.
fn filled(fill: &bus::Fill) -> u64 {
    let share = |held: u64, max: Option<u64>| max.filter(|&max| max > 0).map_or(0, |max| held.saturating_mul(100) / max);
    share(fill.state.messages, fill.max_msgs).max(share(fill.bytes, fill.max_bytes))
}

/// The letters the queue dropped between two looks: of those that went and that
/// this process did not take away (`taken`, what is not yet seen gone stays in
/// it), no more than its bound did not hold. A limit in bytes says no such
/// number: at nine tenths of it, all that went. A stream made again drops none.
fn dropped(before: &bus::Fill, now: &bus::Fill, taken: &mut u64) -> u64 {
    if before.state.created != now.state.created {
        *taken = 0;
        return 0;
    }
    let came = now.state.last_seq.saturating_sub(before.state.last_seq);
    let had = before.state.messages.saturating_add(came);
    let gone = had.saturating_sub(now.state.messages);
    let ours = gone.min(*taken);
    *taken -= ours;
    let went = gone - ours;
    // by its bytes, a bound is stood at within a letter's size of it
    let full = |fill: &bus::Fill| fill.max_bytes.is_some_and(|max| fill.bytes.saturating_mul(10) >= max.saturating_mul(9));
    match full(before) || full(now) {
        true => went,
        false => went.min(had.saturating_sub(now.max_msgs.unwrap_or(u64::MAX))),
    }
}

/// What the looks keep from one to the next, to say each thing once.
#[derive(Default)]
struct Looks {
    last: Option<bus::Fill>,
    /// What was taken away and not seen gone yet ([`took`]).
    taken: u64,
    /// Said to be filling, and not under 70 % since.
    filling: bool,
    /// Dropped and not said yet, and when some were last said.
    unsaid: u64,
    said: Option<Instant>,
}

/// An event of the queue, with what makes its id: one of each is kept by the
/// bus, whatever the number of instances that look.
#[derive(Debug, PartialEq)]
enum Event {
    Filling,
    Dropped(u64),
}

impl Looks {
    /// Take in what the queue holds now, and give what there is to say.
    fn look(&mut self, now: bus::Fill, at: Instant) -> Vec<Event> {
        let lost = match &self.last {
            Some(before) => dropped(before, &now, &mut self.taken),
            // what was taken before the first look is not in it
            None => {
                self.taken = 0;
                0
            }
        };
        DROPPED.fetch_add(lost, Ordering::Relaxed);
        self.unsaid += lost;
        self.last = Some(now);
        let mut events = Vec::new();
        let part = filled(&now);
        if part >= FILLING && !self.filling {
            self.filling = true;
            events.push(Event::Filling);
        } else if part < FILLED_NO_MORE {
            self.filling = false;
        }
        if self.unsaid > 0 && self.said.is_none_or(|said| at.saturating_duration_since(said) >= DROPPED_EVERY) {
            events.push(Event::Dropped(std::mem::take(&mut self.unsaid)));
            self.said = Some(at);
        }
        events
    }
}

/// Say an event: a line, and the event on `<root>.dlq.events`.
fn say(js: &bus::JetStream, stream: &str, fill: &bus::Fill, event: Event) {
    let (letters, limit) = (fill.state.messages, fill.max_msgs);
    let of = limit.map_or_else(String::new, |limit| format!(" of {limit}"));
    let mut said = json!({"ts": now_secs(), "letters": letters, "limit": limit});
    let transition = match event {
        Event::Filling => {
            eprintln!("[vejas] the dead-letter queue {stream} is filling: {letters}{of} letters; full, it drops the oldest");
            "filling"
        }
        Event::Dropped(count) => {
            eprintln!("[vejas] the dead-letter queue {stream} is full: {count} of its oldest letters were dropped; it holds {letters}{of}");
            said["count"] = count.into();
            "dropped"
        }
    };
    said["transition"] = transition.into();
    let id = format!("{stream}:{}:{transition}:{}", fill.state.created.unwrap_or(0), fill.state.first_seq);
    let envelope = vejas_connector::Envelope { id: Some(id), ..Default::default() };
    let subject = format!("{}.dlq.events", names::here().root);
    if let Err(refused) = js.publish_carrying(&subject, serde_json::to_vec(&said).unwrap_or_default(), &envelope) {
        eprintln!("[vejas] the queue's {transition} event not published: {}", refused.error);
    }
}

/// The thread: a look at once, then every 30 s.
pub(crate) fn watch_dead_letter_queue() {
    let url = vejas_connector::bus_url!();
    let mut looks = Looks::default();
    let mut js = None;
    while RUNNING.load(Ordering::SeqCst) {
        if js.is_none() {
            js = bus::connect(&url).ok().map(|bus| bus.jetstream());
        }
        // a bus that does not answer leaves what was seen last
        if let Some(js) = &js {
            if let Ok(stream) = names::stream_of(js, Record::Letters) {
                if let Ok(fill) = js.stream_fill(stream) {
                    *seen() = fill;
                    if let Some(fill) = fill {
                        looks.taken += TAKEN.swap(0, Ordering::Relaxed);
                        for event in looks.look(fill, Instant::now()) {
                            say(js, stream, &fill, event);
                        }
                    }
                }
            }
        }
        let next = Instant::now() + LOOK_EVERY;
        while Instant::now() < next && RUNNING.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(200));
        }
    }
}

/// What the topology says of the queue: null before there is one.
pub(crate) fn dead_letter_queue() -> Value {
    seen().map_or(Value::Null, |fill| {
        json!({
            "letters": fill.state.messages,
            "limit": fill.max_msgs,
            "oldest": fill.state.first_stored.map(|at| at / 1_000_000_000),
        })
    })
}

/// The queue's lines of `/metrics`.
pub(crate) fn queue_metrics(out: &mut String, esc: impl Fn(&str) -> String) {
    let mut line = |name: &str, kind: &str, help: &str, value: u64| {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"));
    };
    if let Some(fill) = *seen() {
        line("vejas_dead_letter_queue_letters", "gauge", "Letters the dead-letter queue holds.", fill.state.messages);
        if let Some(limit) = fill.max_msgs {
            line("vejas_dead_letter_queue_limit", "gauge", "Letters the dead-letter queue holds at most.", limit);
        }
    }
    let lost = DROPPED.load(Ordering::Relaxed);
    line("vejas_dead_letter_queue_dropped_total", "counter", "Letters a full dead-letter queue dropped, as this runtime saw it.", lost);
    out.push_str("# HELP vejas_dead_letters_refused_total Writes of a dead letter that the queue refused, by unit: a letter tried again counts again.\n");
    out.push_str("# TYPE vejas_dead_letters_refused_total counter\n");
    for (unit, n) in vejas_connector::dlq::refused_letters() {
        out.push_str(&format!("vejas_dead_letters_refused_total{{unit=\"{}\"}} {n}\n", esc(&unit)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(messages: u64, first_seq: u64, bytes: u64) -> bus::Fill {
        let state = bus::StreamState {
            first_seq,
            last_seq: (first_seq + messages).saturating_sub(1),
            messages,
            consumers: 0,
            max_age: Duration::ZERO,
            created: Some(1),
            first_stored: None,
        };
        bus::Fill { state, bytes, max_msgs: Some(100), max_bytes: Some(1000), max_msg_size: None, refuses_new: true, at: 0 }
    }

    #[test]
    fn a_queue_says_that_it_fills_once_and_again_only_after_it_emptied() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        assert_eq!(looks.look(fill(79, 1, 0), at), []);
        assert_eq!(looks.look(fill(80, 1, 0), at), [Event::Filling]);
        assert_eq!(looks.look(fill(70, 1, 0), at), []);
        assert_eq!(looks.look(fill(90, 1, 0), at), []);
        assert_eq!(looks.look(fill(69, 1, 0), at), []);
        // by its bytes too
        assert_eq!(looks.look(fill(1, 1, 800), at), [Event::Filling]);
    }

    #[test]
    fn letters_are_dropped_by_a_full_queue_alone_and_said_every_ten_minutes_at_most() {
        let (mut looks, at) = (Looks { filling: true, ..Looks::default() }, Instant::now());
        assert_eq!(looks.look(fill(100, 1, 0), at), []);
        assert_eq!(looks.look(fill(100, 6, 0), at), [Event::Dropped(5)]);
        assert_eq!(looks.look(fill(100, 8, 0), at + Duration::from_secs(30)), []);
        assert_eq!(looks.look(fill(100, 9, 0), at + DROPPED_EVERY), [Event::Dropped(3)]);
        // a purge, or a replay, leaves room: what they took is not counted,
        // nor when others have come since
        assert_eq!(dropped(&fill(100, 9, 0), &fill(3, 109, 0), &mut 100), 0);
        looks.taken = 10;
        assert_eq!(looks.look(fill(100, 21, 0), at + DROPPED_EVERY * 2), [Event::Dropped(2)]);
        assert_eq!(looks.look(fill(100, 24, 0), at + DROPPED_EVERY * 3), [Event::Dropped(3)]);
        // a queue that was empty, never written, and is full now
        assert_eq!(dropped(&fill(0, 0, 0), &fill(100, 1, 0), &mut 0), 0);
        let again = bus::Fill { state: bus::StreamState { created: Some(2), ..fill(100, 50, 0).state }, ..fill(100, 50, 0) };
        assert_eq!(dropped(&fill(100, 9, 0), &again, &mut 7), 0);
    }

    /// A queue of 100,000 letters at most: what it holds, and its last one.
    fn queue(messages: u64, last_seq: u64) -> bus::Fill {
        let state = bus::StreamState { messages, last_seq, ..fill(0, 1, 0).state };
        bus::Fill { state, max_msgs: Some(100_000), max_bytes: None, ..fill(0, 1, 0) }
    }

    #[test]
    fn the_letters_counted_are_those_the_queue_dropped() {
        // 3,000 taken away, as many came, and 502 more
        assert_eq!(dropped(&queue(100_000, 100_000), &queue(100_000, 103_502), &mut 3_000), 502);
        // 300 came to a full queue, and 400 were taken away, before one look
        assert_eq!(dropped(&queue(100_000, 100_000), &queue(99_600, 100_300), &mut 400), 300);
        // room, and letters taken away by this runtime or by another
        assert_eq!(dropped(&queue(50, 50), &queue(40, 50), &mut 10), 0);
        assert_eq!(dropped(&queue(50, 50), &queue(40, 50), &mut 0), 0);
        // what is taken away and not gone yet is kept for the next look
        let mut taken = 5;
        assert_eq!(dropped(&queue(100_000, 100_000), &queue(100_000, 100_002), &mut taken), 0);
        assert_eq!(taken, 3);
        assert_eq!(dropped(&queue(100_000, 100_002), &queue(99_997, 100_002), &mut taken), 0);
        assert_eq!(taken, 0);
    }
}
