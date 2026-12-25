//! What becomes of a batch of the sink's messages (ADR-0023): each is put
//! under syncpoint, one MQCMIT makes the unit of work permanent, and only then
//! are its messages told to the bus. Every call is made on the thread that
//! connected, since a handle belongs to its thread.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use vejas_connector::hold::{Hold, Holder, On, Woken};
use vejas_connector::{held_hop, Failed, Settled, Taken};

use crate::mqi::{Broker, MqError, Outgoing};

// as in main.rs: the masks of the process
macro_rules! eprintln {
    ($($line:tt)*) => { vejas_connector::said::line(format_args!($($line)*)) };
}

/// A batch, and a unit of work: this many messages at most, or their payloads
/// up to this many bytes.
pub const BATCH: usize = 64;
pub const BATCH_BYTES: usize = 1 << 20;
/// The pause before the queue manager is asked again, doubled each time up to
/// [`MAX_PAUSE`].
pub const FIRST_PAUSE: Duration = Duration::from_millis(500);
pub const MAX_PAUSE: Duration = Duration::from_secs(30);
/// After a refused credential: a password that changed locks no account.
const BARRED_PAUSE: Duration = Duration::from_secs(600);
/// A wait that lasts this long is shown as a hold (ADR-0040).
const HELD_AFTER: Duration = Duration::from_secs(2);
/// The names of the headers a flow sets for the descriptor.
pub const CORRELATION_ID: &str = "mq-correlation-id";
pub const REPLY_TO_QUEUE: &str = "mq-reply-to-queue";
/// The bytes of a queue's or a queue manager's name.
pub const NAME: usize = 48;

/// MQRC_NOT_AUTHORIZED.
const NOT_AUTHORISED: i32 = 2035;

/// What a reason asks of the sink.
#[derive(Debug, PartialEq, Eq)]
enum Reason {
    /// The connection is gone, and what was not committed with it.
    Gone,
    /// The unit of work was backed out: nothing of it was put.
    BackedOut,
    /// The queue never takes this message.
    TooMuch,
    /// The unit of work takes no more.
    UnitFull,
    /// The queue takes no message now.
    Full,
    /// Nobody knows whether the unit of work was kept (at an MQCMIT).
    Unknown,
    Other,
}

fn reason(code: i32) -> Reason {
    match code {
        2009 | 2018 | 2059 | 2161 | 2162 | 2202 | 2203 | 2279 | 2537 | 2538 => Reason::Gone,
        2003 => Reason::BackedOut,
        2030 | 2031 | 2048 | 2218 => Reason::TooMuch,
        2024 => Reason::UnitFull,
        2051 | 2053 | 2056 | 2102 | 2192 => Reason::Full,
        2123 | 2124 => Reason::Unknown,
        _ => Reason::Other,
    }
}

/// What the sink is set to do with a message.
pub struct Settings {
    pub subject: String,
    /// VEJAS_MQ_DEDUP_FIELD: the field of the body whose value gives the
    /// CorrelId.
    pub dedup_field: Option<String>,
}

/// What the sink's log said once.
pub type Said = HashSet<String>;

/// The message as it goes to the queue, or why it can never go.
pub fn outgoing<'a>(taken: &Taken<'a>, settings: &Settings, said: &mut Said) -> Result<Outgoing<'a>, String> {
    let mut correl_id = None;
    let (mut reply_to_queue, mut reply_to_qmgr) = ("", "");
    let mut not_sent = Vec::new();
    for (name, value) in taken.headers {
        match name.as_str() {
            CORRELATION_ID => {
                let bytes = hex24(value)
                    .ok_or_else(|| format!("the header {CORRELATION_ID} is not 48 hexadecimal digits"))?;
                correl_id = Some(bytes);
            }
            REPLY_TO_QUEUE => {
                (reply_to_queue, reply_to_qmgr) = value.split_once('@').unwrap_or((value, ""));
                if reply_to_queue.len() > NAME || reply_to_qmgr.len() > NAME {
                    return Err(format!("the header {REPLY_TO_QUEUE} names a queue or a queue manager over {NAME} bytes"));
                }
            }
            _ => not_sent.push("headers"),
        }
    }
    if taken.envelope.key.is_some() {
        not_sent.push("key");
    }
    if taken.envelope.time.is_some() {
        not_sent.push("time");
    }
    for part in not_sent {
        if said.insert(part.to_string()) {
            eprintln!(
                "[vejas-mq] the {part} of the messages on {} is not put on MQ (said once per part)",
                settings.subject
            );
        }
    }
    let correl_id = match (correl_id, &settings.dedup_field) {
        (Some(id), _) => id,
        (None, Some(field)) => correlid_from_key(&dedup_key(taken.data, field).ok_or_else(|| {
            format!("the body has no field {field:?}, which VEJAS_MQ_DEDUP_FIELD names: it is no JSON object with it")
        })?),
        (None, None) => [0; 24],
    };
    Ok(Outgoing {
        body: taken.data,
        msg_id: taken.envelope.id.as_deref().map(msg_id),
        correl_id,
        reply_to_queue,
        reply_to_qmgr,
    })
}

/// The 24 bytes that 48 hexadecimal digits write.
fn hex24(text: &str) -> Option<[u8; 24]> {
    if text.len() != 48 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0; 24];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// The message id of an emit's id: the first 24 bytes of its SHA-256, so that
/// a message sent again has the same one.
pub fn msg_id(id: &str) -> [u8; 24] {
    let digest = ring::digest::digest(&ring::digest::SHA256, id.as_bytes());
    let mut out = [0; 24];
    out.copy_from_slice(&digest.as_ref()[..24]);
    out
}

/// Pull a stringified idempotency key out of the JSON body at a top-level field.
pub fn dedup_key(body: &[u8], field: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    match v.get(field)? {
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// Hash an arbitrary idempotency key into the 24-byte CorrelId (ADR-0023 open
/// question 3): MsgId is the emit's or the queue manager's, and CorrelId is 24
/// binary bytes, so a key is folded to fit. FNV-1a twice over offset domains
/// fills the 24 bytes deterministically — enough for downstream dedup, not a
/// MAC.
pub fn correlid_from_key(key: &str) -> [u8; 24] {
    let mut out = [0u8; 24];
    for (chunk, seed) in out.chunks_mut(8).zip([0xcbf29ce484222325u64, 0x100000001b3, 0x9e3779b97f4a7c15]) {
        let mut h = seed;
        for b in key.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        chunk.copy_from_slice(&h.to_be_bytes());
    }
    out
}

/// The sink's side of the queue manager, kept from one batch to the next.
pub struct Sender<Q, O> {
    /// Connect to the queue manager and open the queue.
    open: O,
    pub queue: Option<Q>,
    pause: Duration,
}

/// The batch under way.
struct Batch<'a, 'h> {
    taken: &'a [Taken<'a>],
    done: Vec<Option<Settled>>,
    hold: Option<Hold<'h>>,
    transition: &'static str,
    /// The unit of work was backed out: one message a unit from then on.
    alone: bool,
}

impl<Q: Broker, O: FnMut() -> Result<Q, MqError>> Sender<Q, O> {
    pub fn new(open: O) -> Sender<Q, O> {
        Sender { open, queue: None, pause: FIRST_PAUSE }
    }

    /// Open the queue now: what a start does.
    pub fn connect(&mut self) -> Result<(), MqError> {
        self.queue = Some((self.open)()?);
        Ok(())
    }

    /// Put `messages`, which are `taken` as they go to the queue, and say what
    /// became of each, in order. Those a stop leaves are [`Settled::Left`].
    pub fn deliver<'h>(
        &mut self,
        holder: &'h Holder<'h>,
        service: &str,
        taken: &[Taken],
        messages: &[Result<Outgoing, String>],
        told: &dyn Fn() -> bool,
    ) -> Vec<Settled> {
        let done = messages.iter().map(|m| m.as_ref().err().map(|why| Settled::Failed(Failed::Lasting(why.clone())))).collect();
        let mut batch = Batch { taken, done, hold: None, transition: "stopped", alone: false };
        let ends = || told() || !(holder.alive)();
        loop {
            let Some(first) = batch.done.iter().position(Option::is_none) else {
                batch.transition = "resumed";
                break;
            };
            if ends() {
                break;
            }
            let woken = match self.unit(&mut batch, first, messages, &ends) {
                Ok(()) => continue,
                Err((why, pause)) => self.rest(holder, service, &mut batch, &why, pause),
            };
            if woken == Woken::Release {
                if let Some(first) = batch.done.iter().position(Option::is_none) {
                    let why = batch.hold.as_ref().map(|h| h.state.last_error.clone()).unwrap_or_default();
                    batch.done[first] = Some(Settled::Released(why));
                }
                batch.transition = "released";
                break;
            }
        }
        if let Some(mut hold) = batch.hold.take() {
            hold.over(batch.transition);
        }
        batch.done.into_iter().map(|done| done.unwrap_or(Settled::Left)).collect()
    }

    /// One unit of work from the message at `first` on: put, then commit. An
    /// error says why the sink is to wait, and for how long if not for its
    /// next pause.
    fn unit(
        &mut self,
        batch: &mut Batch,
        first: usize,
        messages: &[Result<Outgoing, String>],
        ends: &dyn Fn() -> bool,
    ) -> Result<(), (String, Option<Duration>)> {
        let queue = match &mut self.queue {
            Some(queue) => queue,
            none => match (self.open)() {
                Ok(opened) => none.insert(opened),
                Err(e) => {
                    let pause = (e.reason == NOT_AUTHORISED).then_some(BARRED_PAUSE);
                    return Err((e.to_string(), pause));
                }
            },
        };
        let mut unit: Vec<(usize, u128, Instant)> = Vec::new();
        // what ends the unit, and the message it happened at
        let mut full = None;
        for (at, message) in messages.iter().enumerate().skip(first) {
            let Ok(message) = message else { continue };
            if batch.done[at].is_some() {
                continue;
            }
            // what was put is committed, and the rest is left
            if !unit.is_empty() && ends() {
                break;
            }
            let began = (vejas_connector::span::now_nanos(), Instant::now());
            let Err(e) = queue.put_syncpoint(message) else {
                unit.push((at, began.0, began.1));
                if batch.alone {
                    break;
                }
                continue;
            };
            match reason(e.reason) {
                Reason::Gone => {
                    self.queue = None;
                    return Err((e.to_string(), None));
                }
                Reason::BackedOut => {
                    let alone = batch.alone && unit.is_empty();
                    batch.alone = true;
                    if alone {
                        batch.done[at] = Some(Settled::Failed(Failed::answered(e.to_string())));
                    }
                    return self.back();
                }
                Reason::TooMuch => {
                    let why = format!("{e}: its body is {} bytes", message.body.len());
                    batch.done[at] = Some(Settled::Failed(Failed::Lasting(why)));
                }
                Reason::UnitFull if !unit.is_empty() => break,
                Reason::Full => {
                    full = Some(e.to_string());
                    break;
                }
                _ => batch.done[at] = Some(Settled::Failed(Failed::answered(e.to_string()))),
            }
        }
        if !unit.is_empty() {
            match queue.commit() {
                Ok(()) => {
                    for (at, nanos, began) in unit {
                        batch.taken[at].request.set(Some((nanos, began.elapsed())));
                        batch.done[at] = Some(Settled::Sent(None));
                    }
                    self.pause = FIRST_PAUSE;
                    if let Some(mut hold) = batch.hold.take() {
                        hold.over("resumed");
                    }
                }
                Err(e) => match reason(e.reason) {
                    Reason::Gone | Reason::Unknown => {
                        eprintln!(
                            "[vejas-mq] nobody knows whether the queue manager kept the {} message(s) of the unit of work: they go again, and may be on the queue twice",
                            unit.len()
                        );
                        self.queue = None;
                        return Err((e.to_string(), None));
                    }
                    Reason::BackedOut => {
                        if batch.alone && unit.len() == 1 {
                            batch.done[unit[0].0] = Some(Settled::Failed(Failed::answered(e.to_string())));
                        }
                        batch.alone = true;
                        return self.back();
                    }
                    _ => {
                        for (at, ..) in unit {
                            batch.done[at] = Some(Settled::Failed(Failed::answered(e.to_string())));
                        }
                        return self.back();
                    }
                },
            }
        }
        match full {
            Some(why) => Err((why, None)),
            None => Ok(()),
        }
    }

    /// MQBACK; a connection that does not take it is given up.
    fn back(&mut self) -> Result<(), (String, Option<Duration>)> {
        if let Some(Err(e)) = self.queue.as_mut().map(Broker::backout) {
            self.queue = None;
            return Err((e.to_string(), None));
        }
        Ok(())
    }

    /// The queue manager takes nothing now: wait before it is asked again, and
    /// hold.
    fn rest<'h>(
        &mut self,
        holder: &'h Holder<'h>,
        service: &str,
        batch: &mut Batch<'_, 'h>,
        why: &str,
        asked: Option<Duration>,
    ) -> Woken {
        let pause = asked.unwrap_or(self.pause);
        if asked.is_none() {
            self.pause = (pause * 2).min(MAX_PAUSE);
        }
        eprintln!("[vejas-mq] {why}; trying again in {:.1}s", pause.as_secs_f32());
        let Some(first) = batch.done.iter().position(Option::is_none) else { return Woken::Due };
        let taken = &batch.taken[first];
        let on = On { subject: taken.subject.to_string(), stream_seq: taken.stream_seq, trace: taken.trace.clone() };
        let (hold, began) = match &mut batch.hold {
            Some(hold) => {
                hold.state.tries += 1;
                hold.state.probes += u64::from(hold.said());
                hold.state.last_error = why.to_string();
                hold.state.on = on;
                (hold, false)
            }
            none => (none.insert(Hold::of(holder, Some(service), why, None, on)), true),
        };
        // said from the second pause on, once it lasted; a refused credential
        // at once, for a person to act on
        if !hold.said() && (asked.is_some() || (!began && pause >= HELD_AFTER)) {
            hold.say();
            let why = format!("{why}, held while {service} is down");
            held_hop(holder.host, holder.name, taken.trace, taken.subject, taken.data, taken.delivery.clone(), taken.envelope, why);
        }
        if hold.said() {
            let left = batch.done.iter().filter(|done| done.is_none()).count();
            hold.show(pause, left.saturating_sub(1) as u64);
        }
        hold.wait(pause, &mut |_| false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use vejas_connector::envelope::Envelope;
    use vejas_connector::hold::Acts;
    use vejas_connector::{trace, HopEvent, Host};

    /// A queue manager that answers what it is told to, the k-th call of a
    /// kind with a reason, and holds what was committed.
    #[derive(Default)]
    struct Manager {
        faults: Vec<(&'static str, usize, i32)>,
        calls: Vec<&'static str>,
        staged: Vec<String>,
        kept: Vec<String>,
    }

    impl Manager {
        fn call(&mut self, call: &'static str) -> Result<(), MqError> {
            self.calls.push(call);
            let k = self.calls.iter().filter(|c| **c == call).count();
            match self.faults.iter().find(|f| f.0 == call && f.1 == k) {
                Some(&(_, _, reason)) => Err(MqError { op: call, comp_code: 2, reason }),
                None => Ok(()),
            }
        }
    }

    /// One connection: what it put and did not commit goes with it.
    struct Fake(Rc<RefCell<Manager>>);

    impl Drop for Fake {
        fn drop(&mut self) {
            self.0.borrow_mut().staged.clear();
        }
    }

    impl Broker for Fake {
        fn get_syncpoint(&mut self, _: Duration, _: usize) -> Result<crate::mqi::Got, MqError> {
            unreachable!("a sink gets nothing")
        }
        fn put_syncpoint(&mut self, msg: &Outgoing) -> Result<(), MqError> {
            let mut manager = self.0.borrow_mut();
            manager.call("MQPUT")?;
            let body = String::from_utf8_lossy(msg.body).into_owned();
            manager.staged.push(body);
            Ok(())
        }
        fn commit(&mut self) -> Result<(), MqError> {
            let mut manager = self.0.borrow_mut();
            let answer = manager.call("MQCMIT");
            // "the outcome is not known" (2124): this one was kept
            if answer.as_ref().err().is_some_and(|e| e.reason != 2124) {
                return answer;
            }
            let staged = std::mem::take(&mut manager.staged);
            manager.kept.extend(staged);
            answer
        }
        fn backout(&mut self) -> Result<(), MqError> {
            self.0.borrow_mut().call("MQBACK")?;
            self.0.borrow_mut().staged.clear();
            Ok(())
        }
    }

    #[derive(Default)]
    struct Seen;
    impl Host for Seen {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, _: HopEvent<'_>) {}
    }

    const BODIES: [&str; 5] = ["a", "b", "c", "d", "e"];

    /// Deliver `bodies` on a queue manager with these faults: what became of
    /// each, and the manager after.
    fn run(faults: &[(&'static str, usize, i32)], bodies: &[&str]) -> (Vec<Settled>, Manager) {
        run_while(faults, bodies, &|| true)
    }

    fn run_while(faults: &[(&'static str, usize, i32)], bodies: &[&str], alive: &dyn Fn() -> bool) -> (Vec<Settled>, Manager) {
        let manager = Rc::new(RefCell::new(Manager { faults: faults.to_vec(), ..Manager::default() }));
        let (envelope, context) = (Envelope::default(), trace::Hop::begin(None).context());
        let taken: Vec<Taken> = bodies
            .iter()
            .map(|body| Taken {
                data: body.as_bytes(),
                subject: "vx.out",
                stream_seq: None,
                envelope: &envelope,
                headers: &[],
                trace: &context,
                delivery: None,
                request: Cell::new(None),
            })
            .collect();
        let messages: Vec<Result<Outgoing, String>> =
            bodies.iter().map(|body| Ok(Outgoing { body: body.as_bytes(), ..Outgoing::default() })).collect();
        let (seen, acts) = (Seen, Acts::default());
        let holder = Holder { name: "connector:t", says: "[t]", host: &seen, acts: &acts, alive, place: None };
        let shared = manager.clone();
        let mut sender = Sender::new(move || {
            shared.borrow_mut().call("MQCONNX")?;
            Ok(Fake(shared.clone()))
        });
        let settled = sender.deliver(&holder, "t", &taken, &messages, &|| false);
        drop(sender);
        let manager = Rc::into_inner(manager).expect("the last holder").into_inner();
        (settled, manager)
    }

    fn sent() -> Settled {
        Settled::Sent(None)
    }

    /// The calls a manager had of one kind.
    fn calls(manager: &Manager, call: &str) -> usize {
        manager.calls.iter().filter(|c| **c == call).count()
    }

    /// Every message was sent, and is on the queue once, in order.
    fn all_once(settled: &[Settled], manager: &Manager, what: &str) {
        assert_eq!(settled, [sent(), sent(), sent(), sent(), sent()], "{what}");
        assert_eq!(manager.kept, BODIES, "{what}");
    }

    #[test]
    fn a_batch_is_one_unit_of_work() {
        let (settled, manager) = run(&[], &BODIES);
        all_once(&settled, &manager, "no fault");
        assert_eq!(calls(&manager, "MQCMIT"), 1);
    }

    #[test]
    fn a_connection_gone_at_a_put_sends_the_whole_batch_again() {
        for reason in [2009, 2018, 2059, 2161, 2162, 2202, 2203, 2279, 2537, 2538] {
            for at in [1, 3, 5] {
                let (settled, manager) = run(&[("MQPUT", at, reason)], &BODIES);
                all_once(&settled, &manager, &format!("{reason} at put {at}"));
                assert_eq!(calls(&manager, "MQCONNX"), 2, "{reason} at put {at}");
            }
        }
    }

    #[test]
    fn a_connection_that_cannot_open_is_asked_again() {
        let (settled, manager) = run(&[("MQCONNX", 1, 2538)], &BODIES);
        all_once(&settled, &manager, "one refused connection");
    }

    #[test]
    fn a_refused_credential_is_not_tried_again_at_once() {
        // the unit is looked at for two seconds, then stops
        let began = Instant::now();
        let alive = || began.elapsed() < Duration::from_secs(2);
        let (settled, manager) = run_while(&[("MQCONNX", 1, 2035)], &BODIES, &alive);
        assert_eq!(settled, [Settled::Left, Settled::Left, Settled::Left, Settled::Left, Settled::Left]);
        assert_eq!(calls(&manager, "MQCONNX"), 1);
    }

    #[test]
    fn a_commit_whose_outcome_nobody_knows_sends_the_batch_again() {
        for reason in [2009, 2123] {
            let (settled, manager) = run(&[("MQCMIT", 1, reason)], &BODIES);
            all_once(&settled, &manager, &format!("{reason} at the commit"));
        }
        // kept, and sent again: on the queue twice
        let (settled, manager) = run(&[("MQCMIT", 1, 2124)], &BODIES);
        assert_eq!(settled, [sent(), sent(), sent(), sent(), sent()]);
        assert_eq!(manager.kept.len(), 10);
    }

    #[test]
    fn a_unit_backed_out_is_sent_again_one_message_at_a_time() {
        for call in [("MQPUT", 1), ("MQPUT", 3), ("MQPUT", 5), ("MQCMIT", 1)] {
            let (settled, manager) = run(&[(call.0, call.1, 2003)], &BODIES);
            all_once(&settled, &manager, &format!("2003 at {call:?}"));
            assert_eq!(calls(&manager, "MQCMIT"), if call.0 == "MQCMIT" { 6 } else { 5 }, "{call:?}");
        }
        // the one that gets it alone fails, the others go
        for bad in [0, 2, 4] {
            // the first pass puts all five and its commit answers 2003, then
            // one a unit: the commit of the bad one answers 2003 again
            let (settled, manager) = run(&[("MQCMIT", 1, 2003), ("MQCMIT", bad + 2, 2003)], &BODIES);
            for (at, settled) in settled.iter().enumerate() {
                assert_eq!(matches!(settled, Settled::Failed(Failed::Answered { .. })), at == bad, "{bad}: {settled:?}");
            }
            assert_eq!(manager.kept.len(), 4);
        }
    }

    #[test]
    fn a_message_the_queue_never_takes_is_alone_in_failing() {
        for reason in [2030, 2031, 2218, 2048] {
            for at in [1, 3, 5] {
                let (settled, manager) = run(&[("MQPUT", at, reason)], &BODIES);
                for (i, settled) in settled.iter().enumerate() {
                    let lasting = matches!(settled, Settled::Failed(Failed::Lasting(why)) if why.contains("1 bytes"));
                    assert_eq!(lasting, i == at - 1, "{reason} at {at}: {settled:?}");
                }
                assert_eq!((manager.kept.len(), calls(&manager, "MQCMIT")), (4, 1));
            }
        }
    }

    #[test]
    fn a_full_unit_of_work_is_committed_and_the_rest_goes_in_another() {
        for at in [2, 3, 5] {
            let (settled, manager) = run(&[("MQPUT", at, 2024)], &BODIES);
            all_once(&settled, &manager, &format!("2024 at {at}"));
            assert_eq!(calls(&manager, "MQCMIT"), 2);
        }
    }

    #[test]
    fn a_full_queue_commits_what_was_put_and_holds_the_rest() {
        for reason in [2051, 2053, 2056, 2102, 2192] {
            for at in [1, 3, 5] {
                let (settled, manager) = run(&[("MQPUT", at, reason)], &BODIES);
                all_once(&settled, &manager, &format!("{reason} at {at}"));
                assert_eq!(calls(&manager, "MQCMIT"), if at == 1 { 1 } else { 2 });
                assert_eq!(calls(&manager, "MQCONNX"), 1);
            }
        }
    }

    #[test]
    fn another_reason_is_that_messages_own() {
        for reason in [2035, 2085] {
            for at in [1, 3, 5] {
                let (settled, manager) = run(&[("MQPUT", at, reason)], &BODIES);
                for (i, settled) in settled.iter().enumerate() {
                    assert_eq!(matches!(settled, Settled::Failed(Failed::Answered { .. })), i == at - 1, "{settled:?}");
                }
                assert_eq!(manager.kept.len(), 4);
            }
        }
    }

    #[test]
    fn an_emit_gives_the_same_message_id_each_time() {
        assert_eq!(msg_id("abc"), hex24("ba7816bf8f01cfea414140de5dae2223b00361a396177a9c").unwrap());
        assert_eq!(hex24("ba"), None);
        assert_eq!(hex24(&"g".repeat(48)), None);
    }

    #[test]
    fn dedup_key_reads_string_and_number_fields() {
        assert_eq!(dedup_key(br#"{"id":"abc"}"#, "id").as_deref(), Some("abc"));
        assert_eq!(dedup_key(br#"{"id":42}"#, "id").as_deref(), Some("42"));
        assert_eq!(dedup_key(br#"{"id":"abc"}"#, "missing"), None);
        assert_eq!(dedup_key(b"not json", "id"), None);
    }

    #[test]
    fn correlid_is_deterministic_and_field_sensitive() {
        assert_eq!(correlid_from_key("order-42"), correlid_from_key("order-42"));
        assert_ne!(correlid_from_key("order-42"), correlid_from_key("order-43"));
        assert_eq!(correlid_from_key("x").len(), 24);
    }
}
