//! What becomes of a batch of the sink's messages (ADR-0026): all of it is
//! published, then the broker's answer to each is waited for, with the
//! messages in hand until then.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use amiquip::AmqpProperties;
use vejas_connector::hold::{Hold, Holder, On, Woken};
use vejas_connector::{held_hop, Failed, Settled, Taken};

// as in main.rs: the masks of the process
macro_rules! eprintln {
    ($($line:tt)*) => { vejas_connector::said::line(format_args!($($line)*)) };
}

/// AMQP holds a short string (a routing key, a `message_id`, a header name) in
/// 255 bytes, and RabbitMQ closes the connection on a longer one.
pub const SHORT: usize = 255;
/// A batch: this many messages at most, or their payloads up to this many bytes.
pub const BATCH: usize = 64;
pub const BATCH_BYTES: usize = 1 << 20;
/// Without a word of the broker for this long, while it does not block its
/// publishers, it is asked whether it is there.
const ANSWER_WAIT: Duration = Duration::from_secs(30);
/// How long it has to answer that before the connection is lost.
const ASK_WAIT: Duration = Duration::from_secs(10);
/// The pause before the connection opens again, doubled each time up to the
/// second.
pub const FIRST_PAUSE: Duration = Duration::from_millis(500);
pub const MAX_PAUSE: Duration = Duration::from_secs(30);
/// A connection that stays away this long is shown as a hold (ADR-0040).
const HELD_AFTER: Duration = Duration::from_secs(2);
/// How long one wait for the broker lasts before the sink looks around.
const LOOK: Duration = Duration::from_millis(100);
/// The key of the trouble that says the broker blocks its publishers.
const BLOCKED: &str = "blocked";

/// What the broker says of what was published.
#[derive(Debug)]
pub enum Said {
    /// `basic.ack` of the publish numbered `tag`, and with `multiple` of
    /// every one before it.
    Ack { tag: u64, multiple: bool },
    /// `basic.nack`, numbered the same way.
    Nack { tag: u64, multiple: bool },
    /// `basic.return`: no queue took this `mandatory` message.
    Returned { why: String, routing_key: String, body: Vec<u8>, message_id: Option<String> },
    /// `connection.blocked`, with the broker's reason.
    Blocked(String),
    Unblocked,
}

/// What ends the channel the sink publishes on.
#[derive(Debug)]
pub enum Broke {
    /// The broker closed the channel, with its code and text: something that
    /// was published on it is not to its liking.
    Closed(String),
    /// The connection or what the sink publishes on is gone.
    Lost(String),
}

/// The broker as the sink sees it, so that [`Publisher::deliver`] is tested
/// against a fake.
pub trait Broker {
    /// A channel to publish on: the one there is, or a new one, on the
    /// connection there is or a new one. Ok(false) when `stop` said so first.
    fn ready(&mut self, stop: &dyn Fn() -> bool) -> Result<bool, String>;
    /// Publish one message `mandatory`. Its number on the channel, and whether
    /// the channel is still there to publish the next on; [`Broker::hear`]
    /// says what ended it.
    fn publish(&mut self, message: &Outgoing) -> (u64, bool);
    /// What the broker says next, waiting `within` at most.
    fn hear(&mut self, within: Duration) -> Option<Result<Said, Broke>>;
    /// Whether the broker answers, within `within`, on the connection that is
    /// published on. Ok(false) when `stop` said so first. With no answer, the
    /// connection is given up and the error says so. A channel that fails
    /// meanwhile is for [`Broker::hear`] to say.
    fn there(&mut self, within: Duration, stop: &dyn Fn() -> bool) -> Result<bool, String>;
    /// Give up the connection.
    fn lose(&mut self);
}

/// One message as it goes to the broker.
pub struct Outgoing<'a> {
    pub body: &'a [u8],
    pub routing_key: String,
    pub properties: AmqpProperties,
}

/// A message published and not answered.
struct Flight {
    at: usize,
    /// Why the broker returned it, once it did: its `basic.ack` follows.
    returned: Option<String>,
    began: (u128, Instant),
}

/// The batch under way.
#[derive(Default)]
struct Batch {
    done: Vec<Option<Settled>>,
    /// By their number on the channel, so in the order they went.
    flight: BTreeMap<u64, Flight>,
    /// The broker closed the channel on one of several: they go one at a
    /// time until it does so again.
    alone: bool,
}

impl Batch {
    fn first_left(&self) -> Option<usize> {
        self.done.iter().position(Option::is_none)
    }

    /// The flights a confirm numbered `tag` speaks of.
    fn confirmed(&mut self, tag: u64, multiple: bool) -> Vec<Flight> {
        let tags: Vec<u64> = match multiple {
            true => self.flight.range(..=tag).map(|(tag, _)| *tag).collect(),
            false => vec![tag],
        };
        tags.iter().filter_map(|tag| self.flight.remove(tag)).collect()
    }

    /// The broker answered the publish numbered `tag`: with `multiple`, and
    /// every one before it.
    fn answer(&mut self, tag: u64, multiple: bool, ack: bool, taken: &[Taken]) {
        for flight in self.confirmed(tag, multiple) {
            taken[flight.at].request.set(Some((flight.began.0, flight.began.1.elapsed())));
            self.done[flight.at] = Some(match (ack, flight.returned) {
                (_, Some(why)) => Settled::Failed(Failed::answered(why)),
                (true, None) => Settled::Sent(None),
                (false, None) => Settled::Failed(Failed::answered("the broker refused it (basic.nack)")),
            });
        }
    }

    /// The broker closed the channel. With one message unanswered, the fault
    /// is its own; with more, they go again one at a time, and none of them
    /// counts a failure for another's.
    fn closed(&mut self, why: String) {
        match self.flight.len() {
            1 => {
                let at = self.flight.values().next().map_or(0, |flight| flight.at);
                self.done[at] = Some(Settled::Failed(Failed::answered(format!("the broker closed the channel: {why}"))));
                self.alone = false;
            }
            0 => eprintln!("[vejas-amqp] the broker closed the channel: {why}"),
            more => {
                eprintln!("[vejas-amqp] the broker closed the channel with {more} messages unanswered: they go again one at a time: {why}");
                self.alone = true;
            }
        }
        self.flight.clear();
    }

    /// Publish what is left, or its first one.
    fn send(&mut self, broker: &mut dyn Broker, messages: &[Outgoing]) {
        let now = (vejas_connector::span::now_nanos(), Instant::now());
        for (at, message) in messages.iter().enumerate() {
            if self.done[at].is_some() {
                continue;
            }
            let (tag, there) = broker.publish(message);
            self.flight.insert(tag, Flight { at, returned: None, began: now });
            if self.alone || !there {
                return;
            }
        }
    }

    /// Which message came back: the first that waits with the same routing
    /// key, body and `message_id`.
    fn returned(&mut self, messages: &[Outgoing], why: String, routing_key: &str, body: &[u8], message_id: &Option<String>) {
        let same = |flight: &&mut Flight| {
            let sent = &messages[flight.at];
            flight.returned.is_none() && sent.routing_key == routing_key && sent.properties.message_id() == message_id && sent.body == body
        };
        if let Some(flight) = self.flight.values_mut().find(same) {
            flight.returned = Some(format!("the broker returned it: {why}"));
        }
    }
}

/// The sink's side of the broker, kept from one batch to the next.
pub struct Publisher<B> {
    pub broker: B,
    /// The broker blocks its publishers, for this reason.
    blocked: Option<String>,
    pause: Duration,
    /// [`ANSWER_WAIT`] and [`ASK_WAIT`].
    answer_wait: Duration,
    ask_wait: Duration,
}

/// How a batch is told to stop: `told` once the process is to end, after
/// which the answers that are on their way are waited for `bound` at most.
pub struct Stop<'a> {
    pub told: &'a dyn Fn() -> bool,
    pub bound: Duration,
}

impl<B: Broker> Publisher<B> {
    pub fn new(broker: B) -> Publisher<B> {
        Publisher { broker, blocked: None, pause: FIRST_PAUSE, answer_wait: ANSWER_WAIT, ask_wait: ASK_WAIT }
    }

    /// Publish `messages`, which are `taken` as they go to the broker, and say
    /// what became of each, in order. Those a stop or a hold leaves are
    /// [`Settled::Left`].
    pub fn deliver(&mut self, holder: &Holder, service: &str, taken: &[Taken], messages: &[Outgoing], stop: Stop) -> Vec<Settled> {
        let mut batch = Batch { done: messages.iter().map(|_| None).collect(), ..Batch::default() };
        for (at, message) in messages.iter().enumerate() {
            if message.routing_key.len() > SHORT {
                let why = format!("the routing key is {} bytes, and AMQP holds one in {SHORT}", message.routing_key.len());
                batch.done[at] = Some(Settled::Failed(Failed::Lasting(why)));
            }
        }
        let mut hold: Option<Hold> = None;
        let mut transition = "stopped";
        let mut stopped_at: Option<Instant> = None;
        let mut heard = Instant::now();
        // since when the broker, which answers, has confirmed nothing
        let mut silent: Option<Instant> = None;
        // a person asked for a probe of the hold
        let mut probe = false;
        loop {
            let Some(first) = batch.first_left() else {
                transition = "resumed";
                break;
            };
            if (stop.told)() {
                let since = stopped_at.get_or_insert_with(Instant::now);
                if batch.flight.is_empty() || since.elapsed() >= stop.bound {
                    break;
                }
            } else if !(holder.alive)() {
                break;
            } else if batch.flight.is_empty() {
                let ends = || (stop.told)() || !(holder.alive)();
                match self.broker.ready(&ends) {
                    Ok(true) => batch.send(&mut self.broker, messages),
                    Ok(false) => continue,
                    Err(why) => {
                        let on = on_of(&taken[first]);
                        match self.rest(holder, service, &mut hold, &why, on, &taken[first], &batch) {
                            Woken::Release => {
                                batch.done[first] = Some(Settled::Released(why));
                                transition = "released";
                                break;
                            }
                            _ => continue,
                        }
                    }
                }
                (heard, silent) = (Instant::now(), None);
            }
            // a person can act on a hold while its messages are with the broker
            if let Some(held) = hold.as_ref().filter(|held| held.said() && !batch.flight.is_empty()) {
                match held.wait(Duration::ZERO, &mut |_| false) {
                    Woken::Release => {
                        let why = held.state.last_error.clone();
                        batch.flight.retain(|_, flight| flight.at != first);
                        batch.done[first] = Some(Settled::Released(why));
                        if let Some(mut hold) = hold.take() {
                            hold.over("released");
                        }
                        continue;
                    }
                    Woken::ProbeNow => probe = true,
                    Woken::Due | Woken::Stop => {}
                }
            }
            let mut event = self.broker.hear(LOOK);
            let quiet = event.is_none() && self.blocked.is_none() && !batch.flight.is_empty();
            if quiet && !(stop.told)() && (probe || heard.elapsed() >= self.answer_wait) {
                probe = false;
                let since = *silent.get_or_insert(heard);
                let ends = || (stop.told)() || !(holder.alive)();
                match self.broker.there(self.ask_wait, &ends) {
                    Ok(true) => {
                        heard = Instant::now();
                        let why = format!(
                            "the broker answers, and has confirmed none of {} messages for {} s",
                            batch.flight.len(),
                            since.elapsed().as_secs()
                        );
                        let (held, _) = tried(holder, service, &mut hold, &why, on_of(&taken[first]));
                        if !held.said() {
                            say(held, holder, &taken[first], format!("{why}, held"));
                        }
                        show(held, self.answer_wait, &batch);
                    }
                    Ok(false) => break,
                    // as a connection that is lost
                    Err(why) => {
                        let why = format!("no confirm for {}s, and {why}", since.elapsed().as_secs());
                        event = Some(Err(Broke::Lost(why)));
                    }
                }
            }
            match event {
                None => {}
                Some(Ok(Said::Ack { tag, multiple })) => {
                    silent = None;
                    batch.answer(tag, multiple, true, taken);
                    (heard, self.pause) = (Instant::now(), FIRST_PAUSE);
                    if let Some(mut hold) = hold.take() {
                        hold.over("resumed");
                    }
                }
                Some(Ok(Said::Nack { tag, multiple })) => {
                    batch.answer(tag, multiple, false, taken);
                    (heard, silent) = (Instant::now(), None);
                }
                Some(Ok(Said::Returned { why, routing_key, body, message_id })) => {
                    batch.returned(messages, why, &routing_key, &body, &message_id);
                }
                Some(Ok(Said::Blocked(reason))) => {
                    holder.host.trouble(holder.name, BLOCKED, Some(&format!("the broker is blocked: {reason}")));
                    self.blocked = Some(reason);
                }
                Some(Ok(Said::Unblocked)) => {
                    holder.host.trouble(holder.name, BLOCKED, None);
                    (self.blocked, heard) = (None, Instant::now());
                }
                Some(Err(Broke::Closed(why))) => batch.closed(why),
                Some(Err(Broke::Lost(why))) => {
                    batch.flight.clear();
                    // a new connection is told again if the broker still blocks
                    if self.blocked.take().is_some() {
                        holder.host.trouble(holder.name, BLOCKED, None);
                    }
                    if (stop.told)() {
                        break;
                    }
                    let on = on_of(&taken[first]);
                    if self.rest(holder, service, &mut hold, &why, on, &taken[first], &batch) == Woken::Release {
                        batch.done[first] = Some(Settled::Released(why));
                        transition = "released";
                        break;
                    }
                }
            }
        }
        if let Some(mut hold) = hold {
            hold.over(transition);
        }
        if (stop.told)() && !batch.flight.is_empty() {
            eprintln!(
                "[vejas-amqp] {} message(s) had no answer from the broker after the stop (VEJAS_STOP_SECS): given back to the bus, they may be delivered twice",
                batch.flight.len()
            );
        }
        batch.done.into_iter().map(|done| done.unwrap_or(Settled::Left)).collect()
    }

    /// The connection is away: wait before it opens again, and hold.
    #[allow(clippy::too_many_arguments)]
    fn rest<'h>(
        &mut self,
        holder: &'h Holder<'h>,
        service: &str,
        hold: &mut Option<Hold<'h>>,
        why: &str,
        on: On,
        first: &Taken,
        batch: &Batch,
    ) -> Woken {
        let pause = self.pause;
        self.pause = (pause * 2).min(MAX_PAUSE);
        eprintln!("[vejas-amqp] {why}; opening the connection again in {:.1}s", pause.as_secs_f32());
        let (hold, began) = tried(holder, service, hold, why, on);
        // said from the second pause on, once it lasted
        if !began && !hold.said() && pause >= HELD_AFTER {
            say(hold, holder, first, format!("{why}, held while {service} is down"));
        }
        if hold.said() {
            show(hold, pause, batch);
        }
        hold.wait(pause, &mut |_| false)
    }
}

/// The hold of the message `on`, one try later, and whether it began here.
fn tried<'a, 'h>(holder: &'h Holder<'h>, service: &str, hold: &'a mut Option<Hold<'h>>, why: &str, on: On) -> (&'a mut Hold<'h>, bool) {
    match hold {
        Some(hold) => {
            hold.state.tries += 1;
            hold.state.probes += u64::from(hold.said());
            hold.state.last_error = why.to_string();
            hold.state.on = on;
            (hold, false)
        }
        None => (hold.insert(Hold::of(holder, Some(service), why, None, on)), true),
    }
}

/// Say the hold, with the hop of the message it is held on.
fn say(hold: &mut Hold, holder: &Holder, first: &Taken, why: String) {
    hold.say();
    held_hop(holder.host, holder.name, first.trace, first.subject, first.data, first.delivery.clone(), first.envelope, why);
}

/// Show a hold that is said, before a wait of `next`.
fn show(hold: &mut Hold, next: Duration, batch: &Batch) {
    let left = batch.done.iter().filter(|done| done.is_none()).count();
    hold.show(next, left.saturating_sub(1) as u64);
}

fn on_of(taken: &Taken) -> On {
    On { subject: taken.subject.to_string(), stream_seq: taken.stream_seq, trace: taken.trace.clone() }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use vejas_connector::envelope::Envelope;
    use vejas_connector::hold::{Acts, Held};
    use vejas_connector::{trace, HopEvent, Host};

    /// A broker that answers what it is told to: what each publish of a body
    /// brings, in turn. A channel that is closed hears nothing published on it.
    #[derive(Default)]
    struct Fake {
        events: VecDeque<Result<Said, Broke>>,
        /// Every publish: the body, on which channel.
        published: Vec<(String, u64)>,
        channel: u64,
        open: bool,
        tag: u64,
        /// What a body brings instead of its `basic.ack`, the first time or
        /// every time.
        once: Vec<(&'static str, Brings)>,
        always: Vec<(&'static str, Brings)>,
        /// Refuses this many openings.
        down: u32,
        lost: u32,
        /// Told to stop once this is heard of.
        stop_at_block: Option<std::rc::Rc<Cell<bool>>>,
        /// How many times it was asked whether it is there.
        asks: u32,
        /// The confirms it sends at a given ask: (ask, tag, multiple).
        confirms_at: Vec<(u32, u64, bool)>,
        /// Answers no ask, the first time.
        gone: bool,
        /// Told to stop at this ask, which the stop ends.
        stop_at_ask: Option<(u32, std::rc::Rc<Cell<bool>>)>,
        /// How many times it was heard since the last ask, and at each ask
        /// since the one before.
        hears: u32,
        between: Vec<u32>,
    }

    #[derive(Clone, Copy)]
    enum Brings {
        Nack,
        Return,
        Close,
        CloseMidway,
        Lose,
        Block,
        Silence,
        /// No confirm, and no word.
        Mute,
    }

    impl Broker for Fake {
        fn ready(&mut self, _stop: &dyn Fn() -> bool) -> Result<bool, String> {
            if self.down > 0 {
                self.down -= 1;
                return Err("refused".into());
            }
            if !self.open {
                (self.open, self.tag, self.channel) = (true, 0, self.channel + 1);
            }
            Ok(true)
        }

        fn publish(&mut self, message: &Outgoing) -> (u64, bool) {
            self.tag += 1;
            let tag = self.tag;
            if !self.open {
                return (tag, false);
            }
            let body = String::from_utf8_lossy(message.body).into_owned();
            self.published.push((body.clone(), self.channel));
            let once = self.once.iter().position(|(of, _)| *of == body).map(|at| self.once.remove(at).1);
            let brings = once.or_else(|| self.always.iter().find(|(of, _)| *of == body).map(|(_, b)| *b));
            let ack = || Ok(Said::Ack { tag, multiple: false });
            match brings {
                None => self.events.push_back(ack()),
                Some(Brings::Nack) => self.events.push_back(Ok(Said::Nack { tag, multiple: false })),
                Some(Brings::Return) => {
                    self.events.push_back(Ok(Said::Returned {
                        why: "312 NO_ROUTE".into(),
                        routing_key: message.routing_key.clone(),
                        body: message.body.to_vec(),
                        message_id: message.properties.message_id().clone(),
                    }));
                    self.events.push_back(ack());
                }
                Some(how @ (Brings::Close | Brings::CloseMidway)) => {
                    self.events.push_back(Err(Broke::Closed("406 PRECONDITION_FAILED".into())));
                    self.open = false;
                    return (tag, matches!(how, Brings::Close));
                }
                Some(Brings::Lose) => {
                    self.events.push_back(Err(Broke::Lost("the connection is gone".into())));
                    self.open = false;
                }
                Some(Brings::Block) => {
                    self.events.push_back(Ok(Said::Blocked("low on memory".into())));
                    self.events.push_back(ack());
                    self.events.push_back(Ok(Said::Unblocked));
                }
                Some(Brings::Silence) => self.events.push_back(Ok(Said::Blocked("low on disk".into()))),
                Some(Brings::Mute) => {}
            }
            (tag, true)
        }

        fn hear(&mut self, _within: Duration) -> Option<Result<Said, Broke>> {
            self.hears += 1;
            let event = self.events.pop_front();
            if matches!(event, Some(Ok(Said::Blocked(_)))) {
                if let Some(stop) = &self.stop_at_block {
                    stop.set(true);
                }
            }
            event
        }

        fn lose(&mut self) {
            (self.open, self.lost) = (false, self.lost + 1);
        }

        fn there(&mut self, _within: Duration, stop: &dyn Fn() -> bool) -> Result<bool, String> {
            self.asks += 1;
            self.between.push(std::mem::take(&mut self.hears));
            // a version that never stops asking ends the test
            assert!(self.asks < 50, "asked without an end");
            if std::mem::take(&mut self.gone) {
                self.lose();
                return Err("no answer from the broker within 10s".into());
            }
            if let Some((at, told)) = &self.stop_at_ask {
                if *at == self.asks {
                    told.set(true);
                    return Ok(!stop());
                }
            }
            for (at, tag, multiple) in &self.confirms_at {
                if *at == self.asks {
                    self.events.push_back(Ok(Said::Ack { tag: *tag, multiple: *multiple }));
                }
            }
            Ok(true)
        }
    }

    /// The troubles shown, as they come and go, and the holds.
    #[derive(Default)]
    struct Seen {
        troubles: std::sync::Mutex<Vec<Option<String>>>,
        /// Each showing of a hold: its number, its tries, whether it is over.
        holds: std::sync::Mutex<Vec<(u64, i64, bool)>>,
        acts: Acts,
        /// What a person asks, once, when a hold is shown with these tries.
        release_at: std::sync::Mutex<Option<i64>>,
        probe_at: std::sync::Mutex<Option<i64>>,
    }
    impl Host for Seen {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, _: HopEvent<'_>) {}
        fn trouble(&self, _: &str, _: &str, why: Option<&str>) {
            self.troubles.lock().unwrap().push(why.map(str::to_string));
        }
        fn hold(&self, _: &str, held: &Held) {
            let tries = held.tries;
            self.holds.lock().unwrap().push((held.generation, tries, held.over));
            if !held.over && self.release_at.lock().unwrap().take_if(|at| *at == tries).is_some() {
                assert!(self.acts.release.of(held.generation).is_some());
            }
            if !held.over && self.probe_at.lock().unwrap().take_if(|at| *at == tries).is_some() {
                assert!(self.acts.probe_now.of(held.generation).is_some());
            }
        }
    }

    /// Deliver `bodies`, each with the routing key `key`.
    fn deliver(publisher: &mut Publisher<Fake>, seen: &Seen, bodies: &[&str], key: &str, told: &Cell<bool>) -> Vec<Settled> {
        let (envelope, context) = (Envelope::default(), trace::Hop::begin(None).context());
        let taken: Vec<Taken> = bodies
            .iter()
            .map(|body| Taken {
                data: body.as_bytes(),
                subject: "events.out",
                stream_seq: None,
                envelope: &envelope,
                headers: &[],
                trace: &context,
                delivery: None,
                request: Cell::new(None),
            })
            .collect();
        let messages: Vec<Outgoing> = bodies
            .iter()
            .map(|body| Outgoing { body: body.as_bytes(), routing_key: key.to_string(), properties: AmqpProperties::default() })
            .collect();
        let alive = || !told.get();
        let holder = Holder { name: "connector:t", says: "[t]", host: seen, acts: &seen.acts, alive: &alive, place: None };
        let stopped = || told.get();
        publisher.deliver(&holder, "t", &taken, &messages, Stop { told: &stopped, bound: Duration::from_millis(200) })
    }

    fn run(fake: Fake, bodies: &[&str]) -> (Vec<Settled>, Publisher<Fake>, Vec<Option<String>>) {
        let (mut publisher, seen) = (Publisher::new(fake), Seen::default());
        let settled = deliver(&mut publisher, &seen, bodies, "q", &Cell::new(false));
        let shown = seen.troubles.lock().unwrap().clone();
        (settled, publisher, shown)
    }

    fn sent() -> Settled {
        Settled::Sent(None)
    }

    fn answered(why: &str) -> Settled {
        Settled::Failed(Failed::answered(why))
    }

    fn bodies_of(fake: &Fake) -> Vec<(&str, u64)> {
        fake.published.iter().map(|(body, channel)| (body.as_str(), *channel)).collect()
    }

    #[test]
    fn each_answer_of_the_broker_is_its_messages_own() {
        let fake = Fake { once: vec![("b", Brings::Nack), ("c", Brings::Return)], ..Fake::default() };
        let (settled, publisher, _) = run(fake, &["a", "b", "c", "d"]);
        assert_eq!(
            settled,
            [sent(), answered("the broker refused it (basic.nack)"), answered("the broker returned it: 312 NO_ROUTE"), sent()]
        );
        assert_eq!(publisher.broker.published.len(), 4);
    }

    #[test]
    fn of_two_equal_messages_one_is_the_one_that_came_back() {
        let fake = Fake { once: vec![("a", Brings::Return)], ..Fake::default() };
        let (settled, _, _) = run(fake, &["a", "a"]);
        assert_eq!(settled.iter().filter(|s| **s == sent()).count(), 1);
    }

    #[test]
    fn a_routing_key_past_255_bytes_is_not_sent() {
        let (mut publisher, seen) = (Publisher::new(Fake::default()), Seen::default());
        let settled = deliver(&mut publisher, &seen, &["a"], &"k".repeat(256), &Cell::new(false));
        assert!(matches!(&settled[..], [Settled::Failed(Failed::Lasting(why))] if why.contains("256 bytes")), "{settled:?}");
        assert!(publisher.broker.published.is_empty());
    }

    #[test]
    fn the_one_that_closes_the_channel_alone_is_the_one_that_fails() {
        for brings in [Brings::Close, Brings::CloseMidway] {
            for bad in ["a", "c", "e"] {
                let fake = Fake { always: vec![(bad, brings)], ..Fake::default() };
                let (settled, publisher, _) = run(fake, &["a", "b", "c", "d", "e"]);
                for (body, settled) in ["a", "b", "c", "d", "e"].iter().zip(&settled) {
                    let expected = match *body == bad {
                        true => answered("the broker closed the channel: 406 PRECONDITION_FAILED"),
                        false => sent(),
                    };
                    assert_eq!(*settled, expected, "{body} beside {bad}");
                }
                // those behind it go on at once, on one new channel
                let last = publisher.broker.published.last().unwrap().1;
                assert!(last <= 3, "{:?}", bodies_of(&publisher.broker));
            }
        }
    }

    #[test]
    fn a_lost_connection_sends_again_what_has_no_answer() {
        let fake = Fake { once: vec![("b", Brings::Lose)], down: 1, ..Fake::default() };
        let (settled, publisher, _) = run(fake, &["a", "b", "c"]);
        assert_eq!(settled, [sent(), sent(), sent()]);
        assert_eq!(bodies_of(&publisher.broker), [("a", 1), ("b", 1), ("b", 2), ("c", 2)]);
    }

    #[test]
    fn a_blocked_broker_is_said_once_and_waited_for() {
        let fake = Fake { once: vec![("a", Brings::Block)], ..Fake::default() };
        let (settled, publisher, shown) = run(fake, &["a", "b"]);
        assert_eq!(settled, [sent(), sent()]);
        assert_eq!(publisher.broker.lost, 0);
        assert_eq!(shown, [Some("the broker is blocked: low on memory".to_string()), None]);
    }

    #[test]
    fn a_stop_leaves_what_a_blocked_broker_does_not_answer() {
        let told = std::rc::Rc::new(Cell::new(false));
        let fake = Fake { once: vec![("b", Brings::Silence)], stop_at_block: Some(told.clone()), ..Fake::default() };
        let (mut publisher, seen) = (Publisher::new(fake), Seen::default());
        let began = Instant::now();
        let settled = deliver(&mut publisher, &seen, &["a", "b"], "q", &told);
        assert_eq!(settled, [sent(), Settled::Left]);
        assert!(began.elapsed() < Duration::from_secs(2));
        assert_eq!(publisher.broker.lost, 0);
    }

    /// A publisher that asks at once after each look that brought nothing.
    fn impatient(fake: Fake) -> Publisher<Fake> {
        Publisher { answer_wait: Duration::ZERO, ..Publisher::new(fake) }
    }

    /// Deliver `bodies` with `publisher`, and what was shown of holds.
    fn held(publisher: &mut Publisher<Fake>, seen: &Seen, bodies: &[&str]) -> (Vec<Settled>, Vec<(u64, i64, bool)>) {
        let settled = deliver(publisher, seen, bodies, "q", &Cell::new(false));
        (settled, std::mem::take(&mut *seen.holds.lock().unwrap()))
    }

    fn mute(bodies: &[&'static str]) -> Vec<(&'static str, Brings)> {
        bodies.iter().map(|body| (*body, Brings::Mute)).collect()
    }

    fn why(messages: u32) -> String {
        format!("the broker answers, and has confirmed none of {messages} messages for 0 s")
    }

    #[test]
    fn a_broker_that_is_there_and_confirms_nothing_is_held_on_and_sent_nothing_twice() {
        let fake = Fake { always: mute(&["a", "b"]), confirms_at: vec![(3, 2, true)], ..Fake::default() };
        let (mut publisher, seen) = (impatient(fake), Seen::default());
        let (settled, holds) = held(&mut publisher, &seen, &["a", "b"]);
        assert_eq!(settled, [sent(), sent()]);
        assert_eq!(bodies_of(&publisher.broker), [("a", 1), ("b", 1)]);
        assert_eq!((publisher.broker.asks, publisher.broker.lost), (3, 0));
        // one hold, shown at each ask, then over
        assert_eq!(holds, [(1, 1, false), (1, 2, false), (1, 3, false), (1, 3, true)]);
    }

    #[test]
    fn a_confirm_ends_the_hold_and_a_new_silence_is_another() {
        let fake = Fake { always: mute(&["a", "b"]), confirms_at: vec![(2, 1, false), (3, 2, false)], ..Fake::default() };
        let (mut publisher, seen) = (impatient(fake), Seen::default());
        let (settled, holds) = held(&mut publisher, &seen, &["a", "b"]);
        assert_eq!(settled, [sent(), sent()]);
        assert_eq!(holds, [(1, 1, false), (1, 2, false), (1, 2, true), (2, 1, false), (2, 1, true)]);
    }

    #[test]
    fn a_broker_that_does_not_answer_the_ask_is_a_lost_connection() {
        let fake = Fake { once: mute(&["a"]), gone: true, ..Fake::default() };
        let (mut publisher, seen) = (impatient(fake), Seen::default());
        let began = Instant::now();
        let (settled, _) = held(&mut publisher, &seen, &["a"]);
        assert_eq!(settled, [sent()]);
        assert!(began.elapsed() >= FIRST_PAUSE);
        assert_eq!(bodies_of(&publisher.broker), [("a", 1), ("a", 2)]);
        assert_eq!(publisher.broker.lost, 1);
    }

    #[test]
    fn a_person_releases_one_of_those_in_flight_and_the_others_are_waited_for() {
        let fake = Fake { always: mute(&["a", "b", "c", "d"]), confirms_at: vec![(2, 3, true)], ..Fake::default() };
        let (mut publisher, seen) = (impatient(fake), Seen { release_at: Some(1).into(), ..Seen::default() });
        let (settled, holds) = held(&mut publisher, &seen, &["a", "b", "c"]);
        // the confirm of all three, after the release, leaves the released one
        assert_eq!(settled, [Settled::Released(why(3)), sent(), sent()]);
        assert_eq!(publisher.broker.published.len(), 3);
        // the next ask shows a hold on the next one
        assert_eq!(holds, [(1, 1, false), (1, 1, true), (2, 1, false), (2, 1, true)]);

        // released to the last one, whose confirm comes with the next batch
        *seen.release_at.lock().unwrap() = Some(1);
        let (settled, _) = held(&mut publisher, &seen, &["d"]);
        assert_eq!(settled, [Settled::Released(why(1))]);
        publisher.broker.events.push_back(Ok(Said::Ack { tag: 4, multiple: true }));
        publisher.broker.always = mute(&["e"]);
        publisher.broker.confirms_at = vec![(publisher.broker.asks + 1, 5, true)];
        let asked = publisher.broker.asks;
        let (settled, _) = held(&mut publisher, &Seen::default(), &["e"]);
        assert_eq!(settled, [sent()]);
        assert_eq!(publisher.broker.asks, asked + 1);
    }

    #[test]
    fn a_probe_that_a_person_asks_for_is_made_at_once() {
        let fake = Fake { always: mute(&["a"]), confirms_at: vec![(2, 1, false)], ..Fake::default() };
        let mut publisher = Publisher { answer_wait: Duration::from_millis(200), ..Publisher::new(fake) };
        let seen = Seen { probe_at: Some(1).into(), ..Seen::default() };
        let (settled, _) = held(&mut publisher, &seen, &["a"]);
        assert_eq!(settled, [sent()]);
        // asked again at the next look, without the wait
        assert_eq!(publisher.broker.between[1], 1);
    }

    #[test]
    fn a_stop_during_the_ask_leaves_what_has_no_answer() {
        let told = std::rc::Rc::new(Cell::new(false));
        let fake = Fake { always: mute(&["a"]), stop_at_ask: Some((2, told.clone())), ..Fake::default() };
        let (mut publisher, seen) = (impatient(fake), Seen::default());
        let settled = deliver(&mut publisher, &seen, &["a"], "q", &told);
        assert_eq!(settled, [Settled::Left]);
        assert_eq!((publisher.broker.published.len(), publisher.broker.asks, publisher.broker.lost), (1, 2, 0));
        assert_eq!(*seen.holds.lock().unwrap(), [(1, 1, false), (1, 1, true)]);
    }
}
