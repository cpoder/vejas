//! The reader of an attempt: the thread that pulls the unit's messages.

use super::*;
use vejas_connector::{left, Host as _};

/// What reads for an attempt, for as long as it is kept.
pub(super) struct Reading {
    _readers: Vec<Joined>,
    _no_reader: Option<std::sync::mpsc::Sender<bus::Message>>,
}

/// What the reader of a unit with state holds each delivery to: none before
/// it is missing, and the stream still holds what was read last. When either
/// fails the reader ends, with nothing more handed over, and the attempt
/// with it: the next one starts where the engine stands.
struct InOrder {
    name: String,
    nc: bus::Bus,
    js: bus::JetStream,
    stream: String,
    filters: Vec<String>,
    consumer: String,
    created: Option<i64>,
    order: Order,
    /// The last message read.
    last: Stand,
    /// The connection the stream last answered on ([`Begun::checked_on`]).
    checked_on: Arc<AtomicU64>,
    /// What the unit's `last_error` says while the stream does not answer.
    said: Option<String>,
    /// How far it received all that was for the unit.
    reach: Reach,
}

impl InOrder {
    fn new(unit: &Attempt, begun: &Begun) -> Self {
        InOrder {
            name: unit.handle.spec.name.clone(),
            nc: unit.nc.clone(),
            js: unit.js.clone(),
            stream: unit.stream.to_string(),
            filters: unit.filters.to_vec(),
            consumer: begun.consumer.clone(),
            created: begun.place.stream_created,
            order: Order::new(),
            last: begun.place.stand,
            checked_on: begun.checked_on.clone(),
            said: None,
            reach: Reach::after(
                begun.place.stand.read_to(),
                begun.place.stream_first,
                unit.settings.snapshot_every,
                Instant::now(),
            ),
        }
    }

    /// A round of pulls ended, the last one or not. While the reader is
    /// behind, ask from time to time what the stream let go first, say it and
    /// count it.
    fn looks(&mut self, last: bool) {
        if !self.reach.asks(last, Instant::now()) || !self.nc.connected() {
            return;
        }
        // The stream after the consumer: what goes in between was left for
        // it, and is counted.
        let said = self.js.consumer_info(&self.stream, &self.consumer);
        let said = said.and_then(|consumer| Ok((consumer, self.js.stream_state(&self.stream)?)));
        self.reach.asked = Instant::now();
        let Ok((consumer, now)) = said else { return };
        let given = consumer["delivered"]["stream_seq"].as_u64().unwrap_or(0);
        let more = consumer["num_pending"].as_u64().unwrap_or(1);
        // What went after the last message it read, the next start finds.
        let first = if last { now.first_seq.min(self.last.seq + 1) } else { now.first_seq };
        let missed = self.reach.missed(given, more, first);
        if missed > 0 {
            eprintln!(
                "[vejas] {}: it is behind: the bus stream {} let go, by age, by size or by a purge, of {missed} \
                 sequences before seq {first} that the unit did not receive, others' messages counted with its own",
                self.name, self.stream
            );
            metrics::add_aged_out(&self.name, missed);
        }
    }

    /// Once the connection was replaced, ask the stream whether it still
    /// holds what was read last. A server back without its last writes can
    /// know the consumer as it was: it then gives the consumer none of what
    /// it stores under the sequences it lost, and numbers what follows as if
    /// nothing were missing. And the next message can be one that no delivery
    /// brings ([`unreadable_after`]): the next start goes past it. An error
    /// says what was lost, or what does not come; a server that does not
    /// answer yet comes back as `Some` of its words.
    fn asks(&mut self) -> Result<Option<String>, String> {
        let connection = self.js.connections();
        if connection == self.checked_on.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let (stream, seq) = (&self.stream, self.last.seq);
        let now = match stream_now(&self.js, stream) {
            Ok(Some(now)) => now,
            Ok(None) => return Err(format!("the bus stream {stream} is gone")),
            Err(e) => return Ok(Some(e)),
        };
        let found = match stored_at(&self.js, stream, seq) {
            Ok(found) => found,
            Err(e) => return Ok(Some(e)),
        };
        match ground(&self.last, self.created, &now, found) {
            Ground::Same => match unreadable_after(&self.js, stream, &self.filters, seq) {
                Ok(Some((next, why))) => Err(format!("stream seq {next}: {why}: the unit starts again after it")),
                Ok(None) => {
                    self.checked_on.store(connection, Ordering::SeqCst);
                    Ok(None)
                }
                Err(e) => Ok(Some(e)),
            },
            Ground::Remade => Err(format!("the bus stream {stream} was made again")),
            Ground::CutBack(_) | Ground::PastEnd => {
                Err(format!("the bus stream {stream} lost what the unit read last, at seq {seq}"))
            }
        }
    }

    /// Wait until the stream said that it still holds what was read last: a
    /// server that comes back opens its streams one after the other, and an
    /// attempt that ended meanwhile could not store its snapshot. It is said
    /// once, and in `last_error`. False when the reader has to stop.
    fn holds(&mut self, unit: &Handle, runs: impl Fn() -> bool) -> Result<bool, String> {
        while let Some(e) = self.asks()? {
            if self.said.as_ref() != Some(&e) {
                eprintln!("[vejas] {}: {e}: it reads nothing more until the bus answers", unit.spec.name);
                health::trouble(&unit.spec.name, "stream", Some(&e));
                self.said = Some(e);
            }
            thread::sleep(Duration::from_secs(1));
            if !runs() {
                return Ok(false);
            }
        }
        if self.said.take().is_some() {
            health::trouble(&unit.spec.name, "stream", None);
        }
        Ok(true)
    }

    /// The next message, before it is handed over.
    fn takes(&mut self, msg: &bus::Message) -> Result<(), String> {
        let delivery = msg.delivery().ok_or("a message came with no delivery number")?;
        self.order.take(delivery.number)?;
        let mark = MessageMark::of(msg);
        if !self.last.has(mark) {
            self.last.take(mark);
            self.reach.receives(mark.seq, delivery.more, Instant::now());
        }
        Ok(())
    }
}

/// Start the readers of the attempt's consumers, one each, which hand what
/// they pull to `tx`. The first that ends says why, and stops the others.
pub(super) fn read(
    unit: &Attempt,
    begun: &Begun,
    tx: std::sync::mpsc::Sender<bus::Message>,
    attempt_stop: &Arc<AtomicBool>,
    gone: &Arc<Mutex<Option<String>>>,
) -> Result<Reading, String> {
    let Attempt { handle, js, stream, consumes, stateful, lease, reader_waits, .. } = *unit;
    // Without a consumer, the channel stays open and empty: the loop
    // only waits for its timers.
    let mut _no_reader = None;
    // The reader is part of the attempt: it stops pulling, and is
    // waited for, before the attempt ends, so that no reader of the
    // unit pulls once its supervisor has exited.
    let mut _readers = Vec::new();
    // A rule without state keeps what it took and did not ack until it comes
    // again; one with state reads the stream again from its own place, and
    // says its own losses.
    let kept = if stateful {
        left::forget(&handle.spec.name);
        None
    } else {
        let url = vejas_connector::bus_url!();
        let kept = left::of(&url, stream, &handle.spec.name, unit.version, left::Kind::Rule);
        // each subject through a consumer of its own where the unit has one
        let own = crate::units::reads(&handle.spec);
        let through = |subject: &String| {
            let one = vejas_connector::durable::of_subject(&own, subject);
            (subject.clone(), if begun.read.contains(&one) { one } else { own.clone() })
        };
        kept.reads(&unit.filters.iter().map(through).collect::<Vec<_>>());
        Some(kept)
    };
    if !consumes {
        _no_reader = Some(tx.clone());
    }
    for consumer in &begun.read {
        let sub = js
            .pull_durable(&stream, consumer, None)
            .map_err(|e| format!("{consumer}: {e}"))?;
        let sub = match &kept {
            Some(kept) => sub.kept_for(kept),
            None => sub,
        };
        // a rule with state finds what never came by its own order
        let sub = if stateful { sub } else { sub.alone() };
        // A stateless unit shares its consumer: other instances take some
        // of its deliveries.
        let mut in_order = stateful.then(|| InOrder::new(unit, begun));
        let stop = attempt_stop.clone();
        let waits = reader_waits.clone();
        let unit = handle.clone();
        let name = handle.spec.name.clone();
        let gone = gone.clone();
        let tx = tx.clone();
        // a lost lease ends the reader: it pulls nothing more
        let lost = lease.as_ref().map(|held| held.watcher());
        let reader = thread::spawn(move || {
            let shown = UnitHost::of(&unit, "running");
            let runs = || {
                RUNNING.load(Ordering::SeqCst)
                    && !unit.stop.load(Ordering::SeqCst)
                    && !stop.load(Ordering::SeqCst)
                    && !lost.as_ref().is_some_and(|lost| lost())
            };
            let ends = |why: String| {
                gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_or_insert(why);
                stop.store(true, Ordering::SeqCst);
            };
            'pulls: while runs() {
                if waits.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
                if let Some(why) = sub.refusal_news() {
                    shown.trouble(&name, "pulls", why.as_deref());
                }
                match sub.round() {
                    Ok(round) => {
                        let mut n = 0usize;
                        // Past the last one too: a quiet consumer brings
                        // none, and its stream can have lost some.
                        for msg in round.map(Some).chain([None]) {
                            if let Some(in_order) = &mut in_order {
                                match in_order.holds(&unit, runs) {
                                    Ok(true) => {}
                                    Ok(false) => break 'pulls,
                                    Err(why) => {
                                        ends(why);
                                        break 'pulls;
                                    }
                                }
                            }
                            let Some(msg) = msg else { break };
                            n += 1;
                            // every delivery counts, whatever becomes of it
                            if let Some(Err(why)) = in_order.as_mut().map(|in_order| in_order.takes(&msg)) {
                                ends(format!("{why}: the unit starts again after what its engine holds"));
                                break 'pulls;
                            }
                            // the replay of another unit's dead letter
                            // (ADR-0015 Amendment C)
                            if msg.replay_elsewhere(&name) {
                                let _ = msg.ack();
                                continue;
                            }
                            if tx.send(msg).is_err() {
                                break 'pulls;
                            }
                        }
                        metrics::observe_fetch(&name, n);
                        if let Some(in_order) = &mut in_order {
                            in_order.looks(false);
                        }
                    }
                    Err(e) => {
                        // A consumer deleted, alone or with its stream,
                        // delivers nothing again: the reader ends, and
                        // the attempt with it (below).
                        if sub.gone().is_some() {
                            ends(e);
                            break 'pulls;
                        }
                        eprintln!("[vejas] {name}: pull: {e}");
                        thread::sleep(Duration::from_secs(1));
                    }
                }
            }
            if let Some(in_order) = &mut in_order {
                in_order.looks(true);
            }
        });
        _readers.push(Joined(attempt_stop.clone(), Some(reader)));
    }
    Ok(Reading { _readers, _no_reader })
}
