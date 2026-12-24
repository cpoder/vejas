//! The reader of an attempt: the thread that pulls the unit's messages.

use super::*;

/// What reads for an attempt, for as long as it is kept.
pub(super) struct Reading {
    _reader: Option<Joined>,
    _no_reader: Option<std::sync::mpsc::Sender<bus::Message>>,
}

/// What the reader of a unit with state holds each delivery to: none before
/// it is missing, and the stream still holds what was read last. When either
/// fails the reader ends, with nothing more handed over, and the attempt
/// with it: the next one starts where the engine stands.
struct InOrder {
    js: bus::JetStream,
    stream: String,
    created: Option<i64>,
    order: Order,
    /// The last message read.
    last: Stand,
    /// The connection the stream last answered on (`JetStream::connections`).
    connection: u64,
    /// What the unit's `last_error` says while the stream does not answer.
    said: Option<String>,
}

impl InOrder {
    fn new(unit: &Attempt, begun: &Begun) -> Self {
        InOrder {
            js: unit.js.clone(),
            stream: unit.stream.to_string(),
            created: begun.place.stream_created,
            order: Order::new(),
            last: begun.place.stand,
            connection: begun.place.connection,
            said: None,
        }
    }

    /// Once the connection was replaced, ask the stream whether it still
    /// holds what was read last. A server back without its last writes can
    /// know the consumer as it was: it then gives the consumer none of what
    /// it stores under the sequences it lost, and numbers what follows as if
    /// nothing were missing. An error says what was lost; a server that does
    /// not answer yet comes back as `Some` of its words.
    fn asks(&mut self) -> Result<Option<String>, String> {
        let connection = self.js.connections();
        if connection == self.connection {
            return Ok(None);
        }
        let (stream, seq) = (&self.stream, self.last.seq);
        let now = match self.js.stream_state_if_any(stream) {
            Ok(Some(now)) => now,
            Ok(None) => return Err(format!("the bus stream {stream} is gone")),
            Err(e) => return Ok(Some(format!("the bus stream {stream} cannot be read: {e}"))),
        };
        let found = match stored_at(&self.js, stream, seq) {
            Ok(found) => found,
            Err(e) => return Ok(Some(e)),
        };
        match ground(&self.last, self.created, &now, found) {
            Ground::Same => {
                self.connection = connection;
                Ok(None)
            }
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
                set_state(unit, |st| st.last_error = Some(e.clone()));
                self.said = Some(e);
            }
            thread::sleep(Duration::from_secs(1));
            if !runs() {
                return Ok(false);
            }
        }
        if let Some(said) = self.said.take() {
            set_state(unit, |st| {
                if st.last_error.as_ref() == Some(&said) {
                    st.last_error = None;
                }
            });
        }
        Ok(true)
    }

    /// The next message, before it is handed over.
    fn takes(&mut self, msg: &bus::Message) -> Result<(), String> {
        let number = msg.delivery().map(|d| d.number).ok_or("a message came with no delivery number")?;
        self.order.take(number)?;
        let mark = MessageMark::of(msg);
        if !self.last.has(mark) {
            self.last.take(mark);
        }
        Ok(())
    }
}

/// Start the reader of the attempt's consumer, which hands what it pulls to
/// `tx`.
pub(super) fn read(
    unit: &Attempt,
    begun: &Begun,
    tx: std::sync::mpsc::Sender<bus::Message>,
    attempt_stop: &Arc<AtomicBool>,
    gone: &Arc<Mutex<Option<String>>>,
) -> Result<Reading, String> {
    let Attempt { handle, js, stream, consumes, stateful, lease, reader_waits, .. } = *unit;
    let consumer = &begun.consumer;
    // Without a consumer, the channel stays open and empty: the loop
    // only waits for its timers.
    let mut _no_reader = None;
    // The reader is part of the attempt: it stops pulling, and is
    // waited for, before the attempt ends, so that no reader of the
    // unit pulls once its supervisor has exited.
    let mut _reader: Option<Joined> = None;
    if !consumes {
        _no_reader = Some(tx);
    } else {
        let sub = js
            .pull_durable(&stream, &consumer, None)
            .map_err(|e| format!("{consumer}: {e}"))?;
        // A stateless unit shares its consumer: other instances take some
        // of its deliveries.
        let mut in_order = stateful.then(|| InOrder::new(unit, begun));
        let stop = attempt_stop.clone();
        let waits = reader_waits.clone();
        let unit = handle.clone();
        let name = handle.spec.name.clone();
        let gone = gone.clone();
        // a lost lease ends the reader: it pulls nothing more
        let lost = lease.as_ref().map(|held| held.watcher());
        let reader = thread::spawn(move || {
            let runs = || {
                RUNNING.load(Ordering::SeqCst)
                    && !unit.stop.load(Ordering::SeqCst)
                    && !stop.load(Ordering::SeqCst)
                    && !lost.as_ref().is_some_and(|lost| lost())
            };
            let ends = |why: String| *gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(why);
            while runs() {
                if waits.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(100));
                    continue;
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
                                    Ok(false) => return,
                                    Err(why) => return ends(why),
                                }
                            }
                            let Some(msg) = msg else { break };
                            n += 1;
                            // every delivery counts, whatever becomes of it
                            if let Some(Err(why)) = in_order.as_mut().map(|in_order| in_order.takes(&msg)) {
                                return ends(format!("{why}: the unit starts again after what its engine holds"));
                            }
                            // the replay of another unit's dead letter
                            // (ADR-0015 Amendment C)
                            if msg.replay_elsewhere(&name) {
                                let _ = msg.ack();
                                continue;
                            }
                            if tx.send(msg).is_err() {
                                return;
                            }
                        }
                        metrics::observe_fetch(&name, n);
                    }
                    Err(e) => {
                        // A consumer deleted, alone or with its stream,
                        // delivers nothing again: the reader ends, and
                        // the attempt with it (below).
                        if sub.gone().is_some() {
                            return ends(e);
                        }
                        eprintln!("[vejas] {name}: pull: {e}");
                        thread::sleep(Duration::from_secs(1));
                    }
                }
            }
        });
        _reader = Some(Joined(attempt_stop.clone(), Some(reader)));
    }
    Ok(Reading { _reader, _no_reader })
}
