//! The reader of an attempt: the thread that pulls the unit's messages.

use super::*;

/// What reads for an attempt, for as long as it is kept.
pub(super) struct Reading {
    _reader: Option<Joined>,
    _no_reader: Option<std::sync::mpsc::Sender<bus::Message>>,
}

/// Start the reader of `consumer`, which hands what it pulls to `tx`.
pub(super) fn read(
    unit: &Attempt,
    consumer: &str,
    tx: std::sync::mpsc::Sender<bus::Message>,
    attempt_stop: &Arc<AtomicBool>,
    gone: &Arc<Mutex<Option<String>>>,
) -> Result<Reading, String> {
    let Attempt { handle, js, stream, consumes, lease, reader_waits, .. } = *unit;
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
        let stop = attempt_stop.clone();
        let waits = reader_waits.clone();
        let unit = handle.clone();
        let name = handle.spec.name.clone();
        let gone = gone.clone();
        // a lost lease ends the reader: it pulls nothing more
        let lost = lease.as_ref().map(|held| held.watcher());
        let reader = thread::spawn(move || {
            while RUNNING.load(Ordering::SeqCst)
                && !unit.stop.load(Ordering::SeqCst)
                && !stop.load(Ordering::SeqCst)
                && !lost.as_ref().is_some_and(|lost| lost())
            {
                if waits.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
                match sub.round() {
                    Ok(round) => {
                        let mut n = 0usize;
                        for msg in round {
                            n += 1;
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
                            *gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(e);
                            return;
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
