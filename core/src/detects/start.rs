//! The start of an attempt: the snapshot it restores, where it reads from,
//! and the consumer it makes.

use super::*;
use vejas_connector::durable;

/// What a unit with state says when the bus does not answer one of the
/// requests it does not run without: a NATS user with a publish allow-list
/// needs these `subjects` on it.
pub(super) fn unanswered(what: &str, e: &str, subjects: &str) -> String {
    format!(
        "{what} ({e}): a unit with state does not run without this answer, which takes the permission to publish \
         to {subjects}"
    )
}

/// The state of the bus stream; none when the server has no stream of that
/// name.
pub(super) fn stream_now(js: &bus::JetStream, stream: &str) -> Result<Option<bus::StreamState>, String> {
    js.stream_state_if_any(stream)
        .map_err(|e| unanswered(&format!("the bus stream {stream} cannot be read"), &e, &format!("$JS.API.STREAM.INFO.{stream}")))
}

/// The bus stream as a start finds it: where it starts and ends, and which
/// stream it is. Read once, before the snapshot is chosen and so before the
/// consumer is made: should the stream be made again in between, the unit
/// reads the new one from where its consumer is made on it.
#[derive(Clone, Copy)]
pub(super) struct Now {
    state: bus::StreamState,
    /// The connection it was read on (`bus::JetStream::connections`): one
    /// replaced since has the reader ask again what the stream holds.
    connection: u64,
}

impl Now {
    fn read(unit: &Attempt) -> Result<Now, String> {
        let Attempt { js, stream, .. } = *unit;
        let connection = js.connections();
        let state = stream_now(js, stream)?.ok_or_else(|| format!("there is no bus stream {stream}"))?;
        Ok(Now { state, connection })
    }

    pub(super) fn state(self) -> bus::StreamState {
        self.state
    }
}

/// What a start found of the unit as it was.
pub(super) struct Restored {
    /// The stream it reads, for a unit with state that reads one.
    pub(super) now: Option<Now>,
    /// Where the snapshot that decides of the start stands, whether it was
    /// restored or not. None when the unit has none that says it.
    pub(super) stand: Option<Stand>,
    /// The bus stream it is of, when it says.
    pub(super) snapshot_stream: Option<i64>,
    /// The store holds no snapshot of the unit at all.
    pub(super) none: bool,
    /// It reads a stream, and its snapshots stand on none ([`of_no_stream`]).
    pub(super) no_stream: bool,
    /// The engine holds its state.
    pub(super) restored: bool,
    /// Where a version without state got to, further than the snapshot that
    /// decides, or with none: the unit starts after it, without what it held.
    pub(super) read_on: Option<u64>,
    /// What it held and the engine does not hold: read again from the stream,
    /// or dropped (`rebuild`).
    pub(super) lost: Option<Lost>,
    pub(super) timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
}

/// Restore the unit's snapshot into its engine, or say what is lost or
/// dropped, and start its timers.
pub(super) fn restore(
    unit: &Attempt,
    mut heads: Vec<connectors::Head>,
    theirs: &[UnitConsumer],
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Restored, String> {
    let Attempt { handle, js, stream, subj_root, version, filters, timed, consumes, stateful, store, .. } = *unit;
    let Settings { idle_grace, .. } = *unit.settings;
    let version: &str = version;
    let mut stand: Option<Stand> = None;
    let mut restored = false;
    let mut lost: Option<Lost> = None;
    let mut snapshot_stream: Option<i64> = None;
    // The timers' clock: never earlier than this, or they stall (see
    // `ClockWatch`). Read off the snapshot restored, else the start.
    let mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>> = None;
    let none = heads.is_empty();
    // Before the restore: each type goes on being silent since its last
    // message came. A snapshot that does not say when that was, as those of
    // v0.8.0, has the silence count from the first message or tick.
    program.set_idle_grace(idle_grace);
    let now = if stateful && consumes { Some(Now::read(unit)?) } else { None };
    let mut read_on = read_without_state(theirs, filters);
    // The furthest of the unit's snapshots decides, whichever holding and
    // version stored it (`choice`). One of this version is restored. One of
    // another version says where to start: what the unit read, and raised,
    // under it is not read again, also for a rule put back as it was.
    let decides = loop {
        let Some(store) = &store else { break None };
        let (head, ours) = match choice(&heads, &version, &unit.load.text, consumes, now.and_then(|now| now.state.created)) {
            None => break None,
            Some(Choice::Restore(head)) => (head.clone(), true),
            Some(Choice::After(head)) => (head.clone(), false),
        };
        let read = connectors::snapshot_get(&store.objects, &head.object);
        if matches!(&read, Err(unread) if unread.for_good()) && !head.gone {
            // another one can stand at the same place, with its bytes
            for listed in heads.iter_mut().filter(|listed| listed.object == head.object) {
                listed.gone = true;
            }
            continue;
        }
        break Some((head, ours, read));
    };
    if let Some((head, ours, read)) = decides {
        // The snapshot's own header, when it is read: its holder may have
        // stored it again since it was listed.
        (stand, snapshot_stream) = match &read {
            Ok(Some(snap)) => {
                let stand = stand_of(snap.at(), snap.stored, &heads);
                (stand.map(|stand| stand.looked_to(snap.looked).with_fed(snap.fed).told_by(snap.told)), snap.stream_created)
            }
            _ => (stand_of(head.at, head.stored, &heads), head.at.stream_created),
        };
        // the snapshot decides unless that version read after it
        read_on = read_on
            .filter(|&seq| stand.zip(now).is_some_and(|(stand, now)| read_after(&stand, snapshot_stream, &now.state, seq)));
        match read {
            Ok(None) => return Err(format!("its snapshot {} is gone since it was listed: the start tries again", head.object)),
            Err(bus::Unread::Failed(e)) => return Err(format!("its snapshot {} cannot be read: {e}", head.object)),
            read if read_on.is_some() => {
                let (seq, at) = (read_on.unwrap_or_default(), stand.map_or(head.at.seq, |stand| stand.seq));
                let streams = match read {
                    Ok(Some(snap)) => reset_streams(&snap.state, program),
                    _ => 1,
                };
                eprintln!(
                    "[vejas] {}: a version of it without state read {stream} up to seq {seq}, after its snapshot \
                     (stream seq {at}): it starts after {seq} without what it held",
                    handle.spec.name
                );
                if streams > 0 {
                    losses.reset(&handle.spec.name, streams, js, subj_root);
                }
                // what that version read did not go unread (`aged_out`)
                stand = stand.map(|stand| stand.looked_to(seq));
            }
            Err(unread) => {
                let why = format!("its snapshot {} (stream seq {}): {unread}", head.object, head.at.seq);
                if ours {
                    lost = Some(Lost { why, streams: 1, taken_at: Some(head.taken_at), told: head.told });
                } else {
                    eprintln!("[vejas] {}: {why}: dropped, the unit starts after it without what it held", handle.spec.name);
                    losses.reset(&handle.spec.name, 1, js, subj_root);
                }
            }
            // a program that cannot be read again keeps the rest of its state
            Ok(Some(snap)) if ours && read_again_for_joins(snap.told, program) => {
                lost = Some(Lost {
                    why: format!("its snapshot (stream seq {}): 0.8.0 kept nothing of a join", snap.seq),
                    streams: reset_streams(&snap.state, program).max(1),
                    taken_at: Some(snap.taken_at),
                    told: None,
                });
            }
            Ok(Some(snap)) if ours => {
                let mark = SnapshotMark::of(&snap);
                let back = if guard.drops(&mark) {
                    Err("the engine panicked on it twice".to_string())
                } else {
                    guard.restoring = Some(mark);
                    #[cfg(feature = "test-faults")]
                    faults::restore(&handle.spec.name);
                    let back = program.restore(&snap.state);
                    guard.restoring = None;
                    back.map_err(|e| format!("the engine refuses it: {e}"))
                };
                match back {
                    Ok(()) => {
                        eprintln!(
                            "[vejas] {}: restored its snapshot ({} bytes, stream seq {}, taken {}s ago)",
                            handle.spec.name,
                            snap.state.len(),
                            snap.seq,
                            now_secs().saturating_sub(snap.taken_at)
                        );
                        let joins = joins_not_saved(snap.told, program);
                        if joins > 0 {
                            eprintln!(
                                "[vejas] {}: 0.8.0 kept nothing of a join, and this program's state cannot be read again: \
                                 a pair whose first event came before the upgrade is not found",
                                handle.spec.name
                            );
                            losses.reset(&handle.spec.name, joins, js, subj_root);
                        }
                        restored = true;
                        guard.snapshot_at(snap.seq);
                        if timed {
                            timers_clock = timer_clock_of(&snap.state);
                        }
                    }
                    Err(e) => {
                        lost = Some(Lost {
                            why: format!("its snapshot (stream seq {}): {e}", snap.seq),
                            // a program of timers alone loses their schedules
                            streams: reset_streams(&snap.state, program).max(1),
                            taken_at: Some(snap.taken_at),
                            told: snap.told,
                        });
                    }
                }
            }
            Ok(Some(snap)) => {
                // What that program held is dropped: never in silence.
                let streams = reset_streams(&snap.state, program);
                eprintln!(
                    "[vejas] {}: its snapshot is of another version of the program ({} ≠ {}): ignored, \
                     {streams} stream(s) start again without what they held",
                    handle.spec.name, snap.version, version
                );
                if streams > 0 {
                    losses.reset(&handle.spec.name, streams, js, subj_root);
                }
            }
        }
    }
    // Timers run on the wall clock, which the host owns (TimerClock::Host).
    // The first `fire_due` starts their schedules and fires nothing; a
    // restored schedule needs none, and the loop fires what came due
    // while the unit was down: once, the periods it missed counted.
    if timed && program.next_deadline().is_none() {
        let now = varpulis_engine::Utc::now();
        program.fire_due(now).map_err(|e| format!("start the timers: {e}"))?;
        timers_clock = Some(now);
    }
    // A program without a consumer has no stream position to stand for.
    if !consumes {
        stand = None;
    }
    let no_stream = now.is_some() && of_no_stream(&heads, unit.place);
    Ok(Restored { now, stand, snapshot_stream, none, no_stream, restored, read_on, lost, timers_clock })
}

/// Where a unit with state stands on the bus stream as it is now, and what
/// that stream was as it was read.
#[derive(Clone, Copy, Default)]
pub(super) struct Place {
    pub(super) stand: Stand,
    /// Which stream it is, by the name the unit's snapshots have: one of the
    /// two that two servers can give it.
    pub(super) stream_created: Option<i64>,
    /// The stream's first sequence, and its last: up to there is the start's
    /// backlog.
    pub(super) stream_first: u64,
    pub(super) stream_end: u64,
    /// The connection it was read on (`bus::JetStream::connections`).
    pub(super) connection: u64,
    /// It is the stream that the unit read up to there ([`Ground::Same`]).
    pub(super) same: bool,
}

/// When the stream stored the message the unit stands at, as it holds it
/// now; none when it holds none there. A start asks it, and so does the
/// reader once its connection was replaced (`reader`). A unit that stands
/// before the first message asks for that one, and leaves the answer aside:
/// a permission that is missing shows as the unit first starts.
pub(super) fn stored_at(js: &bus::JetStream, stream: &str, seq: u64) -> Result<Option<i64>, String> {
    let found = js.message_stored(stream, seq.max(1)).map_err(|e| not_looked_up(&format!("the message at seq {seq}"), stream, &e))?;
    Ok(found.filter(|_| seq > 0))
}

fn not_looked_up(message: &str, stream: &str, e: &str) -> String {
    unanswered(&format!("{message} of {stream} cannot be looked up"), e, &format!("$JS.API.STREAM.MSG.GET.{stream}"))
}

/// The message that comes next to the unit after `after`, as the stream holds
/// it, whether a delivery can bring it or not.
pub(super) struct Next {
    pub(super) mark: MessageMark,
    subject: String,
    payload: Vec<u8>,
    /// Why no delivery brings it (`bus::unreadable_headers`).
    unreadable: Option<String>,
}

pub(super) fn next_message(js: &bus::JetStream, stream: &str, filters: &[String], after: u64) -> Result<Option<Next>, String> {
    let mut next: Option<bus::HeldMessage> = None;
    for subject in filters {
        let held = js
            .next_message(stream, subject, after + 1)
            .map_err(|e| not_looked_up(&format!("the message that comes after seq {after}"), stream, &e))?;
        next = next.into_iter().chain(held).min_by_key(|held| held.sequence);
    }
    let Some(held) = next else { return Ok(None) };
    let bytes = |text: &str| {
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, text)
            .map_err(|e| format!("the server gives the message at seq {} of {stream} in no base64: {e}", held.sequence))
    };
    let headers = held.headers.as_deref().map(bytes).transpose()?;
    Ok(Some(Next {
        mark: MessageMark { seq: held.sequence, stored: held.stored },
        payload: bytes(&held.payload)?,
        unreadable: headers.and_then(|wire| bus::unreadable_headers(&wire)).map(|why| format!("its headers cannot be read: {why}")),
        subject: held.subject,
    }))
}

/// Why no delivery brings the message that comes next to the unit after
/// `after`, and its sequence, when that is so.
pub(super) fn unreadable_after(js: &bus::JetStream, stream: &str, filters: &[String], after: u64) -> Result<Option<(u64, String)>, String> {
    Ok(next_message(js, stream, filters, after)?.and_then(|next| Some((next.mark.seq, next.unreadable?))))
}

/// Go past the messages that come next to the unit and that no delivery
/// brings, up to the first that one can. Each is a dead letter: its payload,
/// and none of its headers. While the queue refuses the letter, the unit
/// waits at the message: it starts once the letter is written.
fn pass_unreadable(unit: &Attempt, consumer: &str, stand: &mut Stand, guard: &mut PanicGuard) -> Result<(), String> {
    let Attempt { handle, js, stream, version, filters, lease, .. } = *unit;
    let name = &handle.spec.name;
    while RUNNING.load(Ordering::SeqCst)
        && !handle.stop.load(Ordering::SeqCst)
        && !lease.as_ref().is_some_and(|held| held.lost())
    {
        let Some(next) = next_message(js, stream, filters, stand.seq)? else { break };
        let Some(err) = next.unreadable else { break };
        let seq = next.mark.seq;
        if !guard.was_lettered(next.mark) {
            let id = letter_id(unit.place, version, stream, next.mark);
            let headers = vejas_connector::Envelope::default();
            let stored = letter_once(js, &connectors::Died {
                unit: name,
                subject: &next.subject,
                attempts: 1,
                error: &err,
                payload: &next.payload,
                version,
                trace: None,
                message: Some(seq),
                consumer,
                stored: next.mark.stored,
                received: None,
                carried: &headers,
            }, &id)
                .map_err(|refusal| format!("stream seq {seq}: {err}, and its dead letter failed: {refusal}"))?;
            if stored {
                metrics::inc_dead_letter(name);
            }
            metrics::observe(name, false, 0, 0.0);
            guard.lettered(next.mark, false);
            eprintln!("[vejas] {name}: stream seq {seq}: {err}: a dead letter, and the unit reads on after it");
        }
        stand.pass(next.mark);
        guard.got_past = true;
    }
    guard.looks = false;
    Ok(())
}

/// Find where the unit stands: at the snapshot that decides, else where its
/// readers got to, else before the stream's first message. Then ask the
/// stream what it holds there ([`ground`]). What the unit cannot read any
/// more is said, and counted.
fn place(
    unit: &Attempt,
    from: &mut Restored,
    Now { state: now, connection }: Now,
    theirs: &[UnitConsumer],
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Place, String> {
    let Attempt { handle, js, stream, subj_root, .. } = *unit;
    let name = &handle.spec.name;
    let state = if from.restored { "keeps its state and " } else { "" };
    // Where the unit starts after, by what its consumers acked, when that is
    // further than the snapshot. A version without state that read further
    // says it alone (`restore`): what the consumers of a version with state
    // still hold unread was behind its snapshot. Else, for a start that
    // restored nothing, the readers of any holding ([`got_to`]): a holder that
    // lost its lease leaves its consumer to tell it, and what was read before
    // it is not read again. A restored snapshot says more than they do.
    let readers = || got_to(theirs, unit.filters).filter(|&floor| floor > 0 && !from.restored);
    let floor = from.read_on.or_else(readers);
    // a unit that is new on the bus stands after what was stored before it
    // was loaded
    let floor = match new_on_bus(from, theirs) {
        true => Some(durable::starts_at(js, stream, unit.load.at)? - 1),
        false if takes_up_a_subject(from.restored, theirs, unit.filters) => {
            floor.max(Some(durable::starts_at(js, stream, unit.load.at)? - 1))
        }
        false => floor,
    };
    // What a version with state read is in its snapshot, and there is none. A
    // durable that does not say whose it was, as those of v0.8.0, can be of a
    // version without state, which held nothing.
    let with_state = theirs.iter().any(|c| !durable::is_of_subject(unit.durable, &c.name));
    if let (true, true, Some(floor)) = (from.none && from.read_on.is_none(), with_state, floor) {
        let store = &vejas_connector::names::here().detect_state;
        let why = format!("it read {stream} up to seq {floor}, and {store} holds no snapshot of it");
        let taken_at = match unit.store {
            Some(store) => connectors::last_unread(&store.objects, unit.place)?,
            None => None,
        };
        from.lost = Some(Lost { why, streams: u64::from(theirs.iter().any(|c| c.held)), taken_at, told: None });
    }
    let (stand, created, read_to) = begins(from.stand, from.snapshot_stream, floor, &now);
    let found = stored_at(js, stream, stand.seq)?;
    let ground = ground(&stand, created, &now, found);
    let stand = match ground {
        Ground::Same => {
            let went = aged_out(read_to, now.first_seq);
            let last = now.first_seq.saturating_sub(1);
            if went > 0 {
                eprintln!(
                    "[vejas] {name}: the bus stream {stream} holds nothing from seq {} to {last} any more, by age, by \
                     size or by a purge: what the unit had to read there, if anything, it did not read",
                    last + 1 - went
                );
                metrics::add_aged_out(name, went);
            }
            // A consumer of the unit can stand further than what went.
            if went > 0 && stand.seq < last { stand.moved_to(last, None) } else { stand.stored_at(found) }
        }
        // A snapshot names the stream its sequence is of. When another
        // stream of the same name was made since, that sequence says
        // nothing of this one: the unit reads this stream from its first
        // message.
        Ground::Remade => {
            let first = now.first_seq.max(1);
            eprintln!(
                "[vejas] {name}: the bus stream {stream} was made again since its snapshot at stream seq {at}: \
                 the unit {state}reads the new stream from seq {first}; what the old stream \
                 held after seq {at}, if anything, was not read",
                at = stand.seq
            );
            losses.reset(name, 1, js, subj_root);
            guard.stream_made_again();
            Stand::at(0, first - 1, None)
        }
        Ground::CutBack(took) => {
            let last = js
                .last_stored_by(stream, took)
                .map_err(|e| format!("where the bus stream {stream} goes on after what the unit read cannot be told: {e}"))?;
            eprintln!(
                "[vejas] {name}: the bus stream {stream} lost the message the unit stands at, seq {}, and gives its \
                 sequence to another: the unit {state}reads what was stored since, from seq {}",
                stand.seq,
                last + 1
            );
            losses.reset(name, 1, js, subj_root);
            guard.stream_made_again();
            stand.back_to(last, stored_at(js, stream, last)?)
        }
        Ground::PastEnd => {
            eprintln!(
                "[vejas] {name}: the bus stream {stream} ends at seq {}, before seq {}, where the unit stands, and \
                 nothing says when it stored that message: the unit {state}reads what comes after the stream's \
                 end; a message stored since under a sequence up to there, if there is one, is not read",
                now.last_seq, stand.seq
            );
            losses.reset(name, 1, js, subj_root);
            guard.stream_made_again();
            stand.back_to(now.last_seq, stored_at(js, stream, now.last_seq)?)
        }
    };
    // The snapshots keep one name whichever server answers, as the message
    // they stand at says which stream it is. Where nothing says when that was
    // stored, the name alone does: the one the server gives now.
    let stream_created = if stand.stored.is_some() { created.or(now.created) } else { now.created.or(created) };
    Ok(Place {
        stand,
        stream_created,
        stream_first: now.first_seq,
        stream_end: now.last_seq,
        connection,
        same: ground == Ground::Same,
    })
}

/// A unit that has no consumer, and no snapshot that stands on a stream: none
/// at all, or those of a rule of timers alone.
fn new_on_bus(from: &Restored, theirs: &[UnitConsumer]) -> bool {
    theirs.is_empty() && from.stand.is_none() && (from.none || from.no_stream)
}

/// Whether a unit that restored nothing and has nothing waiting reads a
/// subject that none of its consumers `theirs` read: what that subject held as
/// the file was loaded was never the unit's to read.
fn takes_up_a_subject(restored: bool, theirs: &[UnitConsumer], wanted: &[String]) -> bool {
    let read = |subject: &String| theirs.iter().any(|c| c.filters.iter().any(|f| vejas_connector::subject::covers(f, subject)));
    !restored && !theirs.is_empty() && !theirs.iter().any(|c| c.behind.is_some()) && !wanted.iter().all(read)
}

/// `theirs`, each that has something left standing right before the first
/// message left to it: on a subject where little comes, the last one it acked
/// is far back, and the others were read since.
pub(super) fn before_what_is_left(unit: &Attempt, mut theirs: Vec<UnitConsumer>) -> Result<Vec<UnitConsumer>, String> {
    for consumer in theirs.iter_mut().filter(|c| !c.filters.is_empty()) {
        if let Some(floor) = consumer.behind {
            consumer.behind = next_message(unit.js, unit.stream, &consumer.filters, floor)?.map(|next| next.mark.seq - 1);
        }
    }
    Ok(theirs)
}

/// Where the readers of a unit got to: how far each subject is read, part by
/// part ([`durable::read_to`]). A part read to the end says nothing. The
/// lowest of the others, and no further than the furthest floor of all, after
/// which a part read to the end can have messages since.
fn got_to(theirs: &[UnitConsumer], wanted: &[String]) -> Option<u64> {
    let read = |c: &UnitConsumer| c.behind.map_or(durable::ReadTo::End, durable::ReadTo::Seq);
    let readers = || theirs.iter().map(|c| (c.filters.as_slice(), read(c)));
    let lowest = wanted.iter().filter_map(|subject| durable::read_to(subject, readers())).min();
    let furthest = theirs.iter().map(|c| c.floor).max()?;
    match lowest {
        Some(durable::ReadTo::Seq(place)) => Some(place.min(furthest)),
        _ => Some(furthest),
    }
}

/// Where the versions of a unit without state got to on the subjects
/// `wanted`: [`got_to`] over the consumers they read that hold some of them.
/// None when they acked nothing.
fn read_without_state(theirs: &[UnitConsumer], wanted: &[String]) -> Option<u64> {
    let meets = |c: &&UnitConsumer| c.filters.iter().any(|f| wanted.iter().any(|w| subject::meet(f, w).is_some()));
    let read: Vec<UnitConsumer> = theirs.iter().filter(|c| c.stateless).filter(meets).cloned().collect();
    got_to(&read, wanted).filter(|&seq| seq > 0 && read.iter().any(|c| c.acked))
}

/// Where an attempt begins: the consumers it reads, and where it stands.
pub(super) struct Begun {
    /// The consumer of the unit: the one a unit with state made, the first of
    /// those a unit without reads.
    pub(super) consumer: String,
    /// All it reads: one, but for a unit without state whose subjects are read
    /// through several ([`durable::shared`]).
    pub(super) read: Vec<String>,
    pub(super) place: Place,
    /// The last connection on which the stream was found to hold what the
    /// unit read last (`bus::JetStream::connections`): by the start, then by
    /// the reader each time the connection was replaced.
    pub(super) checked_on: Arc<AtomicU64>,
    /// No snapshot of this version stands there: one is owed.
    pub(super) owes: bool,
    /// The snapshot that the start tried: when it began and ended, and the
    /// size of what it stored.
    pub(super) tried: Option<(Instant, Instant, Option<usize>)>,
    /// The consumers of former holders whose removal got no answer.
    pub(super) left: Vec<String>,
}

/// Where a unit begins, before it makes or deletes anything on the bus.
pub(super) struct Placed {
    pub(super) place: Place,
    /// The consumer of the unit, or its durable.
    consumer: String,
    /// Those it read, of any holding and version ([`readers`]).
    theirs: Vec<UnitConsumer>,
    /// It had nothing on the bus: no consumer, no snapshot.
    new: bool,
}

/// Find where the unit begins, and what it held there that nothing gives back
/// but the stream.
pub(super) fn placed(
    unit: &Attempt,
    from: &mut Restored,
    listed: Option<Vec<UnitConsumer>>,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Placed, String> {
    let consumer = match unit.holding {
        Some(holding) => holding_consumer(unit.durable, holding),
        None => unit.durable.clone(),
    };
    let theirs = match listed {
        Some(theirs) => theirs,
        None => readers(unit)?,
    };
    let new = new_on_bus(from, &theirs);
    let place = match from.now {
        Some(now) => place(unit, from, now, &theirs, losses, guard)?,
        None => Place::default(),
    };
    Ok(Placed { place, consumer, theirs, new })
}

/// Make the consumer of a unit with state where its engine stands and delete
/// the others it read, or bind a unit without state to those that read its
/// subjects, and take a first snapshot when it restored none. None: its lease was
/// lost meanwhile.
pub(super) fn begin(
    unit: &Attempt,
    from: &Restored,
    Placed { mut place, mut consumer, theirs, new }: Placed,
    names: &[(&str, String)],
    program: &varpulis_engine::Program,
    guard: &mut PanicGuard,
) -> Result<Option<Begun>, String> {
    let Attempt { handle, js, stream, version, filters, durable, consumes, stateful, lease, holding, store, .. } = *unit;
    // A program with state has its consumer made again at each start,
    // after where it stands (`place`). A message at or before that is
    // then one this engine took in, and it is not fed again (`Stand`),
    // and the consumer numbers its deliveries from 1 (`Order`). A
    // stateless program reads through the consumers it shares with other
    // instances, and changes none of them ([`durable::shared`]): a message
    // delivered again alerts again.
    //
    // Under a lease, the consumer is its holding's own
    // (`holding_consumer`), and the unit deletes every other one it
    // read, once it is sure it holds its key. A holder that stalled
    // past its lease, and wakes, pulls and acks on a consumer that
    // is gone: never on this one, whose messages it would take from
    // this holder. Without a lease it is the durable, as before
    // leases.
    if from.now.is_some() && guard.looks {
        pass_unreadable(unit, &consumer, &mut place.stand, guard)?;
    }
    // A unit with state names itself and its place in its consumer's
    // metadata, and its holding under a lease: the next holder of the place
    // finds by them the consumers it reads the floors of and deletes, and a
    // replay of a dead letter the consumer that reads now.
    let own = stateful.then_some((handle.spec.name.as_str(), unit.place));
    let metadata = said_by_consumer(own, names, holding.as_deref());
    let create = |start: Option<u64>| {
        js.create_pull_consumer_as(&stream, &consumer, &filters, connectors::ack_wait(), start, None, &metadata)
    };
    // The consumers of a unit with state that go once this attempt's is made
    // (below). Unleased, none that a holding made: it may be the consumer of
    // a holder that runs now, beside this one. A unit without state deletes
    // none, and one that dropped its `.from()`s no durable: another instance
    // may read it.
    // each with whether a holding made it, whose name is never used again
    let others: Vec<(String, bool)> = theirs
        .iter()
        .filter(|c| stateful && c.name != consumer && match consumes {
            true => holding.is_some() || c.holding.is_none(),
            false => holding.is_some() && c.holding.is_some(),
        })
        .map(|c| (c.name.clone(), c.holding.is_some()))
        .collect();
    let mut left = Vec::new();
    let mut read = Vec::new();
    if !consumes {
        if from.restored {
            metrics::observe_restore(&handle.spec.name, 0);
        }
    } else if stateful {
        let start = place.stand.seq + 1;
        // The server cannot move an existing consumer: re-create it.
        let _ = js.delete_consumer(&stream, &consumer);
        create(Some(start))?;
        // The unit asks this again whenever nothing comes, to tell that it
        // read everything: without an answer, silence would close nothing.
        js.consumer_info(stream, &consumer).map_err(|e| {
            unanswered("the consumer of the unit cannot be read", &e, &format!("$JS.API.CONSUMER.INFO.{stream}.*"))
        })?;
        if from.restored {
            metrics::observe_restore(&handle.spec.name, start);
        }
    } else {
        let start = || kept_from(unit, &theirs);
        let name = &handle.spec.name;
        read = durable::shared(js, stream, name, durable, filters, connectors::ack_wait(), None, &start, unit.load)?;
        consumer = read.first().cloned().ok_or("no subject to read")?;
    }
    // The unit's other consumers go, now that this attempt's holds
    // where it starts: under a lease, once a renewal says this holder
    // still holds its key (`Lease::fence`). What it deletes it listed
    // before that renewal, when no holding after its own had made a
    // consumer: a holder that stalls past its lease between the
    // renewal and the deletes deletes none of the next holder's. A
    // consumer a holder reads that goes all the same (by hand, say)
    // only starts its attempt again: its reader finds it gone, and
    // the attempt restores its snapshot (#125). What it fed since is
    // fed again, a duplicate and never a loss.
    if !others.is_empty() {
        if lease.as_ref().is_some_and(|held| !held.fence()) {
            // The next holder may have listed the unit's consumers before
            // this one was made: this holding, whose name it has, deletes it.
            let _ = js.delete_consumer(&stream, &consumer);
            return Ok(None);
        }
        for (name, of_a_holding) in &others {
            // Under a lease, that of a holding is asked again while the
            // attempt runs ([`Left`]): a later removal takes nothing from
            // anybody.
            if js.remove_consumer(&stream, name).is_err() && *of_a_holding && lease.is_some() {
                left.push(name.clone());
            }
        }
    }
    // Where the consumer acked everything, as it starts. The messages
    // the guard keeps up to there never come back: it forgets them
    // (ADR-0015, Amendment E).
    let floor = match (consumes, stateful) {
        (false, _) => None,
        (true, true) => Some(place.stand.seq),
        // the lowest of them: what is past it can still come
        (true, false) => read.iter().filter_map(|name| js.ack_floor(stream, name).ok()).min(),
    };
    if stateful && consumes {
        read = vec![consumer.clone()];
    }
    if let Some(floor) = floor {
        guard.message.acked_to(floor);
    }
    // A first snapshot where the unit stands, unless the one restored
    // stands there: a crash before the first cadence still replays from
    // here rather than resuming past events the state never saw. It names
    // the stream as it is now, and when the message it stands at was
    // stored, which a snapshot of an earlier release does not say.
    let mut owes = !from.restored || (consumes && (from.stand != Some(place.stand) || from.snapshot_stream != place.stream_created));
    let mut tried = None;
    if let (Some(store), true) = (&store, owes) {
        let began = Instant::now();
        let taken = snapshot_unit(store, &handle.spec.name, &version, place.stream_created, &program, &place.stand);
        tried = Some((began, Instant::now(), taken.as_ref().ok().copied()));
        match taken {
            Ok(_) => {
                owes = false;
                guard.snapshot_at(place.stand.seq);
            }
            Err(e) => eprintln!("[vejas] {}: first snapshot: {e}", handle.spec.name),
        }
    }
    if new && stateful && consumes {
        durable::say_new(js, stream, &handle.spec.name, &consumer, filters, place.stand.seq + 1);
    }
    Ok(Some(Begun { consumer, read, checked_on: Arc::new(AtomicU64::new(place.connection)), place, owes, tried, left }))
}

/// The metadata of a unit's consumer: `own` is the name and the place of a
/// unit with state, `names` what [`durable::names_at`] gave for it.
fn said_by_consumer<'a>(
    own: Option<(&'a str, &'a str)>,
    names: &'a [(&'a str, String)],
    holding: Option<&'a str>,
) -> Vec<(&'a str, &'a str)> {
    let mut said = Vec::new();
    if let Some((unit, place)) = own {
        said.push(("vejas_unit", unit));
        said.push(("vejas_place", place));
        said.extend(names.iter().map(|(key, says)| (*key, says.as_str())));
    }
    said.extend(holding.map(|holding| ("vejas_term", holding)));
    said
}

/// Every consumer read at the unit's place, with where each acked: those
/// their metadata give to it, of any holding and version, and its durable.
/// Read before any of them goes. For a unit with state, a listing
/// that fails fails the attempt, which starts again: the unit never
/// starts where it cannot tell what its readers acked. A stateless
/// unit reads its durable alone, as it did before units with state
/// took a lease, and says so: it then deletes no consumer a version
/// with state left, and where it has no durable yet, it starts
/// after the furthest snapshot alone. A list that lacks a consumer of
/// the unit fails the attempt of both.
pub(super) fn readers(unit: &Attempt) -> Result<Vec<UnitConsumer>, String> {
    let Attempt { handle, js, stream, place, durable, stateful, .. } = *unit;
    // a renamed unit has its holdings under the durable of its place too
    let of_place = durable_of(&Kind::Detect, place);
    let own = |name: &str| is_named_after(name, durable) || is_named_after(name, &of_place);
    let alive = || RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst);
    let theirs = match js.consumers_whole(&stream, &own, &alive) {
        Ok(all) => unit_consumers(&all, &handle.spec.name, place, &durable),
        Err(bus::Unlisted::NotWhole(said)) => return Err(said),
        Err(bus::Unlisted::NoList(e)) if stateful => {
            let subject = format!("$JS.API.CONSUMER.LIST.{stream}");
            return Err(unanswered(&format!("the consumers of {stream} cannot be listed"), &e, &subject));
        }
        Err(bus::Unlisted::NoList(e)) => {
            eprintln!(
                "[vejas] {}: the consumers of {stream} cannot be listed ({e}): it reads its durable {durable} \
                 alone, as before units with state took a lease (to list them takes the permission to \
                 publish to $JS.API.CONSUMER.LIST.{stream})",
                handle.spec.name
            );
            let info: Vec<Value> = js.consumer_info(&stream, &durable).ok().into_iter().collect();
            unit_consumers(&info, &handle.spec.name, place, &durable)
        }
    };
    Ok(theirs)
}

/// Where a consumer of a unit without state starts, asked when one is to be
/// made: after where a version with state read the stream to, not from the
/// stream's first message, so that the unit alerts on what came since, as
/// that version would have. Another runtime that still runs it stands by, or
/// has its consumer made again.
fn kept_from(unit: &Attempt, theirs: &[UnitConsumer]) -> Result<Option<u64>, String> {
    let Attempt { handle, js, stream, .. } = *unit;
    // the snapshots a version with state left of the stream as
    // it is now, which a stateless unit reads none of otherwise
    let now = js.stream_state(&stream).ok().and_then(|st| st.created);
    let store = format!("OBJ_{}", vejas_connector::names::here().detect_state);
    let kept = js.stream_state_if_any(&store).map(|there| there.is_some()).unwrap_or_else(|e| {
        eprintln!(
            "[vejas] {}: whether a version with state ran before it cannot be told ({e}): it starts as one that is \
             new on the bus (give the permission to publish to $JS.API.STREAM.INFO.{store})",
            handle.spec.name
        );
        false
    });
    // one that a release before left is taken as the store opens
    let heads = match kept || vejas_connector::carry::ran_before(&js)? {
        true => connectors::snapshot_heads(&connectors::open_state_store(&js)?, unit.place)?,
        false => Vec::new(),
    };
    // what the durables without a holding have read is for the choice of
    // the consumers to say, subject by subject
    let acked = theirs.iter().filter(|c| c.holding.is_some()).map(|c| c.floor).filter(|&floor| floor > 0);
    let read = connectors::furthest_seq(&heads, now).into_iter().chain(acked).max().map(|seq| seq + 1);
    // a holding's consumer that acked nothing: all it reads is still to be read
    Ok(read.or_else(|| theirs.iter().any(|c| c.holding.is_some()).then_some(1)))
}

#[cfg(test)]
mod got_to_tests {
    use super::{got_to, new_on_bus, of_no_stream, read_without_state, said_by_consumer, takes_up_a_subject, Restored, UnitConsumer};
    use crate::connectors::{Head, Position};
    use crate::detects::position::Stand;

    #[test]
    fn a_unit_is_new_without_a_consumer_and_a_snapshot_on_a_stream() {
        let head = |object: &str, text: Option<&str>, created: Option<i64>, seq: u64, gone: bool| Head {
            object: object.into(),
            version: "v".into(),
            text: text.map(str::to_string),
            at: Position { stream_created: created, era: 0, seq },
            stored: None,
            taken_at: 0,
            told: None,
            gone,
        };
        let timers = || head("detect:r/1-a", Some("t"), None, 0, false);
        let rows = [
            ("those of timers alone", vec![timers(), head("detect:r", Some("t"), None, 0, false)], true),
            ("one of a release that said no program, under a holding", vec![head("detect:r/1-a", None, None, 0, false)], true),
            ("no snapshot", vec![], false),
            ("one on a stream", vec![timers(), head("detect:r/2-b", Some("t"), Some(7), 0, false)], false),
            ("one of a release that named no stream", vec![head("detect:r", None, None, 12, false)], false),
            ("one of a release that said neither", vec![timers(), head("detect:r", None, None, 0, false)], false),
            ("one whose bytes are gone", vec![head("detect:r/1-a", Some("t"), None, 0, true)], false),
        ];
        for (what, heads, none) in rows {
            assert_eq!(of_no_stream(&heads, "detect:r"), none, "{what}");
        }
        let restored = |none, no_stream, stand| Restored {
            now: None,
            stand,
            snapshot_stream: None,
            none,
            no_stream,
            restored: false,
            read_on: None,
            lost: None,
            timers_clock: None,
        };
        assert!(new_on_bus(&restored(true, false, None), &[]));
        assert!(new_on_bus(&restored(false, true, None), &[]));
        assert!(!new_on_bus(&restored(false, false, None), &[]), "a snapshot that says no place for another reason");
        assert!(!new_on_bus(&restored(false, false, Some(Stand::at(0, 3, None))), &[]));
        assert!(!new_on_bus(&restored(false, true, None), &[consumer(None, &[], 0, false)]));
    }

    #[test]
    fn the_consumer_of_a_renamed_rule_says_its_place_and_its_names() {
        let names = [("vejas_was", r#"{"detect:a":7}"#.to_string()), ("vejas_since", "6".to_string())];
        let said = said_by_consumer(Some(("detect:b", "detect:a")), &names, Some("41-x"));
        let all = [
            ("vejas_unit", "detect:b"),
            ("vejas_place", "detect:a"),
            ("vejas_was", r#"{"detect:a":7}"#),
            ("vejas_since", "6"),
            ("vejas_term", "41-x"),
        ];
        assert_eq!(said, all);
        assert_eq!(said_by_consumer(None, &names, None), []);
    }

    #[test]
    fn a_version_without_state_says_what_it_read_of_the_subjects_wanted() {
        let without = |holding, filters: &[&str], floor, behind| UnitConsumer {
            stateless: true,
            acked: true,
            ..consumer(holding, filters, floor, behind)
        };
        // asked where its first message left is
        let left = |filters: &[&str], floor, place, acked| UnitConsumer { behind: Some(place), acked, ..without(None, filters, floor, true) };
        let both: &[&str] = &["vx.a", "vx.b"];
        let wanted = ["vx.a".to_string(), "vx.b".to_string()];
        // beside each, the consumer that a version with state left, unread
        // from further back
        let stale = || consumer(Some("1"), both, 5, true);
        let rows = [
            ("behind", vec![stale(), without(None, both, 40, true)], Some(40)),
            ("read to the end", vec![stale(), without(None, &["vx.a"], 40, false)], Some(40)),
            (
                "two durables of subjects",
                vec![stale(), without(None, &["vx.a"], 40, true), without(None, &["vx.b"], 30, true)],
                Some(30),
            ),
            ("one comes on a quiet subject", vec![left(&["vx.a"], 3, 309, true), without(None, &["vx.b"], 300, false)], Some(300)),
            ("one in hand on a quiet subject", vec![left(&["vx.a"], 3, 290, true), without(None, &["vx.b"], 300, false)], Some(290)),
            ("the first of a subject", vec![left(&["vx.a"], 3, 290, false), without(None, &["vx.b"], 300, false)], Some(290)),
            ("one comes on a busy subject", vec![without(None, &["vx.a"], 3, false), left(&["vx.b"], 300, 309, true)], Some(300)),
            ("a wider subject", vec![without(None, &["vx.*"], 40, true)], Some(40)),
            ("another subject", vec![stale(), without(None, &["vx.c"], 40, false)], None),
            ("it says nothing", vec![stale(), consumer(None, both, 40, false)], None),
            ("nothing read", vec![left(both, 0, 0, false)], None),
            ("nothing acked", vec![left(both, 100, 119, false)], None),
        ];
        for (what, theirs, read) in rows {
            assert_eq!(read_without_state(&theirs, &wanted), read, "{what}");
        }
    }

    #[test]
    fn a_subject_is_taken_up_when_nothing_waits_and_none_read_it() {
        let wanted = |all: &[&str]| all.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let caught_up = || vec![consumer(Some("1"), &["vx.quiet"], 3, false)];
        let waits = vec![consumer(Some("1"), &["vx.quiet"], 3, true)];
        let rows = [
            ("a subject added", false, caught_up(), &["vx.quiet", "vx.mid"][..], true),
            ("a subject replaced", false, caught_up(), &["vx.mid"], true),
            ("the same subjects", false, caught_up(), &["vx.quiet"], false),
            ("a message waits", false, waits, &["vx.quiet", "vx.mid"], false),
            ("no consumer", false, vec![], &["vx.mid"], false),
            ("a snapshot restored", true, caught_up(), &["vx.mid"], false),
        ];
        for (what, restored, theirs, subjects, taken) in rows {
            assert_eq!(takes_up_a_subject(restored, &theirs, &wanted(subjects)), taken, "{what}");
        }
    }

    fn consumer(holding: Option<&str>, filters: &[&str], floor: u64, behind: bool) -> UnitConsumer {
        UnitConsumer {
            name: String::new(),
            holding: holding.map(str::to_string),
            floor,
            filters: filters.iter().map(|f| f.to_string()).collect(),
            behind: behind.then_some(floor),
            held: false,
            stateless: false,
            acked: false,
            created: None,
            info: serde_json::Value::Null,
        }
    }

    #[test]
    fn a_unit_goes_on_after_the_furthest_reader_of_each_subject() {
        let wanted = ["vx.a".to_string(), "vx.b".to_string()];
        let both: &[&str] = &["vx.a", "vx.b"];
        let rows = [
            ("two former holdings", vec![consumer(Some("1"), both, 100, true), consumer(Some("2"), both, 500, true)], Some(500)),
            (
                "one subject read to the end",
                vec![consumer(None, &["vx.a"], 300, true), consumer(None, &["vx.b"], 700, false)],
                Some(300),
            ),
            (
                "a shared durable and a holding's",
                vec![consumer(None, &["vx.a"], 300, true), consumer(Some("1"), &["vx.a"], 500, true)],
                Some(500),
            ),
            ("all read to the end", vec![consumer(None, &["vx.a"], 12, false), consumer(None, &["vx.b"], 700, false)], Some(700)),
            ("no consumer", vec![], None),
        ];
        for (what, theirs, floor) in rows {
            assert_eq!(got_to(&theirs, &wanted), floor, "{what}");
        }
        let old = || consumer(None, &["vx.old"], 800, false);
        let rows: [(&str, &str, Vec<UnitConsumer>, u64); 7] = [
            ("widened", "vx.in.*", vec![old(), consumer(None, &["vx.in.a"], 300, true)], 300),
            ("narrowed", "vx.in.a", vec![old(), consumer(None, &["vx.in.*"], 300, true)], 300),
            (
                "widened over two",
                "vx.in.*",
                vec![consumer(None, &["vx.in.a"], 300, true), consumer(None, &["vx.in.b"], 700, true)],
                300,
            ),
            (
                "widened over two, one read to the end",
                "vx.in.*",
                vec![consumer(None, &["vx.in.a"], 300, true), consumer(None, &["vx.in.b"], 700, false)],
                300,
            ),
            ("two wildcards that cross", "vx.b.*", vec![old(), consumer(None, &["vx.*.a"], 300, true)], 300),
            ("all of the root", "vx.>", vec![consumer(None, &["vx.a"], 300, true), consumer(None, &["vx.b"], 700, false)], 300),
            (
                "read directly and by a wildcard",
                "vx.in.a",
                vec![consumer(None, &["vx.in.a"], 300, true), consumer(None, &["vx.in.*"], 700, true)],
                700,
            ),
        ];
        for (what, wanted, theirs, floor) in rows {
            assert_eq!(got_to(&theirs, &[wanted.to_string()]), Some(floor), "{what}");
        }
    }
}
