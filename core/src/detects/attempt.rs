//! One attempt of a detect unit: what it reads of the unit's file, the
//! lease it holds, then its phases: the start, the reader, the turns.

use super::*;

/// What the runtime's settings say of every detect unit (`supervise_detect`).
pub(super) struct Settings {
    pub(super) url: String,
    pub(super) stream: String,
    pub(super) subj_root: String,
    pub(super) snapshot_every: Duration,
    pub(super) snapshot_every_acks: u64,
    pub(super) idle_grace: Option<Duration>,
}

/// What the phases of an attempt read, and none of them changes.
#[derive(Clone, Copy)]
pub(super) struct Attempt<'a> {
    pub(super) handle: &'a Arc<Handle>,
    pub(super) load: &'a vejas_connector::durable::Load,
    pub(super) settings: &'a Settings,
    pub(super) nc: &'a bus::Bus,
    pub(super) js: &'a bus::JetStream,
    pub(super) stream: &'a str,
    pub(super) subj_root: &'a str,
    pub(super) stem: &'a str,
    /// What the unit keeps on the bus is under this name: its place (ADR-0047)
    /// for a unit with state, else its own name.
    pub(super) place: &'a str,
    pub(super) version: &'a Arc<str>,
    pub(super) code_file: &'a Arc<str>,
    pub(super) sources: &'a [(String, String)],
    pub(super) filters: &'a [String],
    pub(super) durable: &'a String,
    pub(super) timed: bool,
    pub(super) consumes: bool,
    pub(super) stateful: bool,
    pub(super) lease: &'a Option<lease::Lease>,
    pub(super) holding: &'a Option<String>,
    pub(super) store: &'a Option<SnapshotStore<'a>>,
    pub(super) reader_waits: &'a Arc<AtomicBool>,
}

/// An object that no description names is purged once its last part is a day
/// old, as no write lasts that long. Also the time between two looks.
const A_DAY: Duration = Duration::from_secs(86_400);

/// Purge the parts of snapshots that no description names, which a runtime
/// stopped as it wrote or deleted one leaves (`bus::Objects::purge_unnamed`):
/// at the first rule with state that opens its store, then once a day, from a
/// thread of its own, so that a look holds back no rule nor its lease.
fn look_for_unnamed_parts(store: &bus::Objects) {
    static LOOKS: std::sync::Once = std::sync::Once::new();
    LOOKS.call_once(|| {
        let store = store.clone();
        std::thread::spawn(move || {
            let bucket = &vejas_connector::names::here().detect_state;
            let mut said = false;
            loop {
                let why = match store.purge_unnamed(A_DAY) {
                    Ok(purged) => {
                        if purged.objects > 0 {
                            eprintln!(
                                "[vejas] {bucket}: {} objects that no description names are taken away, {:.1} MB",
                                purged.objects,
                                purged.bytes as f64 / 1e6
                            );
                        }
                        purged.stopped
                    }
                    Err(why) => Some(why),
                };
                if let (Some(why), false) = (why, said) {
                    said = true;
                    eprintln!(
                        "[vejas] {bucket}: what no description names stays in it for now: {why} (a NATS user with a \
                         publish allow-list needs $JS.API.STREAM.MSG.GET.OBJ_{bucket} and $JS.API.STREAM.PURGE.OBJ_{bucket})"
                    );
                }
                std::thread::sleep(A_DAY);
            }
        });
    });
}

/// One attempt, from the unit's text to its end.
pub(super) fn attempt(handle: &Arc<Handle>, root: &Path, settings: &Settings, guard: &mut PanicGuard, told: &mut bool) -> Result<Ended, String> {
    let Settings { url, stream, subj_root, .. } = settings;
    after_the_attempt_stopping(&handle.spec.name);
    let src = handle.text()?;
    let mut program = match compile_detect(&src) {
        Ok(program) => program,
        Err(why) => return Ok(Ended::Refused { why }),
    };
    if let Some(max) = detect_max_runs() {
        program.set_max_runs(max);
    }
    let mut losses = LossWatch::new(&handle.spec.name);
    let version: Arc<str> = versions::hash_content(&src).into();
    // what the engine warns of is said once for each text the unit loads
    if guard.begin(&version) {
        for warning in program.warnings() {
            eprintln!("[vejas] {}: {}", handle.spec.name, warning.replace('\n', " "));
        }
    }
    let code_file: Arc<str> = relative_to(&root, &handle.spec.path).into();
    let mut sources: Vec<(String, String)> = Vec::new();
    for b in program.sources() {
        let Some(subject) = b.topic_override.clone() else {
            return Err(format!(
                "`.from({}, ...)` names no topic: a detect unit consumes a bus subject, \
                 write `.from({}, topic: \"{subj_root}.some.subject\")`",
                b.connector_name, b.connector_name
            ));
        };
        sources.push((subject, b.event_type.clone()));
    }
    // A program of timers alone consumes nothing: it has no consumer.
    let timed = program.has_timers();
    let consumes = !sources.is_empty();
    if !consumes && !timed {
        return Err("no `.from(<connector>, topic: \"...\")` declaration and no `timer()`: nothing to run".into());
    }
    let stem = subject_stem(&handle.spec.name);
    let nc = bus::connect(&url)?;
    // before the first message: see `Bus::read_streams`
    nc.read_streams();
    let js = nc.jetstream();
    let _ = js.add_stream(&bus::StreamConfig::bus(&stream, &subj_root));
    // One durable consumer per unit over every `.from()` subject, so the
    // engine sees the bus in stream order: a sequence across two subjects
    // is judged in the order the events were published, also when a
    // backlog is replayed after a restart. (One consumer per subject
    // delivered a backlog subject by subject, and a `->` across subjects
    // broke: e2e/detect D2, backlog round.) One reader thread pulls it
    // into one channel. Stop is shared: the unit's flag plus one for
    // this attempt, so a restart never leaves a stale reader behind.
    let attempt_stop = Arc::new(AtomicBool::new(false));
    let _stop_reader = StopOnDrop(attempt_stop.clone());
    // Set while the unit waits at a message for a snapshot: the reader
    // fetches nothing meanwhile.
    let reader_waits = Arc::new(AtomicBool::new(false));
    let (tx, rx) = std::sync::mpsc::channel::<bus::Message>();
    // Why the reader ended, when what it read cannot be gone on from.
    let gone: Arc<Mutex<Option<String>>> = Arc::default();
    let durable = reads(&handle.spec);
    let filters = filters(&sources)?;
    // Snapshot and resume (ADR-0031 points 4-5), for a program with state
    // to keep — sequences, windows, joins. Its latest snapshot, if it is
    // this program's, is restored and the consumer resumes at the sequence
    // after it: everything acked since then replays, and a sequence that
    // closed in that window emits again — at least once, like every unit.
    // A snapshot of another version of the program is ignored: the state
    // of one program is not the state of another. A stateless program
    // keeps no snapshot and resumes at its ack floor, as a flow does.
    // A timer's schedule is state too: a restart resumes it where it
    // was rather than from the restart.
    let stateful = timed || program_is_stateful(&program);
    // A rule has a place (ADR-0047), a name that its file leaves as it is
    // renamed. A unit with state takes it: what it keeps on the bus is under
    // it. The hold on it is dropped last, once the last snapshot is stored and
    // the lease given back. A unit without state keeps nothing and waits for
    // nothing: it only asks which it is.
    let (place, _hold) = if stateful {
        let Some((place, hold)) = take_place(handle, &js, told)? else { return Ok(Ended::Stopped) };
        set_state(&handle, |st| {
            st.status = "standby".into();
            st.consumer = None;
            st.last_error.say(None);
        });
        (place, Some(hold))
    } else {
        let name = &handle.spec.name;
        let goes_on = || RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst);
        let Some(place) = connectors::places::FILES.place_to_read(&js, name, goes_on)? else { return Ok(Ended::Stopped) };
        set_state(&handle, |st| st.place = (place != *name).then(|| place.clone()));
        (place, None)
    };
    // A clean stop waits for the last snapshot of this attempt, then
    // for the release of its lease: `lease`, made after this, is
    // dropped before it.
    // A unit without state is waited for too: it gives back what it did
    // not feed.
    let _owing = (stateful || consumes).then(|| Owing::new(&handle.spec.name));
    // A unit with state runs on one instance at a time (ADR-0020,
    // amendment of 2026-12-10): it stands by until it holds its key
    // in VEJAS_LEASES, as a singleton source does. Two instances that
    // both fed it would each see part of its events, and most of its
    // matches would be lost. In a cluster it never runs without its
    // key; alone, with no bucket, it runs unleased and the lease
    // module says so. A stateless unit shares its consumer with the
    // other instances that run it, with no lease.
    let lease = if stateful {
        let unit = handle.clone();
        let alive = move || RUNNING.load(Ordering::SeqCst) && !unit.stop.load(Ordering::SeqCst);
        match lease::stand_by(&js, &lease::unit_key(&place), "vejas", alive, |why| health::trouble(&handle.spec.name, "lease", why)) {
            Some(lease::Singleton::Leased(held)) => Some(held),
            Some(lease::Singleton::Unleased) => None,
            None => return Ok(Ended::Stopped),
        }
    } else {
        None
    };
    // a bus that came back without what it held has lost the record of places
    if stateful && place != handle.spec.name {
        connectors::places::FILES.again(&js);
    }
    // Once the lease is lost, the unit feeds nothing more: another
    // instance may hold it, and feed the same messages.
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    // taken and lost at once: it has no holding to read or keep under
    if lease_lost() {
        return Ok(Ended::LeaseLost);
    }
    // What names this holding of the lease, its own and no other's:
    // its consumer and its snapshot's object are named after it.
    let holding = lease.as_ref().map(|held| held.holding().to_string());
    let load = vejas_connector::durable::Load::of(handle.loaded, &src);
    // Without its store, a unit with state would set aside what its
    // snapshots hold, and raise it again at the next start that finds them:
    // it starts once the store opens.
    let store = if stateful {
        let objects = connectors::open_state_store(&js).map_err(|e| {
            let store = &vejas_connector::names::here().detect_state;
            let subjects = format!("$JS.API.STREAM.INFO.OBJ_{store}, and to $JS.API.STREAM.CREATE.OBJ_{store} to make it");
            unanswered(&format!("its snapshot store {store} does not open"), &e, &subjects)
        })?;
        Some(SnapshotStore {
            objects,
            place: place.clone(),
            text: load.text.clone(),
            object: connectors::snapshot_object(&place, holding.as_deref()),
            lease: lease.as_ref(),
            pruned: std::cell::Cell::new(false),
        })
    } else {
        None
    };
    if let Some(store) = &store {
        look_for_unnamed_parts(&store.objects);
    }
    // The unit's snapshots, each where it stands, of every holding
    // and version: read once, without their bytes.
    let heads = match &store {
        Some(store) => connectors::snapshot_heads(&store.objects, &place)?,
        None => Vec::new(),
    };
    let unit = Attempt {
        handle,
        load: &load,
        settings,
        nc: &nc,
        js: &js,
        stream,
        subj_root,
        stem: &stem,
        place: &place,
        version: &version,
        code_file: &code_file,
        sources: &sources,
        filters: &filters,
        durable: &durable,
        timed,
        consumes,
        stateful,
        lease: &lease,
        holding: &holding,
        store: &store,
        reader_waits: &reader_waits,
    };
    // A unit with state says where it starts by what its readers acked too,
    // and keeps the names they say: what it reads again is asked about them.
    let mut names = Vec::new();
    let theirs = match stateful && consumes {
        true => {
            let theirs = readers(&unit)?;
            let there: Vec<&Value> = theirs.iter().map(|c| &c.info).collect();
            names = vejas_connector::durable::names_at(&js, &unit.stream, &handle.spec.name, &there);
            Some(before_what_is_left(&unit, theirs)?)
        }
        false => None,
    };
    let mut from = restore(&unit, heads, theirs.as_deref().unwrap_or_default(), &mut program, &mut losses, guard)?;
    let mut placed = placed(&unit, &mut from, theirs, &mut losses, guard)?;
    if let Some(ended) = rebuild(&unit, &mut from, &mut placed.place, &mut program, &mut losses, guard)? {
        return Ok(ended);
    }
    let Some(begun) = begin(&unit, &from, placed, &names, &program, guard)? else {
        return Ok(Ended::LeaseLost);
    };
    let reading = read(&unit, &begun, tx, &attempt_stop, &gone)?;
    set_state(&handle, |st| {
        st.status = "running".into();
        st.started_at = Some(now_secs());
        st.last_error.say(None);
        st.consumer = consumes.then(|| begun.consumer.clone());
        st.reads = filters.clone();
    });
    if consumes {
        eprintln!(
            "[vejas] {} (vpl, embedded engine) consuming {}",
            handle.spec.name,
            sources.iter().map(|(s, _)| s.as_str()).collect::<Vec<_>>().join(", ")
        );
    } else {
        eprintln!("[vejas] {} (vpl, embedded engine) running its timers", handle.spec.name);
    }
    // Messages read and not fed yet, ahead of those of the channel.
    let mut carry = std::collections::VecDeque::new();
    let ended = turns(&unit, &begun, from.timers_clock, &rx, &mut carry, &gone, &mut program, &mut losses, guard);
    // At a clean stop a unit without state gives back at once what it did not
    // feed, first to last, as a flow does: its consumer keeps its place, and
    // these would else come again only after the ack wait. The reader is
    // ended first, as a request of its that still waits would take them.
    if !stateful && matches!(ended, Ok(Ended::Stopped)) {
        drop(reading);
        for msg in carry.into_iter().chain(rx.try_iter()) {
            let _ = msg.nak();
        }
        // the process may be ending: the server has them first
        let _ = nc.read_by_the_server();
    }
    losses.last(&handle.spec.name, &js, subj_root);
    ended
}
