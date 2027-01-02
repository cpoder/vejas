//! A flow whose emits wait for room on the bus, run whole against a server of
//! its own.

use super::hold::tests::{nats_server, nats_server_at, NATS_URL_SET};
use super::*;

/// A `nats-server` with `VEJAS` for the sources and the letters, and `OUT`,
/// which takes `vx.out.>` and refuses what it has no room for.
/// The letters' stream, and the root of their subjects.
pub(crate) fn letters_stream() -> (String, String) {
    let names = vejas_connector::names::here();
    (format!("{}_DLQ", names.stream), names.dlq_root.clone())
}

/// The letters' stream with room for `most` of them, as a request writes it.
fn letters_of(most: u32) -> String {
    let (stream, root) = letters_stream();
    format!(r#"{{"name":"{stream}","storage":"file","subjects":["{root}.>"],"discard":"new","max_msgs":{most}}}"#)
}

pub(crate) struct Kit {
    child: std::process::Child,
    store: PathBuf,
    port: u16,
    pub(crate) nc: bus::Bus,
    pub(crate) js: bus::JetStream,
    registry: Registry,
    pub(crate) root: PathBuf,
    _url: std::sync::MutexGuard<'static, ()>,
}

/// A unit of the kit, and the thread that supervises it while it runs.
pub(crate) struct Run {
    pub(crate) handle: Arc<Handle>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Kit {
    pub(crate) fn start() -> Kit {
        let url = NATS_URL_SET.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("VEJAS_ACK_WAIT_SECS", "2");
        static STARTED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let nth = STARTED.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("vejas-room-{}-{nth}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("flows")).unwrap();
        let store = root.join("store");
        let (child, port) = nats_server(&store, &[]);
        std::env::set_var("NATS_URL", format!("nats://127.0.0.1:{port}"));
        let nc = bus::connect(&format!("nats://127.0.0.1:{port}")).unwrap();
        let js = nc.jetstream();
        let kit = Kit { child, store, port, nc, js, registry: Default::default(), root, _url: url };
        kit.stream("VEJAS", r#""subjects":["vx.s.>","vx.dlq.>","vx.flow.>","vx.proposals.>"]"#);
        kit.api(&format!("STREAM.CREATE.{}", letters_stream().0), letters_of(100));
        kit.stream("OUT", r#""subjects":["vx.out.>","vx.fill.>"],"discard":"new","max_bytes":200000"#);
        kit
    }

    pub(crate) fn stream(&self, name: &str, more: &str) {
        self.api(&format!("STREAM.CREATE.{name}"), format!(r#"{{"name":"{name}","storage":"file",{more}}}"#));
    }

    pub(crate) fn api(&self, what: &str, body: String) -> Value {
        let answer = self.nc.request(&format!("$JS.API.{what}"), body, Duration::from_secs(5)).unwrap_or_else(|e| panic!("{what}: {e}"));
        let answer: Value = serde_json::from_slice(&answer.data).unwrap();
        assert!(answer.get("error").is_none(), "{what}: {answer}");
        answer
    }

    /// Fill `OUT` until it takes not one byte more.
    pub(crate) fn fill(&self) {
        for size in [4000, 500, 100, 1] {
            while self.js.publish("vx.fill.x", vec![b'x'; size]).is_ok() {}
        }
    }

    pub(crate) fn free(&self) {
        self.js.purge_subjects("OUT", "vx.fill.>", None).unwrap();
    }

    fn publish(&self, subject: &str, n: usize, more: &str) {
        self.js.publish(subject, format!(r#"{{"n":{n}{more}}}"#)).unwrap();
    }

    /// The subjects and payloads a stream holds on `filter`, first to last.
    pub(crate) fn stored(&self, stream: &str, filter: &str) -> Vec<(String, Value)> {
        use base64::Engine as _;
        let (mut all, mut from) = (Vec::new(), 1);
        while let Some(held) = self.js.next_message(stream, filter, from).unwrap() {
            from = held.sequence + 1;
            let bytes = base64::engine::general_purpose::STANDARD.decode(&held.payload).unwrap();
            all.push((held.subject, serde_json::from_slice(&bytes).unwrap_or(Value::Null)));
        }
        all
    }

    /// The `n` of each message `OUT` holds for the flows' emits, in its order.
    fn out(&self) -> Vec<u64> {
        self.stored("OUT", "vx.out.>").iter().map(|(_, v)| v["n"].as_u64().unwrap()).collect()
    }

    pub(crate) fn letters(&self) -> usize {
        let (stream, root) = letters_stream();
        self.stored(&stream, &format!("{root}.>")).len()
    }

    pub(crate) fn consumer(&self, unit: &str) -> Value {
        self.api(&format!("CONSUMER.INFO.VEJAS.{}", unit.replace([':', '.'], "_")), String::new())
    }

    /// A flow of the source `vx.s.<name>`, its file written, not yet run.
    fn flow(&self, name: &str, body: &str) -> Run {
        let path = self.root.join("flows").join(format!("{name}.vjs"));
        fs::write(&path, format!("# flow: {name}\nsource \"vx.s.{name}\"\n{body}\n")).unwrap();
        self.unit(&format!("flow:{name}"), path, Kind::Flow)
    }

    pub(crate) fn unit(&self, unit: &str, path: PathBuf, kind: Kind) -> Run {
        let spec = Spec { name: unit.into(), path, pkg: "default".into(), kind, mtime: 0, digest: 0 };
        let handle = Arc::new(Handle {
            spec,
            state: Mutex::new(ProcState {
                status: "starting".into(),
                restarts: 0,
                started_at: None,
                last_error: Default::default(),
                hold: None,
                consumer: None,
                place: None,
                reads: Vec::new(),
                configured: Vec::new(),
                waiting: None,
                rebuilding: Default::default(),
            }),
            stop: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            acts: Arc::default(),
            exited: Exited::default(),
            version: Mutex::default(),
            loaded: Instant::now(),
            text: Default::default(),
        });
        self.registry.lock().unwrap().insert(unit.to_string(), handle.clone());
        Run { handle, thread: None }
    }

    pub(crate) fn act(&self, run: &Run, release: bool) {
        access::hold_act(&self.registry, Some(&run.handle.spec.name), release, "test").unwrap();
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn back(&mut self) {
        self.child = nats_server_at(&self.store, &self.port.to_string(), &[]).0;
    }
}

impl Drop for Kit {
    fn drop(&mut self) {
        for handle in self.registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).values() {
            handle.stop.store(true, Ordering::SeqCst);
        }
        self.kill();
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Run {
    pub(crate) fn start(mut self) -> Run {
        self.go();
        self
    }

    pub(crate) fn go(&mut self) {
        let handle = self.handle.clone();
        let root = handle.spec.path.parent().and_then(Path::parent).unwrap().to_path_buf();
        handle.stop.store(false, Ordering::SeqCst);
        self.thread = Some(std::thread::spawn(move || match handle.spec.kind {
            Kind::Detect => supervise_detect(handle, root),
            _ => supervise_vjs(handle, root),
        }));
    }

    /// Stop the unit, and wait for its supervisor to end.
    pub(crate) fn stop(&mut self) {
        self.handle.stop.store(true, Ordering::SeqCst);
        let thread = self.thread.take().unwrap();
        until(20, "the unit stops", || thread.is_finished());
        thread.join().unwrap();
    }

    pub(crate) fn hold(&self) -> Option<Value> {
        self.handle.state.lock().unwrap().hold.clone()
    }

    /// Wait until the unit says it holds on the bus.
    pub(crate) fn held(&self) -> Value {
        let mut held = None;
        until(20, "the unit holds", || {
            held = self.hold();
            held.is_some()
        });
        let held = held.unwrap();
        assert_eq!(held["service"], "the bus", "{held}");
        held
    }

    /// The runs of the unit recorded as succeeded.
    pub(crate) fn ran(&self) -> usize {
        let counted = format!("vejas_events_processed_total{{unit=\"{}\",result=\"ok\"}} ", self.handle.spec.name);
        metrics::render(&[]).lines().find_map(|l| l.strip_prefix(&counted)).map_or(0, |n| n.parse().unwrap())
    }
}

#[track_caller]
pub(crate) fn until(secs: u64, what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(secs);
    while !done() {
        assert!(Instant::now() < end, "not within {secs} s: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `VEJAS` with a limit of 1 MB, which refuses what it has no room for, or
/// with none.
fn limited(kit: &Kit, max_bytes: i64) {
    let subjects = r#"["vx.s.>","vx.in.>","vx.dlq.>","vx.flow.>","vx.proposals.>"]"#;
    let stream = format!(r#"{{"name":"VEJAS","storage":"file","subjects":{subjects},"discard":"new","max_bytes":{max_bytes}}}"#);
    kit.api("STREAM.UPDATE.VEJAS", stream);
}

/// From nine tenths of the stream's limit on, a webhook gets 503, as the
/// other sources and an `api` flow's request are refused: what flows, rules
/// and approved actions send is still stored. Under it, and on a stream with
/// no limit, the next look lets them go on.
#[test]
#[ignore = "starts a nats-server"]
fn from_nine_tenths_of_its_limit_the_stream_is_for_what_flows_send() {
    use crate::connectors::drivers::http_in::tests::posted;
    let kit = Kit::start();
    limited(&kit, 1_000_000);
    let fill = || kit.js.stream_fill("VEJAS").unwrap().unwrap();
    let look = || crate::room::look(&kit.js, "VEJAS", &fill());
    let mut pads = Vec::new();
    while fill().bytes < 920_000 {
        pads.push(kit.js.publish("vx.s.pad", vec![b'x'; 10_000]).unwrap());
    }
    let (status, _) = posted(&kit.js, "/ingest/in.a", "{}");
    assert_eq!(status, 202, "nothing holds it before a look");
    let soon = || look().is_some_and(|next| next <= crate::waiting::STREAM_LOOK_AGAIN);
    assert!(soon(), "the next look comes soon");
    let (status, said) = posted(&kit.js, "/ingest/in.a", "{}");
    assert_eq!(status, 503, "{said}");
    assert!(said["error"].as_str().unwrap().contains("the stream VEJAS is full for sources: what is left of it is for what flows send"), "{said}");
    // a source that publishes in batches: its own stream's subjects alone
    // the runtime reads the streams as it connects
    kit.nc.read_streams();
    let mut batch = kit.nc.batch_of_a_source();
    batch.publish("vx.in.b", "{}").unwrap();
    batch.publish("vx.out.of.another.stream", "{}").unwrap();
    let refused = batch.confirm_answered().unwrap().refused;
    assert_eq!(refused.iter().map(|r| (r.index, r.lasting)).collect::<Vec<_>>(), [(0, false)], "{refused:?}");
    // an api flow's request, and an approved action
    let mut ctx = vjs::Ctx::new(Default::default());
    ctx.emits.push(("vx.in.emit".into(), serde_json::json!({})));
    let carried = trace::Hop::begin(None).context();
    let unsent = crate::api::publish_emits(&ctx, &carried);
    assert!(matches!(&unsent, Err(crate::api::Unsent::Unconfirmed(why)) if why.contains("full for sources")));
    let approved = crate::api::publish_each(&ctx, &carried, Some("a1"), &[0]);
    assert!(matches!(&approved, Ok(refused) if refused.is_empty()));
    // and a flow's emit
    let unit = kit.flow("copy", r#"emit f"vx.s.done.{n}", {n: n}"#);
    kit.publish("vx.s.copy", 1, "");
    let mut unit = unit.start();
    until(20, "the flow's emit is stored", || kit.stored("VEJAS", "vx.s.done.>").len() == 1);
    unit.stop();
    let stored = kit.stored("VEJAS", "vx.in.>");
    assert_eq!(stored.iter().map(|(s, _)| s.as_str()).collect::<Vec<_>>(), ["vx.in.a", "vx.in.emit"]);
    // room again: under nine tenths
    while fill().bytes >= 885_000 {
        kit.js.delete_message("VEJAS", pads.pop().unwrap(), bus::Erase::AsItIs).unwrap();
    }
    assert_eq!(posted(&kit.js, "/ingest/in.a", "{}").0, 503, "the look has not come");
    assert!(soon(), "85 % or more is held");
    assert_eq!(posted(&kit.js, "/ingest/in.a", "{}").0, 202);
    // closed again, and the limit goes
    while fill().bytes < 920_000 {
        kit.js.publish("vx.s.pad", vec![b'x'; 10_000]).unwrap();
    }
    assert!(soon());
    assert_eq!(posted(&kit.js, "/ingest/in.a", "{}").0, 503);
    limited(&kit, -1);
    assert!(soon(), "sources go on again: the next look comes soon");
    assert_eq!(posted(&kit.js, "/ingest/in.a", "{}").0, 202);
    assert_eq!(look(), None);
}

/// `OUT`, with room for `most` messages, or with no limit on their number.
pub(crate) fn out_takes(kit: &Kit, most: i64) {
    let subjects = r#"["vx.out.>","vx.fill.>"]"#;
    let stream = format!(r#"{{"name":"OUT","storage":"file","subjects":{subjects},"discard":"new","max_bytes":200000,"max_msgs":{most}}}"#);
    kit.api("STREAM.UPDATE.OUT", stream);
}

/// Wait until a probe or two failed far apart, give `OUT` room for one message
/// more, and see that the next probe then comes after the first delay.
pub(crate) fn starts_again_once_one_is_stored(kit: &Kit, unit: &Run, stored: impl Fn() -> usize) {
    until(20, "the probes are 5 s apart", || unit.hold().is_some_and(|h| h["probes"].as_u64() >= Some(3)));
    out_takes(kit, 2);
    until(10, "one is stored", || stored() == 1);
    std::thread::sleep(Duration::from_millis(300));
    let next = unit.held()["next_probe_at"].as_u64().unwrap();
    assert!(next <= now_secs() + 2, "the next probe in {} s", next - now_secs());
    out_takes(kit, -1);
    until(20, "the other is stored", || stored() == 2);
}

/// A try that had an emit stored before the stream refused the next goes on
/// from the first delay.
#[test]
#[ignore = "starts a nats-server"]
fn a_flow_asks_again_at_once_after_a_try_that_stored_something() {
    let kit = Kit::start();
    kit.js.publish("vx.fill.x", "x").unwrap();
    out_takes(&kit, 1);
    let unit = kit.flow("again", "emit \"vx.out.a\", {n: n}\nemit \"vx.out.b\", {n: n}");
    kit.publish("vx.s.again", 1, "");
    let mut unit = unit.start();
    unit.held();
    starts_again_once_one_is_stored(&kit, &unit, || kit.out().len());
    unit.stop();
}

/// `OUT` is removed while the unit holds: the unit goes on holding, and says
/// why, until the stream is made again.
pub(crate) fn take_out_away_and_back(kit: &Kit, unit: &Run) {
    kit.api("STREAM.DELETE.OUT", String::new());
    kit.nc.read_streams_again();
    let probes = unit.held()["probes"].as_u64().unwrap();
    until(30, "two probes more", || !unit.hold().is_some_and(|h| h["probes"].as_u64() < Some(probes + 2)));
    let held = unit.held();
    assert!(held["last_error"].as_str().unwrap().contains("no stream stores this subject"), "{held}");
    kit.stream("OUT", r#""subjects":["vx.out.>","vx.fill.>"],"discard":"new","max_bytes":200000"#);
}

/// An emit that the stream refused waits for a stream's word, though its
/// stream is gone meanwhile: each is stored once the stream is made again.
#[test]
#[ignore = "starts a nats-server"]
fn what_a_flow_sends_again_waits_for_a_stream_that_was_removed() {
    let kit = Kit::start();
    kit.fill();
    let unit = kit.flow("gone", ONE_EMIT);
    for n in 1..=3 {
        kit.publish("vx.s.gone", n, "");
    }
    let mut unit = unit.start();
    unit.held();
    take_out_away_and_back(&kit, &unit);
    until(30, "all stored", || kit.out().len() >= 3 && unit.hold().is_none());
    assert_eq!((kit.out(), kit.letters()), (vec![1, 2, 3], 0));
    unit.stop();
}

/// The letter of a message whose run is done, and whose emits waited, says
/// so: who replays it may call a service again. One that did not run says
/// only that the stream let go of it.
#[test]
#[ignore = "starts a nats-server"]
fn the_letter_of_a_message_whose_emits_waited_says_that_it_ran() {
    let kit = Kit::start();
    kit.fill();
    // with an age limit the stream lets go of messages, and a letter is kept
    let subjects = r#"["vx.s.>","vx.dlq.>","vx.flow.>","vx.proposals.>"]"#;
    let aged = format!(r#"{{"name":"VEJAS","storage":"file","subjects":{subjects},"max_age":3600000000000}}"#);
    kit.api("STREAM.UPDATE.VEJAS", aged);
    let unit = kit.flow("said", ONE_EMIT);
    kit.publish("vx.s.said", 1, "");
    let mut unit = unit.start();
    unit.held();
    unit.stop();
    // delivered again, the first runs alone: the second stays in hand behind it
    kit.publish("vx.s.said", 2, "");
    unit.go();
    unit.held();
    kit.js.purge_stream("VEJAS").unwrap();
    unit.stop();
    until(30, "both letters", || kit.letters() == 2);
    let (stream, root) = letters_stream();
    let mut said: Vec<(String, String)> = kit
        .stored(&stream, &format!("{root}.>"))
        .iter()
        .map(|(_, letter)| {
            let text = |field: &str| letter[field].as_str().unwrap_or_default().to_string();
            (text("payload"), text("last_error"))
        })
        .collect();
    said.sort();
    let of = |n: u64, why: &str| (format!(r#"{{"n":{n}}}"#), why.to_string());
    let waited = "its run is done, and its emits waited for the bus: the stream let go of it before its next run";
    assert_eq!(said, [of(1, waited), of(2, "the stream let go of it before it was run")]);
}

const ONE_EMIT: &str = r#"emit f"vx.out.{n}", {n: n}"#;

/// A backlog longer than two rounds waits for room: each message runs once,
/// each emit is stored once and in order, and no letter is written. While it
/// waits, the hold names the first message that waits.
#[test]
#[ignore = "starts a nats-server"]
fn a_backlog_waits_for_room_and_each_message_runs_once() {
    let kit = Kit::start();
    let unit = kit.flow("backlog", ONE_EMIT);
    for n in 1..=150 {
        kit.publish("vx.s.backlog", n, "");
    }
    kit.fill();
    let mut unit = unit.start();
    let held = unit.held();
    assert_eq!(held["subject"], "vx.s.backlog", "{held}");
    assert_eq!(held["stream_seq"], 1, "{held}");
    assert!(held["behind"].as_u64().unwrap() >= 63, "{held}");
    assert!(held["last_error"].as_str().unwrap().contains("maximum bytes exceeded"), "{held}");
    // past an ack wait: nothing of what is in hand is given again
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(kit.consumer("flow:backlog")["num_redelivered"], 0);
    assert_eq!((kit.out().len(), unit.ran()), (0, 0));
    kit.free();
    until(90, "all stored", || kit.out().len() == 150);
    assert_eq!(kit.out(), (1..=150).collect::<Vec<_>>());
    until(10, "all acked", || kit.consumer("flow:backlog")["num_ack_pending"] == 0);
    assert_eq!((unit.ran(), kit.letters()), (150, 0));
    assert_eq!(unit.hold(), None);
    unit.stop();
}

/// A stop in the quiet seconds, then one once the hold is said, five times in
/// a row: what was in hand comes back first to last, no letter, no run counted
/// against a message, and each emit is stored once at the end.
#[test]
#[ignore = "starts a nats-server"]
fn a_stop_during_the_wait_counts_no_run_and_keeps_the_order() {
    let kit = Kit::start();
    let mut unit = kit.flow("stops", ONE_EMIT);
    for n in 1..=100 {
        kit.publish("vx.s.stops", n, "");
    }
    kit.fill();
    let mut tries = kit.nc.subscribe("vx.out.>").unwrap();
    kit.nc.read_by_the_server().unwrap();
    for quiet in [true, false] {
        for _ in 0..5 {
            while tries.next_timeout(Duration::from_millis(10)).is_ok() {}
            unit.go();
            // the first message's emit, sent first by each attempt
            let first = tries.next_timeout(Duration::from_secs(20)).unwrap();
            assert_eq!(first.subject, "vx.out.1", "quiet: {quiet}");
            if quiet {
                std::thread::sleep(Duration::from_millis(300));
                assert_eq!(unit.hold(), None);
            } else {
                unit.held();
            }
            unit.stop();
        }
    }
    assert_eq!((kit.letters(), unit.ran()), (0, 0));
    // the marks of the messages that came again count no run of them
    let bucket = &vejas_connector::names::here().runs;
    let marks = kit.stored(&format!("KV_{bucket}"), &format!("$KV.{bucket}.>"));
    assert!(!marks.is_empty() && marks.iter().all(|(_, runs)| *runs == 0), "{marks:?}");
    kit.free();
    unit.go();
    until(60, "all stored", || kit.out().len() == 100);
    assert_eq!(kit.out(), (1..=100).collect::<Vec<_>>());
    until(10, "all acked", || kit.consumer("flow:stops")["num_ack_pending"] == 0);
    assert_eq!(kit.letters(), 0);
    unit.stop();
}

/// A release makes a letter of each message whose emits wait, none of those
/// behind, and the flow goes on; a probe sends at once.
#[test]
#[ignore = "starts a nats-server"]
fn a_release_writes_letters_of_the_waiting_runs_and_a_probe_sends_at_once() {
    let kit = Kit::start();
    let unit = kit.flow("released", ONE_EMIT);
    for n in 1..=100 {
        kit.publish("vx.s.released", n, "");
    }
    kit.fill();
    let mut unit = unit.start();
    let held = unit.held();
    let waiting = 100 - 36;
    assert!(held["behind"].as_u64().unwrap() >= waiting - 1, "{held}");
    kit.act(&unit, true);
    until(30, "the letters", || kit.letters() as u64 >= waiting);
    // the rest runs, and waits in turn
    until(20, "the next hold", || unit.hold().is_some_and(|h| h["stream_seq"] == waiting + 1));
    assert_eq!((kit.letters() as u64, kit.out().len()), (waiting, 0));
    // two probes on, the next is some seconds away
    until(60, "three probes", || unit.hold().is_some_and(|h| h["probes"].as_u64() >= Some(3)));
    kit.free();
    // sent at once: before the try that the hold announced
    let next = unit.held()["next_probe_at"].as_u64().unwrap();
    kit.act(&unit, false);
    until(20, "stored", || kit.out().len() == 36);
    assert!(now_secs() < next, "stored at {}, and the next try was at {next}", now_secs());
    assert_eq!(kit.out(), (waiting + 1..=100).collect::<Vec<_>>());
    assert_eq!(kit.letters() as u64, waiting);
    unit.stop();
}

/// The hold names the message it is held on now, once those before it are
/// stored.
#[test]
#[ignore = "starts a nats-server"]
fn the_hold_names_the_message_it_is_held_on_now() {
    let kit = Kit::start();
    let unit = kit.flow("front", ONE_EMIT);
    for n in 1..=10 {
        kit.publish("vx.s.front", n, "");
    }
    // room that opens a little: these are removed, and the stream is full again
    let small: Vec<u64> = (0..3).map(|_| kit.js.publish("vx.fill.small", vec![b'x'; 300]).unwrap()).collect();
    kit.fill();
    let mut unit = unit.start();
    assert_eq!(unit.held()["stream_seq"], 1);
    for sequence in small {
        kit.js.delete_message("OUT", sequence, bus::Erase::AsItIs).unwrap();
    }
    kit.act(&unit, false);
    until(10, "some stored", || !kit.out().is_empty());
    std::thread::sleep(Duration::from_millis(500));
    let stored = kit.out().len() as u64;
    assert!((1..10).contains(&stored), "{stored}");
    let held = unit.held();
    assert_eq!((held["stream_seq"].as_u64(), held["behind"].as_u64()), (Some(stored + 1), Some(9 - stored)), "{held}");
    unit.stop();
}

/// Room for a smaller emit only: the one that waits behind does not go first.
#[test]
#[ignore = "starts a nats-server"]
fn a_smaller_emit_behind_does_not_go_first() {
    let kit = Kit::start();
    let unit = kit.flow("smaller", "emit f\"vx.out.{n}\", {n: n, pad: pad}");
    let pad = "x".repeat(2000);
    kit.publish("vx.s.smaller", 1, &format!(r#","pad":"{pad}""#));
    kit.publish("vx.s.smaller", 2, r#","pad":"""#);
    let room = kit.js.publish("vx.fill.small", vec![b'x'; 600]).unwrap();
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    kit.js.delete_message("OUT", room, bus::Erase::AsItIs).unwrap();
    kit.act(&unit, false);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(kit.out(), Vec::<u64>::new());
    kit.free();
    kit.act(&unit, false);
    until(20, "stored", || kit.out() == [1, 2]);
    unit.stop();
}

/// Of two emits of a run, one that its stream stored is not sent again.
#[test]
#[ignore = "starts a nats-server"]
fn an_emit_that_was_stored_is_not_sent_again() {
    let kit = Kit::start();
    kit.stream("OK", r#""subjects":["vx.ok.>"]"#);
    let unit = kit.flow("two", "emit f\"vx.ok.{n}\", {n: n}\nemit f\"vx.out.{n}\", {n: n}");
    for n in 1..=3 {
        kit.publish("vx.s.two", n, "");
    }
    kit.fill();
    let mut sent = kit.nc.subscribe("vx.ok.>").unwrap();
    kit.nc.read_by_the_server().unwrap();
    let mut unit = unit.start();
    unit.held();
    for _ in 0..2 {
        kit.act(&unit, false);
    }
    kit.free();
    kit.act(&unit, false);
    until(20, "stored", || kit.out().len() == 3);
    let mut times = 0;
    while sent.next_timeout(Duration::from_millis(500)).is_ok() {
        times += 1;
    }
    assert_eq!((times, unit.ran()), (3, 3));
    unit.stop();
}

/// In one batch: a run refused for the bus waits; one refused for its subject
/// alone, and one with a refusal of each kind, fail and come back as any run
/// that fails; one refused for good is a letter at once; one that is stored is
/// acked before the wait begins.
#[test]
#[ignore = "starts a nats-server"]
fn the_runs_of_one_batch_each_end_as_their_own_refusal_says() {
    let kit = Kit::start();
    kit.stream("OK", r#""subjects":["vx.ok.>"]"#);
    kit.stream("SUBJ", r#""subjects":["vx.subj.>"],"discard":"new","max_msgs_per_subject":1,"discard_new_per_subject":true"#);
    kit.stream("SMALL", r#""subjects":["vx.small.>"],"max_msg_size":64"#);
    kit.js.publish("vx.subj.a", "x").unwrap();
    let pad = "x".repeat(100);
    let body = format!(
        "if kind == \"bus\":\n  emit f\"vx.out.{{n}}\", {{n: n}}\nend\n\
         if kind == \"subject\" or kind == \"both\":\n  emit \"vx.subj.a\", {{n: n}}\nend\n\
         if kind == \"never\":\n  emit \"vx.small.a\", {{n: n, pad: \"{pad}\"}}\nend\n\
         if kind == \"both\":\n  emit f\"vx.out.{{n}}\", {{n: n}}\nend\n\
         if kind == \"stored\":\n  emit f\"vx.ok.{{n}}\", {{n: n}}\nend"
    );
    let unit = kit.flow("mixed", &body);
    for (n, kind) in ["bus", "subject", "both", "never", "stored"].iter().enumerate() {
        kit.publish("vx.s.mixed", n + 1, &format!(r#","kind":"{kind}""#));
    }
    kit.fill();
    let mut unit = unit.start();
    let held = unit.held();
    assert_eq!((held["stream_seq"].as_u64(), held["behind"].as_u64()), (Some(1), Some(0)), "{held}");
    // the one stored and the one that is a letter are settled before the wait
    let info = kit.consumer("flow:mixed");
    assert_eq!(info["num_ack_pending"], 3, "{info}");
    assert_eq!((kit.stored("OK", "vx.ok.>").len(), kit.letters(), unit.ran()), (1, 1, 1));
    kit.free();
    until(20, "stored", || kit.out().first() == Some(&1));
    // the two others come back, five runs each, and are letters
    until(60, "their letters", || kit.letters() == 3);
    let (letters, root) = letters_stream();
    let errors: Vec<String> = kit.stored(&letters, &format!("{root}.>")).iter().map(|(_, l)| l.to_string()).collect();
    let said = |what: &str| errors.iter().filter(|e| e.contains(what)).count();
    assert_eq!((said("maximum messages per subject"), said("exceeds maximum"), said("maximum bytes")), (2, 1, 0), "{errors:?}");
    unit.stop();
}

/// The bus away for longer than an ack wait, during the wait: nothing is lost.
#[test]
#[ignore = "starts a nats-server"]
fn a_wait_over_an_outage_of_the_bus_loses_nothing() {
    let mut kit = Kit::start();
    let unit = kit.flow("outage", ONE_EMIT);
    for n in 1..=100 {
        kit.publish("vx.s.outage", n, "");
    }
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    kit.kill();
    std::thread::sleep(Duration::from_secs(5));
    kit.back();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(kit.out().len(), 0);
    kit.free();
    until(90, "all stored", || kit.out().len() == 100);
    assert_eq!(kit.out(), (1..=100).collect::<Vec<_>>());
    until(20, "all acked", || kit.consumer("flow:outage")["num_ack_pending"] == 0);
    assert_eq!(kit.letters(), 0);
    unit.stop();
}

/// A wait longer than the ack wait, with a second instance of the flow: it is
/// given none of the messages in hand.
#[test]
#[ignore = "starts a nats-server"]
fn a_second_instance_is_given_none_of_what_waits() {
    let kit = Kit::start();
    let unit = kit.flow("pair", ONE_EMIT);
    let path = unit.handle.spec.path.clone();
    for n in 1..=150 {
        kit.publish("vx.s.pair", n, "");
    }
    kit.fill();
    let mut first = unit.start();
    first.held();
    let given = kit.consumer("flow:pair")["delivered"]["consumer_seq"].as_u64().unwrap();
    let mut second = kit.unit("flow:pair", path, Kind::Flow).start();
    std::thread::sleep(Duration::from_secs(8));
    let info = kit.consumer("flow:pair");
    assert_eq!(info["num_redelivered"], 0, "{info}");
    assert!(given >= 128, "{given}");
    kit.free();
    until(90, "all stored", || kit.out().len() == 150);
    let mut out = kit.out();
    out.sort_unstable();
    assert_eq!(out, (1..=150).collect::<Vec<_>>());
    assert_eq!(kit.letters(), 0);
    first.stop();
    second.stop();
}

/// A release while the queue of letters refuses too: the letters wait, the
/// flow goes on and holds again, and they are written meanwhile, once the
/// queue takes them.
#[test]
#[ignore = "starts a nats-server"]
fn letters_that_wait_and_emits_that_wait_do_not_block_each_other() {
    let kit = Kit::start();
    let (letters, root) = letters_stream();
    kit.api(&format!("STREAM.UPDATE.{letters}"), letters_of(1));
    kit.js.publish(&format!("{root}.filler"), "{}").unwrap();
    kit.stream("OK", r#""subjects":["vx.ok.>"]"#);
    let unit = kit.flow("owed", "if kind == \"ok\":\n  emit f\"vx.ok.{n}\", {n: n}\nelse:\n  emit f\"vx.out.{n}\", {n: n}\nend");
    for n in 1..=3 {
        kit.publish("vx.s.owed", n, r#","kind":"bus""#);
    }
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    kit.act(&unit, true);
    // the letters are refused: the flow runs on
    kit.publish("vx.s.owed", 4, r#","kind":"ok""#);
    until(20, "the flow goes on", || kit.stored("OK", "vx.ok.>").len() == 1);
    kit.publish("vx.s.owed", 5, r#","kind":"bus""#);
    let holds_five = || unit.hold().is_some_and(|h| h["last_error"].as_str().unwrap().starts_with("publish vx.out.5:"));
    until(20, "it holds again", holds_five);
    assert_eq!(kit.letters(), 1, "the filler alone");
    kit.api(&format!("STREAM.UPDATE.{letters}"), letters_of(100));
    until(60, "the three letters", || kit.letters() == 4);
    assert!(unit.hold().is_some(), "held on the bus still");
    assert_eq!(kit.out().len(), 0);
    kit.free();
    until(30, "stored", || kit.out() == [5]);
    unit.stop();
}

/// An answer with no byte is an answer whatever its head says of a coding:
/// the call is made once, and its message is done.
#[test]
#[ignore = "starts a nats-server"]
fn a_call_answered_204_in_a_coding_is_made_once() {
    let kit = Kit::start();
    let answer = b"HTTP/1.1 204 No Content\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n";
    let (url, heads) = crate::connectors::served(answer.to_vec());
    fs::create_dir_all(kit.root.join("services")).unwrap();
    let service = format!("driver \"http-rpc\"\nMETHOD = \"POST\"\nURL = \"{url}\"\n");
    fs::write(kit.root.join("services").join("close.vjs"), service).unwrap();
    let unit = kit.flow("closes", "invoke close()\nemit \"vx.out.done\", {n: event.n}").start();
    kit.publish("vx.s.closes", 1, "");
    until(20, "the message is done", || kit.out() == [1]);
    until(20, "the message is acked", || kit.consumer("flow:closes")["num_ack_pending"] == 0);
    assert_eq!((heads.lock().unwrap().len(), kit.letters(), unit.hold()), (1, 0, None));
}
