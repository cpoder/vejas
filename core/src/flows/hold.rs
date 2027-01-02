//! The hold: a flow waits for a system that is down. The waiting itself, and
//! what is seen of it, are the connector crate's, which a sink shares
//! (`vejas_connector::hold`).

use vejas_connector::clock::Moment;
use vejas_connector::hold::{Again, Busy, Down, Held, Hold, Holder, InHand, On, Over, Try, Woken};

use super::*;

/// What a flow needs to run a message again while it holds it (ADR-0040): the
/// tries of [`vejas_connector::hold::hold`].
pub(crate) struct Holding<'a> {
    pub(crate) unit: &'a str,
    pub(crate) prog: &'a vjs::Program,
    pub(crate) event: &'a Value,
    pub(crate) engine: &'a mut vjs::Engine,
    pub(crate) batch: &'a mut bus::Batch,
    pub(crate) carried: &'a trace::Context,
    pub(crate) msg: &'a bus::Message,
    pub(crate) emitting: &'a Emitting<'a>,
    pub(crate) traced: bool,
    /// The flow's guard, and the held message as it tells it: the message is
    /// in hand while it runs again, and only then (ADR-0015, Amendment E).
    /// The hold's waits, its probes and what it says are not the message's:
    /// a panic there is put down to none.
    pub(crate) guard: &'a mut MessageGuard,
    pub(crate) mark: MessageMark,
    /// What keeps the held message: each rerun is busy.
    pub(crate) hand: &'a InHand,
    /// Which run of the message the hold began in (`Runs`): a hold is one.
    pub(crate) runs: i64,
    /// The failure it holds on: what the held service answers with once a
    /// person releases the message.
    pub(crate) last: connectors::answer::Failure,
    /// The letters the flow owes, written while it waits as they are between
    /// two messages.
    pub(crate) flow: &'a Unit<'a>,
    pub(crate) owed: &'a mut Waiting,
    pub(crate) settled: &'a mut Settled,
}

/// The run that ended a hold: it passed, or it failed.
pub(crate) struct Rerun {
    pub(crate) outcome: Result<vjs::Ctx, String>,
    pub(crate) steps: Option<vjs::Steps>,
    pub(crate) failure: Option<connectors::answer::Failure>,
    /// No later try changes its failure, so its catch has run or it is a dead
    /// letter now. Otherwise the failure takes the path of deliveries (a
    /// secret store that did not answer keeps their pace).
    pub(crate) ended: bool,
    /// Taken before the run: a stop gives nothing back while this lives.
    pub(crate) busy: Busy,
}

impl Holding<'_> {
    /// Run the held message again. A rerun is no delivery: a failure the hold
    /// does not take (a service that says dead-letter, a secret store that
    /// did not answer) counts the message's real deliveries for its catch.
    fn run(&mut self) -> Rerun {
        // Held on a refused credential: the declarations read their secrets
        // again, as between two messages.
        if self.last.refuses_the_credential() {
            self.engine.refresh(SERVICES_FRESH);
        }
        let busy = self.hand.busy();
        self.guard.take(self.mark, Some(self.msg.keeper()));
        self.engine.record_steps(record::on());
        self.engine.delivered(Some(self.runs));
        let outcome = run_into(self.prog, self.event, self.engine, self.batch, self.carried, self.emitting);
        if self.traced {
            for invoked in self.engine.take_spans() {
                metrics::span(invoke_span(self.unit, invoked));
            }
        }
        let steps = self.engine.take_steps();
        let failure = if outcome.is_err() { self.engine.take_failure() } else { None };
        self.guard.put_down();
        let ended = failure.as_ref().is_none_or(|f| !f.retry);
        Rerun { outcome, steps, failure, ended, busy }
    }
}

impl Again for Holding<'_> {
    type End = Rerun;

    fn again(&mut self, _: Try) -> Result<Over<Rerun>, Down> {
        let ran = self.run();
        // no room for it among the runs: the hold goes on, and tries again
        if let Some(down) = ran.outcome.as_ref().err().filter(|_| budget::crowded()).and_then(|why| self.last.down(why)) {
            return Err(down);
        }
        if let (Err(why), Some(failure)) = (&ran.outcome, &ran.failure) {
            if let Some(down) = failure.down(why) {
                self.last = failure.clone();
                return Err(down);
            }
        }
        // A failure no later try changes ends the hold too: its catch has
        // run, or the message is a dead letter, not resumed.
        let (transition, status) = if ran.ended && ran.outcome.is_err() {
            ("failed", ran.failure.as_ref().and_then(|f| f.status))
        } else {
            ("resumed", None)
        };
        Ok(Over { end: ran, transition, status })
    }

    /// The held service answers with the failure it gave, and no call is made
    /// to it: the catch takes it now, or the message is a dead letter. Calls
    /// before it in the flow are made again. A run that found no room among
    /// the runs releases nothing yet.
    fn release(&mut self, _: &Down) -> Option<Rerun> {
        self.engine.releasing(Some(self.last.clone()));
        let ran = self.run();
        self.engine.releasing(None);
        (!budget::crowded()).then_some(Rerun { ended: true, ..ran })
    }

    fn on(&self) -> On {
        held_on(self.msg, self.carried)
    }

    fn woken(&mut self, _: Duration) -> bool {
        self.owed.write_due(self.flow, self.settled);
        false
    }

    fn held(&mut self, hold: &Held) {
        let service = hold.service.as_deref().unwrap_or_default();
        let why = format!("{}, held while {service} is down", hold.last_error);
        held_hop(self.flow, self.msg, &self.carried.child(), why, String::new(), Some((&self.msg.data, self.event)));
    }
}

/// A held message has a hop of its own from the start of its hold (ADR-0040),
/// failed and marked `vejas.hold`: in the events ring and in the record.
pub(super) fn held_hop(flow: &Unit, msg: &bus::Message, hop: &trace::Hop, why: String, preview: String, event: Option<Processed>) {
    let name = &flow.handle.spec.name;
    record_trace(name, &msg.subject, false, Some(why.clone()), vec![], preview, event, Some(hop), msg.delivery());
    if metrics::observing() {
        let span = hop_span(hop, name, flow.file, msg, flow.version, flow.overlay_of, metrics::now_nanos());
        record::end(vejas_connector::hold::held_span(span, &why), record::Extras::new().input(&msg.data));
    }
}

/// The message a unit holds on, as its state and its events name it.
pub(super) fn held_on(msg: &bus::Message, carried: &trace::Context) -> On {
    On { subject: msg.subject.clone(), stream_seq: msg.delivery().map(|d| d.stream_seq), trace: carried.clone() }
}

/// What a flow keeps in progress on the bus: for one that takes its messages
/// one by one, the message it runs, from before its first call until it is
/// settled; for any flow, the message it holds while a system is down
/// (ADR-0040). One [`InHand`] for the loop,
/// so one thread, made when the first message is kept: a flow that keeps none
/// has none.
#[derive(Default)]
pub(crate) struct Keeping {
    hand: Option<InHand>,
    /// The message the flow runs or holds, by the number `keep` gave.
    now: Option<u64>,
    /// Those whose runs are done and wait to be settled.
    ran: Vec<u64>,
    /// From a run until what it kept is settled: a stop of the runtime gives
    /// nothing back meanwhile, the call may be on its way. None while a hold
    /// waits: a stop gives back at once.
    busy: Option<Busy>,
}

impl Keeping {
    /// Keep `msg` as the one in hand, if it is not kept yet. The bus has
    /// waited for word of it since it was asked for, so a call that ends
    /// within a third of the ack wait costs no word.
    fn keep(&mut self, msg: &bus::Message) -> &InHand {
        let hand = self.hand.get_or_insert_with(InHand::start);
        if self.now.is_none() {
            let number = hand.keep(msg.keeper(), msg.since());
            self.now = Some(number);
        }
        // it came behind others that took as long as the ack wait, or the run
        // that failed did: it is kept from now on all the same
        if !hand.ours() {
            if let Some(number) = self.now.take() {
                hand.done(number);
            }
            let _ = msg.in_progress();
            self.now = Some(hand.keep(msg.keeper(), Moment::now()));
        }
        hand
    }

    /// Keep the message the flow is about to run.
    pub(crate) fn run(&mut self, msg: &bus::Message) {
        let busy = self.keep(msg).busy();
        self.busy.get_or_insert(busy);
    }

    /// Keep a message the flow holds. Told once now, as the run that failed
    /// took some of its ack wait.
    pub(crate) fn hold(&mut self, msg: &bus::Message) {
        let _ = msg.in_progress();
        self.keep(msg);
        self.busy = None;
    }

    /// The hold's last run is under way no more, and is settled next.
    pub(crate) fn held_ran(&mut self, busy: Busy) {
        self.busy = Some(busy);
    }

    /// The keeper, of a flow that keeps a message.
    pub(crate) fn hand(&self) -> Option<&InHand> {
        self.hand.as_ref()
    }

    /// Whether what is kept is still the flow's ([`InHand::ours`]).
    pub(crate) fn ours(&self) -> bool {
        self.hand.as_ref().is_none_or(InHand::ours)
    }

    /// The run of the message in hand is done: it waits to be settled.
    pub(crate) fn ran(&mut self) {
        self.ran.extend(self.now.take());
    }

    /// The message in hand is settled: acked, given back or a letter.
    pub(crate) fn done(&mut self) {
        let number = self.now.take();
        self.let_go(number);
    }

    /// The runs that waited are settled.
    pub(crate) fn settled(&mut self) {
        let ran = std::mem::take(&mut self.ran);
        self.let_go(ran);
    }

    fn let_go(&mut self, numbers: impl IntoIterator<Item = u64>) {
        if let Some(hand) = &self.hand {
            numbers.into_iter().for_each(|number| hand.done(number));
        }
        if self.now.is_none() && self.ran.is_empty() {
            self.busy = None;
        }
    }

    /// Give back all that is kept.
    fn give_back(&mut self) {
        if let Some(hand) = &self.hand {
            hand.give_back();
        }
        self.forget();
    }

    /// Say nothing more of what is kept: it is the flow's no more.
    pub(crate) fn forget(&mut self) {
        let now = self.now.take();
        let ran = std::mem::take(&mut self.ran);
        self.let_go(now.into_iter().chain(ran));
    }
}

/// A hold ended with its message neither run through nor released. A stop
/// gives it back to the bus, first in line for the next holder: true. False when it was the flow's no more
/// ([`InHand::ours`]): nothing is said of it to the bus, which gives it again,
/// to this instance or another.
pub(crate) fn given_back(says: &str, keeping: &mut Keeping, msg: &bus::Message) -> bool {
    let ours = keeping.ours();
    if ours {
        keeping.give_back();
    } else {
        keeping.forget();
        let seq = msg.delivery().map_or(0, |d| d.stream_seq);
        eprintln!("{says} the bus was not reached for most of an ack wait: the message it held, stream seq {seq}, is not run again here before the bus gives it again");
    }
    ours
}

/// One message at a time on the flow's durable from now on (ADR-0040, point
/// 3), while it holds one: the server delivers no new message of the durable
/// while that one is unacked. The messages the flow gives back are delivered
/// again whatever `max_ack_pending` says, to any instance, and another
/// instance that starts reading the flow gives the durable the server's
/// default back. Should the update fail, the delay after which the messages
/// the flow gives back come back: an ack wait, not at once into a pull.
pub(crate) fn one_at_a_time_now(
    js: &bus::JetStream,
    stream: &str,
    durable: &str,
    one_at_a_time: &mut bool,
    name: &str,
) -> Option<Duration> {
    if *one_at_a_time {
        return None;
    }
    match vejas_connector::durable::one_at_a_time(js, stream, durable, connectors::ack_wait()) {
        Ok(_) => {
            *one_at_a_time = true;
            None
        }
        Err(e) => {
            eprintln!("[vejas] {name}: one message at a time not set on {durable}: {e}");
            Some(connectors::ack_wait().max(Duration::from_secs(1)))
        }
    }
}

/// Give back the messages a flow took behind the one it holds, first to last:
/// those left of its round, and those of the round it asked for `ahead`.
/// `after`: what [`one_at_a_time_now`] says.
pub(crate) fn give_back_the_rest(round: &mut bus::Round, ahead: Option<bus::Round>, after: Option<Duration>) {
    for rest in round.rest(ahead) {
        let _ = match after {
            Some(delay) => rest.nak_after(delay),
            None => rest.nak(),
        };
    }
}

/// Give back what a stopped flow took and did not run, first to last: the
/// message in `hand`, then the rest of its `round` and of the round it asked
/// for `ahead`. The rest is read before the first is given back, as a request
/// that still waits would take it again.
pub(crate) fn give_back_at_a_stop(hand: Option<&bus::Message>, round: &mut bus::Round, ahead: Option<bus::Round>) {
    let rest = round.rest(ahead);
    for msg in hand.into_iter().chain(&rest) {
        let _ = msg.nak();
    }
}

/// Hold the message at `seq`, which the flow failed on twice after writing
/// the [`MessageGuard::IN_A_ROW`] before it as dead letters (ADR-0015,
/// Amendment E). The caller keeps it in progress. The flow says it holds, as
/// it does while a system is down (ADR-0040, point 4), and waits for a stop (a
/// reload, or the runtime's) or a person's release (point 5): true for a
/// release, false once the holder is not alive. A probe asked for is taken,
/// and probes nothing. `meanwhile` is called over and over as it waits.
pub(crate) fn hold_in_a_row(holder: &Holder, flow: &Unit, msg: &bus::Message, seq: u64, meanwhile: &mut dyn FnMut()) -> bool {
    let name = holder.name;
    let said = format!(
        "stream seq {seq}: the last {} messages the flow took in failed in a row, twice each, and are dead letters, \
         with no run passing since: the fault may be the flow's, or a service's it calls, not the messages'. The \
         flow holds this one, which failed twice too, and the messages after it, until a reload, or a release that \
         makes it a dead letter too",
        MessageGuard::IN_A_ROW
    );
    metrics::inc_breaker_trip(name);
    let hop = trace::Hop::of(msg);
    let on = held_on(msg, &hop.context());
    held_hop(flow, msg, &hop, said.clone(), connectors::trace_preview(&msg.data), None);
    let mut hold = Hold::of(holder, None, &said, None, on);
    hold.state.in_a_row = Some(MessageGuard::IN_A_ROW);
    hold.say();
    hold.show(Duration::ZERO, 0);
    loop {
        let mut woken = |_| {
            meanwhile();
            false
        };
        match hold.wait(Duration::from_secs(3600), &mut woken) {
            Woken::Stop => {
                hold.over("stopped");
                return false;
            }
            Woken::Release => {
                hold.over("released");
                eprintln!("[vejas] {name}: stream seq {seq}: released: it is a dead letter, and the flow goes on");
                return true;
            }
            Woken::ProbeNow => {
                eprintln!("[vejas] {name}: stream seq {seq}: a probe asked for: the hold waits on no system, nothing to probe");
            }
            Woken::Due => {}
        }
    }
}

/// Announce on `<root>.flow.events` that a detect unit stopped at the message
/// at `seq` after the dead letters in a row before it (ADR-0015, Amendment E),
/// as a flow's hold is announced: `held` as it stops, then `stopped`. No
/// system is down: `service` is null, and `in_a_row` says why.
pub(crate) fn in_a_row_event(js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str, msg: &bus::Message, seq: u64, since: u64) {
    let carried = trace::Hop::of(msg).context();
    let held = Held {
        service: None,
        since,
        last_error: String::new(),
        status: None,
        tries: 1,
        probes: 0,
        next_probe_at: 0,
        behind: None,
        on: On { subject: msg.subject.clone(), stream_seq: Some(seq), trace: carried },
        in_a_row: Some(MessageGuard::IN_A_ROW),
        generation: 0,
        over: false,
    };
    held.announce(js, subj_root, unit, transition);
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Held by a test that sets `NATS_URL` for a unit it runs, for as long as
    /// the unit may read it.
    pub(crate) static NATS_URL_SET: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A `nats-server` of the test's own, on a port that it chooses, with the
    /// stream `T` of `vx.>` and one message in it.
    pub(crate) struct Server {
        child: Child,
        store: std::path::PathBuf,
        /// `host:port`.
        pub(crate) at: String,
        pub(crate) nc: bus::Bus,
        pub(crate) js: bus::JetStream,
    }

    /// A `nats-server` that keeps its streams in `store`, on a port that it
    /// chooses, once it is ready. Never a port that an earlier test's server
    /// had: `bus::connect` keeps one connection for each address as long as
    /// the process lives, and that one is down.
    pub(crate) fn nats_server(store: &std::path::Path, more: &[&str]) -> (Child, u16) {
        static HAD: std::sync::Mutex<Vec<u16>> = std::sync::Mutex::new(Vec::new());
        loop {
            let (mut child, port) = nats_server_at(store, "-1", more);
            let mut had = HAD.lock().unwrap_or_else(|e| e.into_inner());
            if !had.contains(&port) {
                had.push(port);
                return (child, port);
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// The same on this port, where it was before it stopped.
    pub(crate) fn nats_server_at(store: &std::path::Path, port: &str, more: &[&str]) -> (Child, u16) {
        let mut child = Command::new("nats-server")
            .args(["-js", "-a", "127.0.0.1", "-p", port, "-sd"])
            .arg(store)
            .args(more)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("nats-server on PATH");
        let mut log = BufReader::new(child.stderr.take().unwrap()).lines().map_while(Result::ok);
        let port = log
            .by_ref()
            .find_map(|l| l.split("Listening for client connections on ").nth(1)?.rsplit(':').next()?.trim().parse().ok())
            .expect("the port nats-server listens on");
        log.by_ref().find(|l| l.contains("Server is ready")).expect("nats-server ready");
        // read to the end, so that the server never waits on a full pipe
        std::thread::spawn(move || log.count());
        (child, port)
    }

    impl Server {
        pub(crate) fn start() -> Server {
            Server::start_with(&[], "")
        }

        /// The same with these arguments more, and connected as `login`, a user
        /// and a password (`user:password@`).
        pub(crate) fn start_with(more: &[&str], login: &str) -> Server {
            static STARTED: AtomicUsize = AtomicUsize::new(0);
            let nth = STARTED.fetch_add(1, Ordering::Relaxed);
            let store = std::env::temp_dir().join(format!("vejas-flows-{}-{nth}", std::process::id()));
            let (child, port) = nats_server(&store, more);
            let at = format!("127.0.0.1:{port}");
            let nc = bus::connect(&format!("nats://{login}{at}")).unwrap();
            let js = nc.jetstream();
            js.add_stream(&bus::StreamConfig::bus("T", "vx")).unwrap();
            js.publish("vx.in", "{}").unwrap();
            Server { child, store, at, nc, js }
        }

        /// The process of the server.
        pub(crate) fn pid(&self) -> u32 {
            self.child.id()
        }

        /// The message, given by the durable consumer `durable`.
        pub(crate) fn message(&self, durable: &str) -> bus::Message {
            let source = ["vx.in".to_string()];
            self.js.create_pull_consumer_with("T", durable, &source, connectors::ack_wait(), None, None).unwrap();
            let sub = self.js.pull_durable("T", durable, Some("vx.in")).unwrap();
            let msg = sub.round_of(1).unwrap().next().unwrap();
            msg
        }

        fn kill(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.kill();
            let _ = std::fs::remove_dir_all(&self.store);
        }
    }

    /// `cargo test flows:: -- --ignored`.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_message_kept_after_one_that_was_lost_is_the_flows() {
        let _env = NATS_URL_SET.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("VEJAS_ACK_WAIT_SECS", "1");
        let mut server = Server::start();
        let msg = server.message("keeping");

        let mut keeping = Keeping::default();
        keeping.hold(&msg);
        server.kill();
        std::thread::sleep(Duration::from_millis(1200));
        assert!(!keeping.ours(), "the bus was not heard from for an ack wait");
        keeping.forget();
        keeping.run(&msg);
        assert!(keeping.ours());
    }
}
