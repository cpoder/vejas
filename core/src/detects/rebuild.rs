//! A state that cannot be put back is rebuilt: the unit reads again from the
//! stream what its engine needs, up to where it stands, and goes on from
//! there. It publishes nothing of what comes out: that was published as the
//! messages were read first.

use super::*;
use bus::Start;
use varpulis_engine::DateTime;
use vejas_connector::clock::iso8601_utc;
use vejas_connector::pull::Past;

/// How late the events of a source can come after what they say, with a
/// rebuild that still reads all that its rule needs.
const LATE: Duration = Duration::from_secs(3600);

/// The minute before a snapshot that does not say what time its engine had
/// been told: what silence closed in it is raised again, under the same ids.
const UNTOLD: Duration = Duration::from_secs(60);

/// A state that the unit had where it stands, and that its engine does not
/// hold.
pub(super) struct Lost {
    /// What became of it.
    pub(super) why: String,
    /// How many streams start again without what they held when it is not
    /// rebuilt; 0 when nothing says that they held anything.
    pub(super) streams: u64,
    /// When its snapshot was taken, if it had one, and what time its engine
    /// had been told, if that one says it ([`connectors::Snapshot::told`]).
    pub(super) taken_at: Option<u64>,
    pub(super) told: Option<i64>,
}

fn nanos(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
}

/// Where the stream, as it is `now`, is read from to have back the state of a
/// rule that reaches back by `reach`, as it was once each of its sources had
/// said what was stored at `stored`; and whether that is all it needs, or the
/// stream let go of some of it. All of the stream when no time is given.
///
/// A source is behind the bus's clock by how late its events come, and by
/// `grace` once it is silent.
fn since(reach: Duration, grace: Duration, stored: Option<i64>, now: &bus::StreamState) -> (Start, bool) {
    let from = stored.map(|stored| stored.saturating_sub(nanos(reach + grace + LATE)));
    match (from, now.first_stored) {
        (Some(from), Some(first)) if first <= from => (Start::Stored(from), true),
        _ => (Start::Seq(now.first_seq), now.first_seq <= 1),
    }
}

/// A stream, read again up to the sequence `to`.
struct Again<'a> {
    js: &'a bus::JetStream,
    stream: &'a str,
    filters: &'a [String],
    now: bus::StreamState,
    to: u64,
    goes_on: &'a dyn Fn() -> bool,
}

impl Again<'_> {
    /// Give `take` what the engine of a rule needs to stand where it stood:
    /// all that is stored from `start` on, and before that, where each source
    /// was. The engine tells how late an event is, and how long a source has
    /// been silent, by the source's last events, however old: so those of the
    /// time `late` up to its last one come first. The silence of a source that
    /// never said anything counts from the first event of all: `take` says
    /// whether a message was one.
    fn state(&self, start: Start, late: Duration, take: &mut dyn FnMut(&bus::Message) -> bool) -> Result<(), String> {
        if let Start::Stored(from) = start {
            self.read(self.filters, Start::Seq(self.now.first_seq), |msg| !take(msg))?;
            for topic in self.filters {
                let Some(last) = self.last_before(topic, from)? else { continue };
                self.read(std::slice::from_ref(topic), Start::Stored(last.saturating_sub(nanos(late))), |msg| {
                    let before = MessageMark::of(msg).stored.is_some_and(|stored| stored < from);
                    if before {
                        take(msg);
                    }
                    before
                })?;
            }
        }
        self.read(self.filters, start, |msg| {
            take(msg);
            true
        })
    }

    /// The messages of `topics` from `start` on, given to `take` until it
    /// answers false.
    fn read(&self, topics: &[String], start: Start, mut take: impl FnMut(&bus::Message) -> bool) -> Result<(), String> {
        let past = Past {
            js: self.js,
            stream: self.stream,
            filters: &topics.iter().map(String::as_str).collect::<Vec<_>>(),
            kept: Duration::from_secs(60),
            goes_on: self.goes_on,
            // a message that no delivery brings was a dead letter that no
            // engine took
            behind: &|mut seq| {
                while let Some((odd, _)) = unreadable_after(self.js, self.stream, topics, seq.saturating_sub(1))? {
                    seq = odd + 1;
                }
                Ok(seq)
            },
        };
        past.up_to(start, self.to, |_, msg| Ok(take(msg) && (self.goes_on)()))
    }

    /// When the stream stored the last message of `topic` that it holds from
    /// before `time`. Each look at what comes behind the middle of the stream
    /// leaves half of it to look at.
    fn last_before(&self, topic: &String, time: i64) -> Result<Option<i64>, String> {
        let (mut after, mut end, mut last) = (self.now.first_seq.saturating_sub(1), self.to, None);
        while after < end {
            let middle = after + (end - after) / 2;
            match next_message(self.js, self.stream, std::slice::from_ref(topic), middle)?.map(|next| next.mark) {
                Some(MessageMark { seq, stored: Some(stored) }) if stored < time => (after, last) = (seq, Some(stored)),
                _ => end = middle,
            }
        }
        Ok(last)
    }

    /// When the stream stored the last message of the source that has been
    /// silent the longest, up to `stored`. None when one never said anything.
    fn quietest(&self, stored: i64) -> Result<Option<i64>, String> {
        let mut earliest = Some(stored);
        for topic in self.filters {
            earliest = earliest.min(self.last_before(topic, stored.saturating_add(1))?);
        }
        Ok(earliest)
    }
}

/// Read again what the unit's engine lost, up to where it stands. What cannot
/// be had so is said, and counted. An end when the unit stops, or loses its
/// lease, meanwhile: nothing was stored or changed.
pub(super) fn rebuild(
    unit: &Attempt,
    from: &mut Restored,
    place: &mut Place,
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Option<Ended>, String> {
    let Some(Lost { why, streams, taken_at, told }) = from.lost.take() else { return Ok(None) };
    let Attempt { handle, js, stream, subj_root, sources, filters, lease, .. } = *unit;
    let name = &handle.spec.name;
    let now = from.now.filter(|_| place.same).map(Now::state);
    let (Some(now), Some(reach)) = (now, program.reach()) else {
        if streams > 0 {
            eprintln!("[vejas] {name}: {why}: the unit starts after that without what it held");
            losses.reset(name, streams, js, subj_root);
        }
        return Ok(None);
    };
    let to = place.stand.seq;
    let taken_at = taken_at.map(|secs| nanos(Duration::from_secs(secs)));
    let lost_lease = || lease.as_ref().is_some_and(|held| held.lost());
    let goes_on = || RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) && !lost_lease();
    let again = Again { js, stream, filters, now, to, goes_on: &goes_on };
    let grace = unit.settings.idle_grace;
    // with no grace, a source that is silent holds the rule where it was
    let stored = match place.stand.stored.or(taken_at) {
        Some(stored) if grace.is_none() => again.quietest(stored)?,
        stored => stored,
    };
    let (start, whole) = since(reach, grace.unwrap_or_default(), stored, &now);
    let at = match start {
        Start::Stored(nanos) => format!("what it stored since {}", iso8601_utc(u64::try_from(nanos / 1_000_000_000).unwrap_or(0))),
        _ => format!("all it holds from seq {}", now.first_seq),
    };
    eprintln!("[vejas] {name}: {why}: the unit reads {stream} again, {at}, up to seq {to}, and publishes nothing of it");
    if !whole {
        eprintln!("[vejas] {name}: {stream} let go of what came before seq {}: what the unit held of that is lost", now.first_seq);
        losses.reset(name, streams.max(1), js, subj_root);
    }
    let say = |read: u64, at: u64| {
        set_state(handle, |st| (st.status, st.rebuilding) = ("rebuilding".into(), Rebuilding { read, at, to }));
        Instant::now()
    };
    let began = say(0, 0);
    let (mut said, mut read, mut fed) = (began, 0u64, place.stand.fed);
    again.state(start, LATE, &mut |msg| {
        read += 1;
        let mark = MessageMark::of(msg);
        if said.elapsed() >= Duration::from_secs(1) {
            said = say(read, mark.seq);
        }
        // the replay of another unit's dead letter was not fed (`reader`)
        let fits = !msg.replay_elsewhere(name) && !guard.passes_over(mark);
        let Some(event_type) = event_type_of(sources, &msg.subject).filter(|_| fits) else { return false };
        fed = mark;
        guard.rebuilding = Some(mark);
        // one that the engine refuses was a dead letter then
        let taken_in = give(program, event_type, msg, arrival(mark)).is_ok();
        guard.rebuilding = None;
        taken_in
    })?;
    if !goes_on() {
        return Ok(Some(if lost_lease() { Ended::LeaseLost } else { Ended::Stopped }));
    }
    // What silence had closed closes, and what it closes next is named after
    // the last message fed, as it would have been.
    let told = told.or(taken_at.map(|taken_at| taken_at.saturating_sub(nanos(UNTOLD)))).filter(|_| grace.is_some());
    if let Some(told) = told {
        program.tick_at(DateTime::from_timestamp_nanos(told)).map_err(|e| format!("tick: {e}"))?;
    }
    place.stand = place.stand.with_fed(Some(fed)).told_by(told);
    losses.starts_from(program);
    metrics::inc_rebuilt(name);
    eprintln!("[vejas] {name}: its state is rebuilt: {read} messages read again in {:.1} s", began.elapsed().as_secs_f64());
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use varpulis_engine::{Program, TimeHint};

    const SEC: i64 = 1_000_000_000;
    const HOUR: i64 = 3600 * SEC;
    const GRACE: Duration = Duration::from_secs(60);

    fn stream(first_seq: u64, first_stored: Option<i64>) -> bus::StreamState {
        bus::StreamState { first_seq, last_seq: 900, messages: 1, consumers: 1, max_age: Duration::ZERO, created: Some(0), first_stored }
    }

    #[test]
    fn a_state_is_had_back_from_its_reach_the_grace_and_an_hour_before() {
        let (four, stored) = (Duration::from_secs(4 * 3600), Some(100 * HOUR));
        let from = |hours: i64| (Start::Stored(hours * HOUR - 60 * SEC), true);
        let rows = [
            ("within 4 h", four, GRACE, stored, stream(1, Some(0)), from(95)),
            ("a filter", Duration::ZERO, GRACE, stored, stream(70, Some(50 * HOUR)), from(99)),
            ("a grace of 6 h", four, Duration::from_secs(6 * 3600), stored, stream(1, Some(0)), (Start::Stored(89 * HOUR), true)),
            ("a stream that is younger", four, GRACE, stored, stream(1, Some(98 * HOUR)), (Start::Seq(1), true)),
            ("one that let go of some of it", four, GRACE, stored, stream(70, Some(98 * HOUR)), (Start::Seq(70), false)),
            ("a source that never came", four, Duration::ZERO, None, stream(1, Some(0)), (Start::Seq(1), true)),
            ("a reach past the clocks", Duration::MAX / 4, GRACE, stored, stream(1, Some(0)), (Start::Seq(1), true)),
        ];
        for (what, reach, grace, stored, now, want) in rows {
            assert_eq!(since(reach, grace, stored, &now), want, "{what}");
        }
    }

    /// `cargo test rebuild::tests -- --ignored`.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_stream_gives_the_last_of_each_source_before_all_since_the_start() {
        // the stream `T`, with a message at seq 1 on a subject of none
        let server = crate::flows::hold::tests::Server::start();
        let js = &server.js;
        let late = Duration::from_millis(400);
        for messages in ["bc", "aa", "baa", "bacab"] {
            std::thread::sleep(late + Duration::from_millis(100));
            for source in messages.chars() {
                js.publish(&format!("vx.{source}"), "{}").unwrap();
            }
        }
        let stored = |seq| js.message_stored("T", seq).unwrap().unwrap();
        let filters = ["vx.a", "vx.b", "vx.c"].map(String::from);
        let now = js.stream_state("T").unwrap();
        let again = Again { js, stream: "T", filters: &filters, now, to: 12, goes_on: &|| true };
        let given = |start| {
            let mut given = Vec::new();
            again
                .state(start, late, &mut |msg| {
                    given.push(MessageMark::of(msg).seq);
                    // no event: the first of all is the next one
                    given.last() != Some(&2)
                })
                .unwrap();
            given
        };
        // b, c | a, a | b, a, a | b, a, c, a, b from seq 2 on
        assert_eq!(given(Start::Stored(stored(9))), [2, 3, 7, 8, 6, 3, 9, 10, 11, 12]);
        assert_eq!(given(Start::Seq(1)), (2..=12).collect::<Vec<_>>());

        assert_eq!(again.quietest(stored(8)).unwrap(), Some(stored(3)));
        assert_eq!(again.quietest(stored(12)).unwrap(), Some(stored(9)));
        let more = [&filters[..], &["vx.never".into()]].concat();
        assert_eq!(Again { filters: &more, ..again }.quietest(stored(12)).unwrap(), None);
    }

    /// Rules whose events give their state back, over the sources `A`, `B` and
    /// `C`: sequences, by key or not, absences, a closure, an `and`, joins, and
    /// a rule that reads another.
    const RULES: [&str; 11] = [
        "stream S = A as a -> B where k == a.k as b .within(3h) .emit(a: a.n, b: b.n)",
        "stream S = A as a -> B as b -> C as c .partition_by(k) .within(2h) .emit(a: a.n, b: b.n, c: c.n)",
        "pattern P = A as a -> NOT B where k == a.k within 4h\nstream S = P .emit(a: a.n)",
        "pattern P = A as a -> NOT B where k == a.k within 5m partition by k\nstream S = P .emit(a: a.n)",
        "pattern P = A as a -> NOT B where k == a.k -> C as c within 2h\nstream S = P .emit(a: a.n, c: c.n)",
        "stream S = A as a -> all B where k == a.k as b -> C where k == a.k as c .within(90m) .emit(a: a.n, c: c.n, m: count(b))",
        "pattern P = A as a and B where k == a.k as b and C where k == a.k as c within 1h\nstream S = P .emit(a: a.n, b: b.n, c: c.n)",
        "stream S = join(A, B) .on(A.k == B.k) .window(1h) .emit(a: A.n, b: B.n)",
        "stream S = left_join(A, B) .on(A.k == B.k) .window(1h) .emit(a: A.n, b: B.n)",
        "stream S = full_join(A, B) .on(A.k == B.k) .window(20m) .watermark(out_of_order: 5m) .emit(a: A.n, b: B.n)",
        "pattern P = A as a -> NOT B where k == a.k within 1h\nstream Q = P .emit(k: a.k, n: a.n)\n\
         stream S = Q as q -> C where k == q.k as c .within(2h) .emit(q: q.n, c: c.n)",
    ];

    fn program(rule: &str, grace: Option<Duration>) -> Program {
        let head: String = ["A", "B", "C"].iter().map(|t| format!("event {t}:\n    k: str\n    n: int\n")).collect();
        let mut program = compile_detect(&format!("{head}{}\n", rule.replace(" .", "\n    ."))).unwrap_or_else(|e| panic!("{rule}: {e}"));
        program.set_idle_grace(grace);
        program
    }

    /// What a unit gives its engine, at a time on the bus's clock: a message,
    /// or none when nothing came by then.
    type Call = (i64, Option<(&'static str, String)>);

    fn feeds(program: &mut Program, (at, message): &Call) -> Vec<varpulis_engine::Emit> {
        let Some((kind, payload)) = message else { return Vec::new() };
        program.feed_json_at(kind, payload.as_bytes(), TimeHint::None, DateTime::from_timestamp_nanos(*at)).unwrap()
    }

    fn raises(program: &mut Program, call: &Call) -> Vec<String> {
        let mut emits = program.tick_at(DateTime::from_timestamp_nanos(call.0)).unwrap();
        emits.extend(feeds(program, call));
        let mut said: Vec<String> = emits.iter().map(|emit| String::from_utf8(emit.to_payload()).unwrap()).collect();
        said.sort();
        said
    }

    /// Some days of three sources, whose events come up to half an hour late,
    /// each source its own. One is quiet for hours at times, and in some
    /// stories one never comes.
    fn story(random: &mut impl FnMut(i64) -> i64) -> Vec<Call> {
        let lags = [0; 3].map(|_| random(30 * 60));
        let (never, mut quiet) = (random(8), 3);
        let mut at = 1_796_000_000;
        let mut calls: Vec<Call> = Vec::new();
        for n in 0..300 {
            let gap = if random(45) == 0 { 4 * 3600 } else { [1, 10, 60, 60, 60, 300, 300, 300, 1500][random(9) as usize] };
            // silence is told in some steps, or none
            for _ in 0..random(3) {
                let tick = at.max(calls.last().map_or(0, |call| call.0 / SEC)) + random(gap);
                if tick <= at + gap {
                    calls.push((tick * SEC, None));
                }
            }
            at += gap;
            if random(40) == 0 {
                quiet = random(4);
            }
            let source = random(3);
            if source != quiet && source != never {
                let lag = lags[source as usize] - random(1 + lags[source as usize] / 4);
                let payload = format!(r#"{{"k":"k{}","n":{n},"ts":{}}}"#, random(2), (at - lag) * 1000);
                calls.push((at * SEC, Some((["A", "B", "C"][source as usize], payload))));
            }
        }
        calls
    }

    /// What [`Again::state`] gives, and [`Again::quietest`] finds, of a stream
    /// that holds these messages.
    fn read_again<'a>(program: &Program, rule: &str, grace: Option<Duration>, held: &[&'a Call]) -> Vec<&'a Call> {
        let of = |source: &str, before: i64| -> Vec<&'a Call> {
            held.iter().filter(|(at, message)| *at < before && message.as_ref().unwrap().0 == source).copied().collect()
        };
        let mut stored = held.last().map(|call| call.0);
        if grace.is_none() {
            let read = ["A", "B", "C"].into_iter().filter(|source| rule.contains(source));
            stored = stored.min(read.map(|source| of(source, i64::MAX).last().map(|call| call.0)).min().unwrap());
        }
        let now = stream(1, held.first().map(|call| call.0));
        let (Start::Stored(from), _) = since(program.reach().unwrap(), grace.unwrap_or_default(), stored, &now) else {
            return held.to_vec();
        };
        let mut given = vec![held[0]];
        for source in ["A", "B", "C"] {
            let before = of(source, from);
            given.extend(before.iter().filter(|call| call.0 >= before.last().unwrap().0 - nanos(LATE)));
        }
        given.extend(held.iter().filter(|call| call.0 >= from));
        given
    }

    /// A unit whose state is lost at any place, and read again from its stream,
    /// raises from there on what the unit that kept it raises, as it does.
    /// `REBUILD_STORIES=200` for more of them.
    #[test]
    fn a_state_read_again_goes_on_as_the_one_that_was_lost() {
        let stories = std::env::var("REBUILD_STORIES").ok().and_then(|n| n.parse().ok()).unwrap_or(3);
        for (nth, rule) in RULES.iter().enumerate() {
            let (mut alerts, mut messages, mut again) = (0, 0, 0);
            for seed in 0..stories {
                let mut state = (seed * RULES.len() + nth + 1) as u64;
                let mut random = |below: i64| {
                    state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    (state >> 33) as i64 % below.max(1)
                };
                let calls = story(&mut random);
                let grace = (seed % 4 != 3).then_some(GRACE);
                let mut kept = program(rule, grace);
                let raised: Vec<Vec<String>> = calls.iter().map(|call| raises(&mut kept, call)).collect();
                alerts += raised.iter().flatten().count();
                for _ in 0..12 {
                    let lost = 60 + random(calls.len() as i64 - 60) as usize;
                    let held: Vec<&Call> = calls[..lost].iter().filter(|call| call.1.is_some()).collect();
                    let mut rebuilt = program(rule, grace);
                    let given = read_again(&rebuilt, rule, grace, &held);
                    (messages, again) = (messages + held.len(), again + given.len());
                    for call in given {
                        feeds(&mut rebuilt, call);
                    }
                    rebuilt.tick_at(DateTime::from_timestamp_nanos(calls[lost - 1].0)).unwrap();
                    for (at, call) in calls.iter().enumerate().skip(lost) {
                        assert_eq!(raises(&mut rebuilt, call), raised[at], "{rule}\nstory {seed}, lost after {lost}, at {at}");
                    }
                }
            }
            println!("{alerts} alerts, {again} of {messages} messages read again: {rule}");
            assert!(alerts > 2 * stories && again < messages * 3 / 4, "{alerts} alerts, {again} of {messages} messages: {rule}");
        }
    }
}
