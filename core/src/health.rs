//! Each unit's health, kept in one place, by the unit's name, until the unit
//! leaves the files: what its last events came to, the troubles it has now, and
//! the last attempt to run it that failed. What the supervision says of a unit
//! stands beside them ([`Supervision`]), and the bus above them all.
//!
//! A trouble is of one of two kinds. One has an end of its own, and lasts until
//! that end is said ([`trouble`]): `hold`, `waits`, `letter`, `letters` of a
//! message in hand, `offsets`, `publish`, `subscribe`, `partitions`, `pulls`,
//! `stream`, `snapshots`, `row`, `replay`. One is said when one message or
//! record meets something, and its end may never come: it is also over once it
//! was not said again for [`PASSES_AFTER`] ([`passing`]): `memory`,
//! `offset_field`, `room`, `timers`, and the `letters` of a message that was
//! given back to the bus.

use super::*;

/// How long a passing trouble stands after it was last said.
const PASSES_AFTER: Duration = Duration::from_secs(60);

/// How long a run goes without an error before it is taken to work, whatever
/// it does meanwhile.
pub(crate) const WORKS_AFTER: Duration = Duration::from_secs(60);

/// The `last_error` of a unit that only waits for the bus.
const BUS_AWAY: &str = "the connection to the bus is down: it waits for it";

/// What the supervision says of a unit: refused, ended, cannot start. With
/// when it said it.
#[derive(Default)]
pub(crate) struct Supervision(Option<(String, u64)>);

impl Supervision {
    pub(crate) fn say(&mut self, why: Option<String>) {
        // a reason said again keeps the time it was first said
        let kept = self.0.take().filter(|(said, _)| why.as_ref() == Some(said));
        self.0 = kept.or_else(|| why.map(|why| (why, now_secs())));
    }

    pub(crate) fn text(&self) -> Option<&str> {
        self.0.as_ref().map(|(why, _)| why.as_str())
    }
}

struct Trouble {
    key: String,
    text: String,
    since: u64,
    /// When the text was last said.
    at: u64,
    /// When a passing one is over.
    until: Option<Instant>,
}

/// A run that ended with an error, while no run has worked since.
struct Attempt {
    text: String,
    /// When the first of them ended.
    since: u64,
    at: u64,
}

#[derive(Default)]
struct Unit {
    /// Failures in a row: the last event failed while this is not 0.
    failures: u64,
    /// All the failures: a turn that added none went well.
    errors: u64,
    failing_since: Option<u64>,
    last_error: Option<String>,
    last_error_at: Option<u64>,
    last_ok_at: Option<u64>,
    troubles: Vec<Trouble>,
    attempt: Option<Attempt>,
    /// Since when the run that goes on has run.
    runs: Option<Instant>,
    turns: Option<Turns>,
}

impl Unit {
    /// The failed run is over once the run that goes on has lasted long enough.
    fn has_worked(&mut self, now: Instant) {
        if self.runs.is_some_and(|began| now.saturating_duration_since(began) >= WORKS_AFTER) {
            self.attempt = None;
        }
    }
}

static UNITS: OnceLock<Mutex<HashMap<String, Unit>>> = OnceLock::new();

fn with<R>(name: &str, change: impl FnOnce(&mut Unit) -> R) -> R {
    let mut units = UNITS.get_or_init(Default::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // no name is copied for a unit that is known: this is on each event's path
    if let Some(unit) = units.get_mut(name) {
        return change(unit);
    }
    change(units.entry(name.to_string()).or_default())
}

/// When the next turn of a unit that takes turns is, and when the last one
/// was, as `/topology` gives them: RFC 3339.
#[derive(Clone, serde::Serialize)]
pub(crate) struct Turns {
    pub(crate) next: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last: Option<String>,
}

/// None once the unit takes no turns.
pub(crate) fn turns(name: &str, turns: Option<Turns>) {
    with(name, |unit| unit.turns = turns)
}

/// One event of a unit, or one turn of a source: a failure adds to the row, a
/// success ends it.
pub(crate) fn event(name: &str, ok: bool, error: Option<&str>) {
    let now = now_secs();
    with(name, |unit| {
        if ok {
            unit.attempt = None;
            unit.failures = 0;
            unit.failing_since = None;
            unit.last_ok_at = Some(now);
        } else {
            unit.failures += 1;
            unit.errors += 1;
            unit.failing_since.get_or_insert(now);
            unit.last_error = error.map(str::to_string);
            unit.last_error_at = Some(now);
        }
    })
}

/// What the last failure says now, `was` being what it said, when it is still
/// that one.
pub(crate) fn reworded(name: &str, was: &str, now: String) {
    with(name, |unit| {
        if unit.last_error.as_deref() == Some(was) {
            unit.last_error = Some(now);
        }
    })
}

/// A turn of a source that went well, with something new or not: it ends the
/// row, unless the unit failed at something since `errors` was read.
pub(crate) fn turn_ended(name: &str, errors_before: u64) {
    if errors(name) == errors_before {
        event(name, true, None);
    }
}

/// How many events of the unit have failed.
pub(crate) fn errors(name: &str) -> u64 {
    with(name, |unit| unit.errors)
}

/// A trouble of the unit that has an end of its own, under a key of its own:
/// `text` while it lasts, None once it is over.
pub(crate) fn trouble(name: &str, key: &str, text: Option<&str>) {
    say(name, key, text, None)
}

/// A trouble of one message or record: over [`PASSES_AFTER`] after it was last
/// said, or as soon as [`trouble`] says its end.
pub(crate) fn passing(name: &str, key: &str, text: &str) {
    say(name, key, Some(text), Some(Instant::now() + PASSES_AFTER))
}

fn say(name: &str, key: &str, text: Option<&str>, until: Option<Instant>) {
    with(name, |unit| {
        let at = unit.troubles.iter().position(|t| t.key == key);
        match (at, text) {
            (Some(at), Some(text)) => {
                let trouble = &mut unit.troubles[at];
                (trouble.text, trouble.at, trouble.until) = (text.to_string(), now_secs(), until);
            }
            (None, Some(text)) => {
                let now = now_secs();
                unit.troubles.push(Trouble { key: key.to_string(), text: text.to_string(), since: now, at: now, until })
            }
            (Some(at), None) => {
                unit.troubles.remove(at);
            }
            (None, None) => {}
        }
    })
}

/// A run of the unit starts: the troubles of the run before are over.
pub(crate) fn run_starts(name: &str) {
    with(name, |unit| {
        unit.troubles.clear();
        unit.runs = None;
    })
}

/// The unit's driver is called: from now on the run can be taken to work.
pub(crate) fn driver_runs(name: &str) {
    with(name, |unit| unit.runs = Some(Instant::now()))
}

/// A run ended with an error: it is the unit's until a run works.
pub(crate) fn attempt_failed(name: &str, why: &str) {
    let now = now_secs();
    with(name, |unit| {
        unit.has_worked(Instant::now());
        let since = unit.attempt.as_ref().map_or(now, |a| a.since);
        unit.attempt = Some(Attempt { text: why.to_string(), since, at: now });
        unit.runs = None;
    })
}

/// The unit's driver says that it does its work.
pub(crate) fn works(name: &str) {
    with(name, |unit| unit.attempt = None)
}

/// The unit left the files: what is put under its name has no past.
pub(crate) fn forget(name: &str) {
    UNITS.get_or_init(Default::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(name);
}

/// Since when the bus is away. It waits for nothing.
pub(crate) fn bus_away() -> Option<u64> {
    bus::away_since(&vejas_connector::bus_url!())
}

/// The bus as `/topology` gives it: since when it is away, and why the last
/// try to connect to it failed.
pub(crate) fn bus_state() -> Value {
    let url = vejas_connector::bus_url!();
    let away = bus::away_since(&url);
    let server = bus::server_version(&url);
    json!({"connected": away.is_none(), "since": away, "error": bus::away_because(&url), "server": server})
}

/// The oldest nats-server that gives the next dead letter of a queue from
/// which letters were taken one by one; an older one can jump over one.
const SERVER_FIRST_RIGHT: (u64, u64, u64) = (2, 10, 25);

/// Whether a nats-server writes how far a consumer has read over what it wrote
/// before, in place: one that is killed between the two leaves an empty file,
/// which says that the consumer has read nothing.
fn writes_places_over(server: (u64, u64, u64)) -> bool {
    server < (2, 11, 11) || server == (2, 12, 0)
}

/// What the log says of a server that can lose something of what it holds:
/// nothing of a version that cannot be read.
pub(crate) fn server_too_old(version: &str) -> Option<String> {
    let mut parts = version.split(['.', '-', '+']).map(|part| part.parse::<u64>().ok());
    let read = (parts.next()??, parts.next()??, parts.next()??);
    let (major, minor, patch) = SERVER_FIRST_RIGHT;
    if read < SERVER_FIRST_RIGHT {
        return Some(format!("[vejas] nats-server {version} is older than {major}.{minor}.{patch}: it can pass over dead letters that it holds; update it"));
    }
    writes_places_over(read).then(|| {
        format!(
            "[vejas] nats-server {version} can forget how far a unit has read if it is killed as it writes it: the unit then reads the \
             stream from its first message; 2.11.11, 2.12.1 and later write it whole; update it"
        )
    })
}

/// A unit's health as `/topology` and `/metrics` give it.
pub(crate) struct View {
    pub(crate) health: &'static str,
    pub(crate) failures: u64,
    pub(crate) failing_since: Option<u64>,
    pub(crate) last_error_at: Option<u64>,
    pub(crate) last_ok_at: Option<u64>,
    /// That the bus is away, else the supervision's text, else the oldest
    /// trouble, else the run that failed, else the last event's error when
    /// that event failed.
    pub(crate) last_error: Option<String>,
    pub(crate) turns: Option<Turns>,
}

pub(crate) fn view(name: &str, status: &str, supervision: &Supervision) -> View {
    view_at(name, status, supervision, bus_away(), Instant::now())
}

/// Whether the unit says that it holds a message for a system that is down.
pub(crate) fn held(name: &str) -> bool {
    let units = UNITS.get_or_init(Default::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    units.get(name).is_some_and(|unit| unit.troubles.iter().any(|t| t.key == "hold"))
}

/// [`view`], with since when the bus is away and the time given.
pub(crate) fn view_at(name: &str, status: &str, supervision: &Supervision, away: Option<u64>, now: Instant) -> View {
    with(name, |unit| {
        unit.troubles.retain(|t| t.until.is_none_or(|until| now < until));
        unit.has_worked(now);
        // a sink that holds its message stays held while it waits for the bus
        let held = away.is_some() && status == "waiting" && unit.troubles.iter().any(|t| t.key == "hold");
        let status = if held { "held" } else { status };
        // an `api` flow ("serving") tells its callers itself; a unit that
        // already waits for the bus says it with the same words as the others
        let away = away.filter(|_| match status.split_whitespace().next().unwrap_or_default() {
            "running" | "starting" | "restarting" | "rebuilding" | "standby" => true,
            "waiting" => unit.troubles.iter().any(|t| t.key == "waits"),
            _ => false,
        });
        let oldest = unit.troubles.iter().min_by_key(|t| t.since);
        let attempt = unit.attempt.as_ref();
        let failed = unit.failures > 0;
        let failing_since = [
            away,
            oldest.map(|t| t.since),
            attempt.map(|a| a.since),
            unit.failing_since,
        ];
        let said = away
            .map(|since| (BUS_AWAY, Some(since)))
            .or_else(|| supervision.0.as_ref().map(|(why, at)| (why.as_str(), Some(*at))))
            .or_else(|| oldest.map(|t| (t.text.as_str(), Some(t.at))))
            .or_else(|| attempt.map(|a| (a.text.as_str(), Some(a.at))))
            .or_else(|| unit.last_error.as_deref().filter(|_| failed).map(|why| (why, unit.last_error_at)));
        View {
            health: match away {
                Some(_) => "waiting",
                // a unit that no instance can take the lease of does not
                // stand by for a holder
                None if status.starts_with("standby") && unit.troubles.iter().any(|t| t.key == "lease") => "failing",
                None => word(status, oldest.is_some() || attempt.is_some(), failed),
            },
            failures: unit.failures,
            failing_since: failing_since.into_iter().flatten().min(),
            last_error_at: said.and_then(|(_, at)| at).or(unit.last_error_at),
            last_ok_at: unit.last_ok_at,
            last_error: said.map(|(why, _)| why.to_string()),
            turns: unit.turns.clone(),
        }
    })
}

/// The one word of a unit's health, from its status, whether it has a trouble,
/// and whether its last event failed.
fn word(status: &str, troubled: bool, failed: bool) -> &'static str {
    match status.split_whitespace().next().unwrap_or_default() {
        "disabled" => "disabled",
        "failed" | "restarting" | "stopped" => "stopped",
        "held" => "held",
        "waiting" => "waiting",
        "standby" => "standby",
        _ if troubled || failed => "failing",
        _ => "ok",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_that_can_lose_what_it_holds_is_said() {
        for version in ["2.10.0", "2.10.24", "2.9.99", "1.4.1"] {
            assert!(server_too_old(version).is_some_and(|line| line.contains(version) && line.contains("older than 2.10.25")), "{version}");
        }
        for version in ["2.10.25", "2.10.29", "2.11.0", "2.11.10", "2.12.0"] {
            assert!(server_too_old(version).is_some_and(|line| line.contains(version) && line.contains("how far a unit has read")), "{version}");
        }
        for version in ["2.11.11", "2.12.1", "2.14.0-beta.1", "2.15.4", "3.0.0", "", "2.10", "latest"] {
            assert_eq!(server_too_old(version), None, "{version}");
        }
    }

    #[test]
    fn the_word_of_a_unit() {
        for (status, troubled, failed, said) in [
            ("running", false, false, "ok"),
            ("running (sink)", false, true, "failing"),
            ("running (source:mqtt)", true, false, "failing"),
            ("serving (api)", false, false, "ok"),
            ("starting", false, false, "ok"),
            ("rebuilding", false, false, "ok"),
            ("held", true, true, "held"),
            ("waiting", true, false, "waiting"),
            ("standby (source:timer)", false, true, "standby"),
            ("failed", false, false, "stopped"),
            ("restarting", true, true, "stopped"),
            ("stopped", false, false, "stopped"),
            ("disabled", false, true, "disabled"),
        ] {
            assert_eq!(word(status, troubled, failed), said, "{status} {troubled} {failed}");
        }
    }

    #[test]
    fn a_row_of_failures_ends_at_a_success_and_a_trouble_when_it_is_over() {
        let name = "flow:health_row";
        let seen = || view_at(name, "running", &Supervision::default(), None, Instant::now());
        event(name, false, Some("one"));
        event(name, false, Some("two"));
        let v = seen();
        assert_eq!((v.health, v.failures, v.last_error.as_deref()), ("failing", 2, Some("two")));
        assert!(v.failing_since.is_some());
        trouble(name, "memory", Some("not written"));
        trouble(name, "letters", Some("refused"));
        assert_eq!(seen().last_error.as_deref(), Some("not written"));
        event(name, true, None);
        let v = seen();
        assert_eq!((v.health, v.failures, v.last_error.as_deref()), ("failing", 0, Some("not written")));
        // since the oldest trouble, not since the row that ended
        assert!(v.failing_since.is_some());
        assert!(v.last_error_at.is_some() && v.last_ok_at.is_some());
        trouble(name, "memory", None);
        assert_eq!(seen().last_error.as_deref(), Some("refused"));
        run_starts(name);
        let v = seen();
        assert_eq!((v.health, v.last_error), ("ok", None));
        assert_eq!(errors(name), 2);
        let mut said = Supervision::default();
        said.say(Some("refused at load".into()));
        event(name, false, Some("three"));
        assert_eq!(view_at(name, "failed", &said, None, Instant::now()).last_error.as_deref(), Some("refused at load"));
    }

    /// The word, the text, `failing_since` and `last_error_at` of a unit that
    /// is shown `later` from now.
    fn shown(name: &str, status: &str, away: Option<u64>, later: u64) -> (&'static str, Option<String>, Option<u64>, Option<u64>) {
        let at = Instant::now() + Duration::from_secs(later);
        let v = view_at(name, status, &Supervision::default(), away, at);
        (v.health, v.last_error, v.failing_since, v.last_error_at)
    }

    #[test]
    fn a_unit_whose_lease_the_bus_does_not_write_is_not_one_that_stands_by() {
        let name = "connector:health_lease";
        assert_eq!(shown(name, "standby (source:timer)", None, 0).0, "standby");
        trouble(name, "lease", Some("the bus does not write it"));
        let (word, why, ..) = shown(name, "standby (source:timer)", None, 0);
        assert_eq!((word, why.as_deref()), ("failing", Some("the bus does not write it")));
        trouble(name, "lease", None);
        assert_eq!(shown(name, "standby (source:timer)", None, 0).0, "standby");
    }

    #[test]
    fn a_unit_waits_for_a_bus_that_is_away_unless_something_else_holds_it() {
        let name = "flow:health_bus";
        let waits = ("waiting", Some(BUS_AWAY.to_string()), Some(7), Some(7));
        for status in ["running", "running (sink, leader)", "starting", "restarting", "rebuilding", "standby (source:timer)"] {
            assert_eq!(shown(name, status, Some(7), 0), waits, "{status}");
        }
        for (status, said) in [("held", "held"), ("failed", "stopped"), ("stopped", "stopped"), ("serving (api)", "ok"), ("waiting", "waiting")] {
            assert_eq!(shown(name, status, Some(7), 0), (said, None, None, None), "{status}");
        }
        trouble(name, "waits", Some("nothing is sent"));
        assert_eq!(shown(name, "waiting", Some(7), 0), waits);
        trouble(name, "hold", Some("its system is down"));
        assert_eq!(shown(name, "waiting", Some(7), 0).0, "held");
        trouble(name, "hold", None);
        // the oldest of what holds it
        event(name, false, Some("one"));
        let since = shown(name, "running", None, 0).2.expect("failing");
        assert_eq!(shown(name, "running", Some(since + 100), 0).2, Some(since));
    }

    #[test]
    fn a_passing_trouble_is_over_after_a_while_or_when_its_end_is_said() {
        let name = "flow:health_passing";
        passing(name, "memory", "not written");
        let (word, text, since, at) = shown(name, "running", None, 59);
        assert_eq!((word, text.as_deref()), ("failing", Some("not written")));
        assert!(since.is_some() && at.is_some());
        assert_eq!(shown(name, "running", None, 61), ("ok", None, None, None));
        passing(name, "memory", "not written");
        trouble(name, "memory", None);
        assert_eq!(shown(name, "running", None, 0).0, "ok");
        // one with an end of its own stays
        trouble(name, "letters", Some("refused"));
        assert_eq!(shown(name, "running", None, 3600).0, "failing");
    }

    #[test]
    fn a_run_that_failed_is_the_units_until_one_works() {
        let name = "connector:health_attempt";
        let fails = || {
            run_starts(name);
            driver_runs(name);
            attempt_failed(name, "no broker");
        };
        let failing = |later| {
            let (word, text, since, at) = shown(name, "running (source:kafka)", None, later);
            word == "failing" && text.as_deref() == Some("no broker") && since.is_some() && at.is_some()
        };
        fails();
        // the pause, however long, and the next run before it works
        assert!(failing(3600));
        run_starts(name);
        assert!(failing(3600));
        driver_runs(name);
        assert!(failing(59));
        assert_eq!(shown(name, "running", None, 61), ("ok", None, None, None));
        fails();
        works(name);
        assert_eq!(shown(name, "running", None, 0).0, "ok");
        fails();
        event(name, true, None);
        assert_eq!(shown(name, "running", None, 0).0, "ok");
        // since the first that failed in a row, one that ran a while ends it
        fails();
        with(name, |unit| unit.attempt.as_mut().unwrap().since = 7);
        fails();
        assert_eq!(shown(name, "running", None, 0).2, Some(7));
        with(name, |unit| unit.runs = Instant::now().checked_sub(WORKS_AFTER));
        attempt_failed(name, "no broker");
        assert!(shown(name, "running", None, 0).2 > Some(7));
        forget(name);
        assert_eq!(shown(name, "running", None, 0), ("ok", None, None, None));
    }

    /// The supervision's text has one writer, and no other field takes a
    /// unit's last error.
    #[test]
    fn nothing_else_writes_a_last_error() {
        fn read(dir: &Path, found: &mut Vec<String>) {
            for entry in fs::read_dir(dir).expect("the sources").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    read(&path, found);
                } else if path.extension().is_some_and(|e| e == "rs") && !path.ends_with("health.rs") {
                    let written = concat!("last_error", " = ");
                    // a hold's own state, not a unit's
                    let holds = concat!("state.last_error", " = ");
                    for line in fs::read_to_string(&path).expect("a source").lines() {
                        if line.contains(written) && !line.contains(holds) {
                            found.push(format!("{}: {}", path.display(), line.trim()));
                        }
                    }
                }
            }
        }
        let mut found = Vec::new();
        read(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut found);
        assert_eq!(found, Vec::<String>::new());
    }
}
