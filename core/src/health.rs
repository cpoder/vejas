//! Each unit's health, kept in one place, by the unit's name, for the life of
//! the process: what its last events came to, and the troubles that last until
//! they are said to be over. What the supervision says of a unit stands beside
//! them ([`Supervision`]).

use super::*;

/// What the supervision says of a unit: refused, ended, cannot start.
#[derive(Default)]
pub(crate) struct Supervision(Option<String>);

impl Supervision {
    pub(crate) fn say(&mut self, why: Option<String>) {
        self.0 = why;
    }

    pub(crate) fn text(&self) -> Option<&str> {
        self.0.as_deref()
    }
}

struct Trouble {
    key: String,
    text: String,
    since: u64,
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
    /// The oldest first.
    troubles: Vec<Trouble>,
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

/// One event of a unit, or one turn of a source: a failure adds to the row, a
/// success ends it.
pub(crate) fn event(name: &str, ok: bool, error: Option<&str>) {
    let now = now_secs();
    with(name, |unit| {
        if ok {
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

/// A trouble of the unit, under a key of its own: `text` while it lasts, None
/// once it is over.
pub(crate) fn trouble(name: &str, key: &str, text: Option<&str>) {
    with(name, |unit| {
        let at = unit.troubles.iter().position(|t| t.key == key);
        match (at, text) {
            (Some(at), Some(text)) => unit.troubles[at].text = text.to_string(),
            (None, Some(text)) => {
                unit.troubles.push(Trouble { key: key.to_string(), text: text.to_string(), since: now_secs() })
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
    with(name, |unit| unit.troubles.clear())
}

/// A unit's health as `/topology` and `/metrics` give it.
pub(crate) struct View {
    pub(crate) health: &'static str,
    pub(crate) failures: u64,
    pub(crate) failing_since: Option<u64>,
    pub(crate) last_error_at: Option<u64>,
    pub(crate) last_ok_at: Option<u64>,
    /// The supervision's text, else the oldest trouble, else the last event's
    /// error when that event failed.
    pub(crate) last_error: Option<String>,
}

pub(crate) fn view(name: &str, status: &str, supervision: &Supervision) -> View {
    with(name, |unit| {
        let oldest = unit.troubles.iter().min_by_key(|t| t.since).map(|t| t.text.as_str());
        let failed = (unit.failures > 0).then_some(unit.last_error.as_deref()).flatten();
        View {
            health: word(status, !unit.troubles.is_empty(), unit.failures > 0),
            failures: unit.failures,
            failing_since: unit.failing_since,
            last_error_at: unit.last_error_at,
            last_ok_at: unit.last_ok_at,
            last_error: supervision.text().or(oldest).or(failed).map(str::to_string),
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
    fn the_word_of_a_unit() {
        for (status, troubled, failed, said) in [
            ("running", false, false, "ok"),
            ("running (sink)", false, true, "failing"),
            ("running (source:mqtt)", true, false, "failing"),
            ("serving (api)", false, false, "ok"),
            ("starting", false, false, "ok"),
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
        let seen = || view(name, "running", &Supervision::default());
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
        assert_eq!((v.health, v.failures, v.failing_since, v.last_error.as_deref()), ("failing", 0, None, Some("not written")));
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
        assert_eq!(view(name, "failed", &said).last_error.as_deref(), Some("refused at load"));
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
