//! What a connector that is a program of its own needs to run on this crate's
//! loop (ADR-0038): a [`Ctx`] made from what it knows, and a [`Host`] that
//! writes on the log what the runtime would show. Its program sets
//! [`crate::RUNNING`] to false when it is asked to stop.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError};

use crate::hold::Held;
use crate::hop::{HopEvent, Host};
use crate::{names, Config, Ctx};

impl Ctx {
    /// The context of the unit `name` as a program of its own: the bus at
    /// `nats_url`, the names of the deployment, no manifest, and what it has
    /// to show on its log.
    pub fn bridge(name: String, nats_url: String) -> Ctx {
        Ctx {
            name,
            nats_url,
            stream: names::here().stream.clone(),
            subj_root: names::here().root.clone(),
            config: Config::default(),
            running: Arc::new(AtomicBool::new(true)),
            host: Arc::new(OnTheLog::default()),
            acts: Arc::default(),
            health: None,
            durable_as: None,
        }
    }
}

/// The host of a bridge: each problem once, until it changes or is over, and
/// nothing for what worked.
#[derive(Default)]
struct OnTheLog {
    /// What was last said, by unit and by what it is about.
    said: Mutex<BTreeMap<(String, String), String>>,
}

impl OnTheLog {
    /// The line to write now that the problem of `unit` about `key` is `why`,
    /// or is over (None): none when it was said already.
    fn change(&self, unit: &str, key: &str, why: Option<String>) -> Option<String> {
        let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        let at = (unit.to_string(), key.to_string());
        match why {
            Some(why) if said.get(&at) == Some(&why) => None,
            Some(why) => {
                let line = format!("[{unit}] {why}");
                said.insert(at, why);
                Some(line)
            }
            None => said.remove(&at).map(|former| format!("[{unit}] over now: {former}")),
        }
    }

    fn say(&self, unit: &str, key: &str, why: Option<String>) {
        if let Some(line) = self.change(unit, key, why) {
            eprintln!("{line}");
        }
    }
}

impl Host for OnTheLog {
    fn observing(&self) -> bool {
        false
    }

    fn hop(&self, hop: HopEvent<'_>) {
        let why = hop.error.map(|error| format!("{}: {error}", hop.subject));
        match why {
            Some(why) => self.say(hop.unit, &format!("hop {}", hop.subject), Some(why)),
            // nothing is said of what worked, and what failed before may be said again
            None => {
                let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
                said.remove(&(hop.unit.to_string(), format!("hop {}", hop.subject)));
            }
        }
    }

    fn hold(&self, unit: &str, held: &Held) {
        let on = &held.on.subject;
        let why = (!held.over).then(|| format!("holds its message on {on}: {}", held.last_error));
        self.say(unit, "hold", why);
    }

    fn waits(&self, unit: &str, why: Option<&str>) {
        self.say(unit, "waits", why.map(str::to_string));
    }

    fn trouble(&self, unit: &str, key: &str, why: Option<&str>) {
        self.say(unit, &format!("trouble {key}"), why.map(str::to_string));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_problem_is_said_once_until_it_changes_or_is_over() {
        let log = OnTheLog::default();
        let say = |why: Option<&str>| log.change("connector:a", "waits", why.map(str::to_string));
        assert_eq!(say(None), None);
        assert_eq!(say(Some("no bus")).as_deref(), Some("[connector:a] no bus"));
        assert_eq!(say(Some("no bus")), None);
        assert_eq!(say(Some("still none")).as_deref(), Some("[connector:a] still none"));
        assert_eq!(say(None).as_deref(), Some("[connector:a] over now: still none"));
        assert_eq!(say(Some("no bus")).as_deref(), Some("[connector:a] no bus"));
    }

    #[test]
    fn a_hop_that_worked_is_not_said_and_lets_the_next_failure_be_said() {
        let log = OnTheLog::default();
        let hop = |error: Option<&str>| {
            log.hop(HopEvent { unit: "u", subject: "s", error: error.map(str::to_string), ..HopEvent::default() });
            log.said.lock().unwrap().len()
        };
        assert_eq!(hop(None), 0);
        assert_eq!(hop(Some("refused")), 1);
        assert_eq!(hop(None), 0);
    }

    #[test]
    fn a_bridges_context_has_the_deployments_names_and_runs() {
        let ctx = Ctx::bridge("connector:out".into(), "nats://127.0.0.1:1".into());
        assert_eq!(ctx.stream, names::here().stream);
        assert!(ctx.alive() && ctx.config.0.is_empty());
        assert_eq!(ctx.durable(), "connector_out");
        assert_eq!(Ctx { durable_as: Some("vejas_amqp".into()), ..ctx }.durable(), "vejas_amqp");
    }
}
