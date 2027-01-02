//! What a connector that is a program of its own needs to run on this crate's
//! loop (ADR-0038): a [`Ctx`] made from what it knows, and a [`Host`] that
//! writes on the log what the runtime would show. Its program sets
//! [`crate::RUNNING`] to false when it is asked to stop. With them, what a
//! source stores of a message that does not fit on the bus with what it
//! carries ([`store_fitted`]), and the passwords a bridge's log must not show
//! ([`secrets_of`]).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::hold::Held;
use crate::hop::{HopEvent, Host};
use crate::{bus, names, Config, Ctx, Envelope};

impl Ctx {
    /// The context of the unit `name` as a program of its own: the bus at
    /// `nats_url`, the names of the deployment, no manifest, and what it has
    /// to show on its log.
    pub fn bridge(name: String, nats_url: String) -> Ctx {
        Ctx {
            place: name.clone(),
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
            load: crate::durable::Load::now(),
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

/// The bus, as a source stores on it: what fits, and a publish that waits for
/// the stream. A trait, so that a source's loop can be tested without a server.
pub trait Stores {
    fn max_payload(&self) -> usize;
    fn fits(&self, len: usize, envelope: &Envelope) -> bool;
    fn store(&self, subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal>;
}

impl Stores for bus::JetStream {
    fn max_payload(&self) -> usize {
        bus::JetStream::max_payload(self)
    }
    fn fits(&self, len: usize, envelope: &Envelope) -> bool {
        bus::JetStream::fits(self, len, envelope)
    }
    fn store(&self, subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
        self.publish_carrying(subject, body, envelope)
    }
}

/// What of a message's envelope did not go to the bus with its body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gave {
    /// The headers did not fit.
    Headers,
    /// The time or the id did not fit either.
    AllButBody,
}

impl Gave {
    /// What a source says of it, once, of the messages from `from`.
    pub fn line(self, from: &str) -> String {
        match self {
            Gave::Headers => format!(
                "a message from {from} did not fit on the bus with its headers: its body went without them, here and on such messages from now on"
            ),
            Gave::AllButBody => format!(
                "a message from {from} did not fit on the bus with what it carries: its body went alone, without headers, time or id, here and on such messages from now on"
            ),
        }
    }
}

/// Store a message on the bus with what it carries, or with what of it fits:
/// the headers give way first, then the time and the id, as http-in's do. A
/// stream that refuses it for good with any of them is asked once more for the
/// body alone. With what the stream stored, what gave way. A body that does not
/// fit alone is refused for good.
pub fn store_fitted<B: Stores + ?Sized>(
    bus: &B,
    subject: &str,
    body: &[u8],
    carried: &Envelope,
) -> Result<(bus::Stored, Option<Gave>), bus::Refusal> {
    let len = body.len();
    if !bus.fits(len, &Envelope::default()) {
        let error = format!("it is {len} bytes, and the bus takes {} at most", bus.max_payload());
        return Err(bus::Refusal { error, lasting: true });
    }
    let (envelope, gave) = fitted(bus, len, carried);
    let (stored, gave) = match bus.store(subject, body, &envelope) {
        // a stream's own size limit, which the server's says nothing of
        Err(refused) if refused.lasting && !envelope.is_empty() => {
            (bus.store(subject, body, &Envelope::default()), Some(Gave::AllButBody))
        }
        stored => (stored, gave),
    };
    stored.map(|stored| (stored, gave))
}

/// What of `carried` fits on the bus beside a body of `len` bytes, which fits
/// alone: all of it, or all but the headers and the marker that says they are
/// the source's own, or nothing. With it, what gave way.
fn fitted<B: Stores + ?Sized>(bus: &B, len: usize, carried: &Envelope) -> (Envelope, Option<Gave>) {
    if bus.fits(len, carried) {
        return (carried.clone(), None);
    }
    let without = Envelope { headers: Vec::new(), implicit: false, ..carried.clone() };
    if !carried.headers.is_empty() && bus.fits(len, &without) {
        return (without, Some(Gave::Headers));
    }
    (Envelope::default(), Some(Gave::AllButBody))
}

/// An id for a message in hand that has none, which every try of it carries,
/// so that the stream stores it once: `of`, the nanosecond at which this
/// process drew its first, and a count. No other delivery of any process has
/// it.
pub fn drawn_id(of: &str) -> String {
    static START: OnceLock<u128> = OnceLock::new();
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let start = START.get_or_init(|| SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_nanos()));
    // a header takes no line break
    let of = of.replace(['\r', '\n'], " ");
    format!("{of}:{start}-{}", COUNT.fetch_add(1, Ordering::Relaxed))
}

/// [`store_fitted`], and with the id `drawn` for this message by its source. A
/// drawn id takes the place of nothing that the source's message carries: where
/// the bus or the stream has no room for it, the message goes without.
pub fn store_drawn<B: Stores + ?Sized>(
    bus: &B,
    subject: &str,
    body: &[u8],
    carried: &Envelope,
    drawn: Option<&str>,
) -> Result<(bus::Stored, Option<Gave>), bus::Refusal> {
    let len = body.len();
    if let Some(id) = drawn {
        let (mut envelope, gave) = fitted(bus, len, carried);
        envelope.id = Some(id.to_string());
        if bus.fits(len, &envelope) {
            match bus.store(subject, body, &envelope) {
                Err(refused) if refused.lasting => {}
                stored => return stored.map(|stored| (stored, gave)),
            }
        }
    }
    store_fitted(bus, subject, body, carried)
}

/// The passwords of `urls`, as written and decoded. `bus`, for `NATS_URL`: a
/// list of URLs set apart by commas, where a user without a password is a
/// token. Longest first, so that none is left in part.
pub fn secrets_of(urls: &[(&str, bool)]) -> Vec<String> {
    let mut secrets = Vec::new();
    for (list, bus) in urls {
        for url in list.split(|c| *bus && c == ',') {
            let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
            let Some((userinfo, _)) = rest.rsplit_once('@') else { continue };
            let written = match userinfo.split_once(':') {
                Some((_, password)) => password,
                None if *bus => userinfo,
                None => continue,
            };
            let decoded = percent_encoding::percent_decode_str(written).decode_utf8_lossy();
            secrets.extend([written.to_string(), decoded.into_owned()]);
        }
    }
    secrets.retain(|secret| !secret.is_empty());
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    secrets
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

    /// A bus that takes `limit` bytes, headers and id included, and a stream
    /// that takes `stream` of them.
    struct Limits {
        limit: usize,
        stream: usize,
        stored: std::cell::RefCell<Vec<Envelope>>,
    }
    fn taken(len: usize, envelope: &Envelope) -> usize {
        let headers: usize = envelope.headers.iter().map(|(name, value)| name.len() + value.len()).sum();
        len + headers + envelope.id.as_ref().map_or(0, String::len)
    }
    impl Stores for Limits {
        fn max_payload(&self) -> usize {
            self.limit
        }
        fn fits(&self, len: usize, envelope: &Envelope) -> bool {
            taken(len, envelope) <= self.limit
        }
        fn store(&self, _subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
            if taken(body.len(), envelope) > self.stream {
                return Err(bus::Refusal { error: "too large".into(), lasting: true });
            }
            self.stored.borrow_mut().push(envelope.clone());
            Ok(bus::Stored { sequence: 1, duplicate: false })
        }
    }

    #[test]
    fn a_drawn_id_takes_the_place_of_nothing_that_the_message_carries() {
        let carried = Envelope { headers: vec![("h".into(), "v".repeat(9))], ..Envelope::default() };
        let stored = |limit, stream| {
            let bus = Limits { limit, stream, stored: Default::default() };
            let (_, gave) = store_drawn(&bus, "s", &[0; 50], &carried, Some("drawn")).unwrap();
            let kept = bus.stored.take().pop().unwrap();
            (kept.headers.len(), kept.id, gave)
        };
        // room for all, then none for the id beside the headers: on the bus,
        // and by the stream's own limit
        assert_eq!(stored(100, 100), (1, Some("drawn".to_string()), None));
        assert_eq!(stored(62, 100), (1, None, None));
        assert_eq!(stored(100, 62), (1, None, None));
        // no room for the headers: the id goes with what is left
        assert_eq!(stored(58, 100), (0, Some("drawn".to_string()), Some(Gave::Headers)));
    }

    #[test]
    fn every_password_of_both_urls_is_masked() {
        let secrets = secrets_of(&[("amqp://u:a%40b@broker", false), ("nats://t0ken@a:4222,nats://u:pw2@b", true)]);
        let shown = |line: &str| secrets.iter().fold(line.to_string(), |line, s| line.replace(s.as_str(), "***"));
        assert_eq!(shown("a%40b a@b t0ken pw2 broker"), "*** *** *** *** broker");
        assert_eq!(secrets_of(&[("amqp://user@broker", false), ("127.0.0.1:4222", true)]), Vec::<String>::new());
        assert_eq!(secrets_of(&[("amqp://u:a,b@broker", false)]), ["a,b"]);
    }
}
