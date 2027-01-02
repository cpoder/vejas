//! http-poll: GETs a URL every INTERVAL_SECS and publishes the body.

use crate::connectors::manifest::Rule;
use vejas_connector::settings::{needed, setting, Kind, Setting};

use crate::connectors::http_client::{answered_json, host_of, http_get, poll_agent, poll_starts, probe_agent, url_shown, ANSWER_MAX, enveloped};
use crate::connectors::trust;
use crate::connectors::schedule::{self, publish_page, First, Missed, Schedule, Through};
use crate::connectors::{Ctx, Driver, humanize};

pub(super) struct HttpPoll;
static HTTP_POLL: &[Setting] = &[
    trust::CA,
    trust::CLIENT_CERT,
    trust::CLIENT_KEY,
    needed("URL", "what it GETs"),
    needed("SUBJECT", "where it publishes the body"),
    schedule::interval("the seconds between two turns (60 when unset); not with CRON"),
    schedule::CRON,
    schedule::TIMEZONE,
    setting("HEADERS", Kind::Fields, "the headers of the request"),
    setting(
        "ENVELOPE",
        Kind::Switch { default: false },
        "publish {endpoint, fetched_at, body} and not the body alone: the language has no clock",
    ),
];

pub(super) const RULES: &[Rule] = &[Rule {
    reads: &["URL", "CA", "CLIENT_CERT", "CLIENT_KEY"],
    of: |config| trust::refused_of(config, &[&config.need("URL")?]),
}];

impl Driver for HttpPoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "GETs a URL every INTERVAL_SECS, or at the times of CRON, and publishes the JSON body. The schedule is kept on the bus; a redirect is not followed; an answer that is not JSON or is too large is a failure of that turn."
    }
    fn settings(&self) -> &'static [Setting] {
        HTTP_POLL
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let url = ctx.config.need("URL")?;
        trust::refused_of(&ctx.config, &[&url])?;
        let agent = probe_agent(&ctx.config)?;
        match http_get(&agent, &url, &ctx.config.fields("HEADERS"), ANSWER_MAX) {
            Ok(body) => Ok(format!("GET OK ({} bytes)", body.len())),
            Err(e) => Err(humanize(&e)),
        }
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let url = ctx.config.need("URL")?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let beat = schedule::beat(ctx, 60, Missed::Once)?;
        let headers = ctx.config.fields("HEADERS");
        let envelope = ctx.config.switch("ENVELOPE");
        trust::refused_of(&ctx.config, &[&url])?;
        poll_starts(&ctx.config)?;
        let js = ctx.jetstream()?;
        let bound = ANSWER_MAX.max(js.max_payload() as u64);
        // the host only: a credential may ride in the URL's query or path
        let endpoint = url_shown(&url);
        let words = beat.words();
        let mut schedule = Schedule::open(ctx, &js, beat, First::AtOnce);
        eprintln!("[{}] polling {} {words} -> {subject}{}", ctx.name, host_of(&url), schedule.ahead());
        while let Some(due) = schedule.wait() {
            let mut stored = false;
            let answer = poll_agent(&ctx.config).and_then(|agent| http_get(&agent, &url, &headers, bound));
            match answer.as_ref().map_err(String::clone).and_then(|raw| answered_json(&url, raw)) {
                Ok((raw, _)) => {
                    // ENVELOPE=true: {endpoint, fetched_at, body} (stateless
                    // flow gets collected_at); else the raw body (compat)
                    let page;
                    let bytes = if envelope {
                        page = enveloped(&endpoint, raw);
                        &page[..]
                    } else {
                        raw
                    };
                    match publish_page(ctx, &js, &subject, "poll", bytes) {
                        Through::Stored(_) => stored = true,
                        Through::Refused(_) => {}
                        Through::Stopped(_) => break,
                    }
                }
                Err(e) => {
                    eprintln!("[{}] poll: {e}", ctx.name);
                    ctx.failed(&subject, e);
                }
            }
            // a stored page ends its turn, however long the bus made it wait:
            // taken again, it would be published a second time
            if stored {
                schedule.done(due);
            } else {
                schedule.polled(due, None);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus;
    use crate::connectors::drivers::file_poll::tests::{ctx, Hops, Server};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};
    use vejas_connector::offsets::open_offset_store;

    /// An API with one page, which takes a second, and how often it was asked for.
    fn one_page() -> (String, Arc<AtomicU32>) {
        use std::io::{BufRead as _, BufReader, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/page", listener.local_addr().unwrap());
        let asked = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&asked);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Ok(read) = stream.try_clone() else { return };
                let mut reader = BufReader::new(read);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 && !line.ends_with("\r\n\r\n") {}
                count.fetch_add(1, Ordering::SeqCst);
                thread::sleep(Duration::from_secs(1));
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n{\"n\":1}");
            }
        });
        (url, asked)
    }

    fn until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            thread::sleep(Duration::from_millis(50));
        }
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_page_that_waited_for_the_bus_ends_its_turn() {
        let server = Server::start();
        let (url, asked) = one_page();
        let given = json!({"URL": url, "SUBJECT": "in", "CRON": "0 0 1 1 *", "TIMEZONE": "UTC"});
        let table = crate::connectors::driver_for("http-poll").unwrap().settings();
        let config = vejas_connector::settings::read("http-poll", table, given.as_object().unwrap().clone(), &Default::default()).unwrap();
        let mut ctx = ctx(&server.url, config, Arc::new(Hops::default()));
        // the runtime's host, which counts the tries that the bus refuses
        ctx.host = crate::connectors::host::host();
        let js = ctx.jetstream().unwrap();
        // a record of long ago: a turn is due at once
        let beat = schedule::beat(&ctx, 60, Missed::Once).unwrap();
        Schedule::open(&ctx, &js, beat, First::AtOnce).done(1_000);
        let record = || {
            let key = format!("schedule.{}", crate::connectors::drivers::key_token("connector:files"));
            let kept = open_offset_store(&js).unwrap().get(&key);
            kept.ok().flatten().and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        };
        until("the record", || record().is_some_and(|record| record["due"] == 1_000));
        let running = Arc::clone(&ctx.running);
        let unit = thread::spawn(move || HttpPoll.run(&ctx));
        until("the GET", || asked.load(Ordering::SeqCst) == 1);
        // the bus has no place for the page, then has one
        server.js.delete_stream("VEJAS").unwrap();
        thread::sleep(Duration::from_millis(2_500));
        server.js.add_stream(&bus::StreamConfig::bus("VEJAS", "vx")).unwrap();
        until("the page", || server.js.stream_state("VEJAS").is_ok_and(|state| state.messages == 1));
        until("the record at the turn of the page", || record().is_some_and(|record| record["due"] != 1_000));
        running.store(false, Ordering::SeqCst);
        unit.join().unwrap().unwrap();
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        assert_eq!(server.js.stream_state("VEJAS").unwrap().messages, 1);
    }
}
