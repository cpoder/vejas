// Connector SDK (ADR-0007).
//
// A connector is a native Rust **driver** + a declarative **instance manifest**
// (`connectors/<name>.vjs`: `driver "http-in"` plus UPPERCASE literal config).
// Drivers are compiled in; instances are data — hot-addable, editable in the
// panel like any other business surface. Two families:
//
//   Source  — pushes onto the bus. Trigger kinds: webhook, poll, interval,
//             (queue/stream = future drivers). Publishes vx.<...>.
//   Sink    — consumes from the bus (durable pull consumer) and does a side
//             effect. Ack after success, else nak (redelivery = retry).
//
// The subject convention (SUBJECTS.md) remains the whole interface, so an
// external connector in any language is still a first-class citizen over the
// bus. These native drivers are the batteries included.
//
// A driver is written against the connector crate, vejas-connector (ADR-0038):
// its Config, its Ctx, the Driver trait, the bus, and the services every driver
// shares (publishing a source's input as the first hop of its trace, the sink
// loop, offsets, the dead-letter queue). This module holds what the runtime
// adds: the host that records each hop a driver reports, the services that
// only in-process drivers use (the HTTP client, child processes, the thread
// pool), two runtime services that lived here (audit, snapshots), and the
// bundled drivers in connectors/drivers/, one module per protocol.

pub mod answer;
mod audit;
mod body;
mod calendar;
pub(crate) mod drivers;
mod folder;
mod host;
mod http_client;
#[cfg(test)]
pub(crate) use http_client::tests::served;
pub(crate) mod kept;
pub(crate) mod manifest;
pub(crate) mod trust;
mod place;
pub(crate) mod places;
mod process;
mod records;
#[cfg(test)]
mod records_tests;
mod schedule;
mod sftp;
pub(crate) mod silent;
mod slot;
mod snapshots;

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;
pub use vejas_connector::{Config, Ctx, Driver};

// What the rest of the runtime uses.
pub use audit::{audit_recent, to_audit, to_audit_as};
pub(crate) use audit::masked;
pub use drivers::{catalog, driver_for, kafka_check_instance};
pub(crate) use drivers::{parts_of_sql, HttpOutHeaders};
pub use host::host;
pub use http_client::{http_request, SINK_TIMEOUT_MS};
pub(crate) use http_client::{asking_gzip, authorized, decoded, host_of, url_authorization};
pub(crate) use process::RUNTIME_CREDENTIALS;
pub(crate) use sftp::{answer_ssh, OURS};
pub use process::{output_within, started_with_open_files, stop_commands, with_started_limits, without_runtime_credentials};
pub use slot::Slot;
pub use snapshots::{
    furthest_seq, last_unread, open_state_store, snapshot_get, snapshot_heads, snapshot_object, snapshot_prune, snapshot_put, Head,
    Position, Snapshot,
};
pub use vejas_connector::clock::iso8601_utc;
pub use vejas_connector::dlq::{dlq_unit_token, emit_to_dlq, emit_to_dlq_once, ensure_dlq_stream, to_dlq_once, Died};
pub use vejas_connector::pull::{ack_wait, fetch_round, hydrate_recent_with, read_each, subject_matches};
pub use vejas_connector::trace_preview;

/// Make the stream the runtime makes at its start, if the bus has not seen
/// it: what publishes outside a unit that subscribes would else meet no
/// stream. A runtime that only answers HTTP runs no unit on the bus that
/// makes it, and a source may be the only unit there is. One deleted since is
/// made again once the bus has read the streams again. A stream that cannot
/// be made, or streams that cannot be listed, are tried again at that pace,
/// not at every call.
pub(crate) fn ensure_stream(nc: &vejas_connector::bus::Bus, root: &str) {
    static TRIED: Tried = Tried::new(None);
    ensure_stream_tried(nc, root, &TRIED);
}

/// When the stream was last tried.
type Tried = std::sync::Mutex<Option<std::time::Instant>>;

fn ensure_stream_tried(nc: &vejas_connector::bus::Bus, root: &str, tried: &Tried) {
    use vejas_connector::bus;
    let name = &vejas_connector::names::here().stream;
    if nc.has_stream(name) {
        return;
    }
    let mut tried = tried.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if tried.is_some_and(|at| at.elapsed() < bus::STREAMS_SEEN_FOR) {
        return;
    }
    // The first try is waited for by those that come meanwhile: the stream is
    // there for them too. A later one is not, as it may take the whole time
    // given to a request.
    let _first = tried.replace(std::time::Instant::now()).is_none().then_some(tried);
    let _ = nc.jetstream().add_stream(&bus::StreamConfig::bus(name, root));
}

/// Plain-words prefix for the errors an admin actually meets.
pub fn humanize(e: &str) -> String {
    if e.contains("HTTP 401") || e.contains("HTTP 403") {
        format!("authentication refused (invalid or expired secret?) — {e}")
    } else if e.contains("not set") || e.contains("not found (set env") || (e.contains("secret") && e.contains("not found")) {
        format!("missing secret — {e}")
    } else if e.starts_with("http:") || e.contains("Connection refused") || e.contains("Could not resolve") || e.contains("timed out") {
        format!("unreachable (network, URL, proxy?) — {e}")
    } else {
        e.to_string()
    }
}

/// `answer`, with the next five turns of the calendar that `src`, the file of a
/// unit, writes out in `CRON` and `TIMEZONE`.
pub(crate) fn say_turns(answer: &mut Value, src: &str) {
    let Ok(prog) = crate::vjs::parse(src) else { return };
    if prog.driver.is_none() {
        return;
    }
    let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).and_then(|e| e.value.as_str());
    let Some((cron, zone)) = literal("CRON").zip(literal("TIMEZONE")) else { return };
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    answer["next_turns"] = serde_json::json!(schedule::next_five(cron, zone, now));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The first requests of a runtime can come together, on a bus that has no
    /// stream yet: each finds it made.
    #[test]
    #[ignore]
    fn those_that_come_as_the_stream_is_first_made_wait_for_it() {
        use vejas_connector::bus;
        let server = crate::flows::hold::tests::Server::start();
        let name = &vejas_connector::names::here().stream;
        for _ in 0..20 {
            let nc = bus::connect_own(&format!("nats://{}", server.at)).unwrap();
            nc.read_streams();
            assert!(!nc.has_stream(name));
            let (tried, together) = (Tried::new(None), std::sync::Barrier::new(8));
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        together.wait();
                        // the server's own stream takes `vx`
                        ensure_stream_tried(&nc, "first", &tried);
                        assert!(nc.has_stream(name));
                    });
                }
            });
            nc.request(&format!("$JS.API.STREAM.DELETE.{name}"), "", std::time::Duration::from_secs(5)).unwrap();
        }
    }
}
