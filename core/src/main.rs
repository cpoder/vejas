// Vejas runtime — all Rust, no Python.
//
// Executes VejasScript flows natively, runs the bundled connectors as threads,
// and serves the panel. Layout (hot-addable packages):
//
//   flows/*.vjs                  the "default" package
//   services/*.vjs               composable services (invoke name(...))
//   packages/<pkg>/flows|services
//   packages/<pkg>/package.vjs   literal manifest: ENABLED, EXPORTS = [...]
//
// A flow is a NATS pull-consumer thread + the in-process interpreter. The
// bundled connectors (http-in, slack-out) are Rust threads. External
// connectors in any language remain possible over the bus (docs/SUBJECTS.md).
//
// HTTP surface (one request = one thread; /flows/new can take minutes):
//   GET  /            panel        GET /healthz  GET /readyz  GET /topology
//   GET  /metrics     Prometheus exposition (OTLP traces: OTEL_EXPORTER_OTLP_ENDPOINT)
//   GET  /graph       pipeline     GET /surface        business surface
//   GET  /events?flow=             last processed events (in-memory ring)
//   GET  /preview?file=            fixture -> sample run
//   GET  /file?path=               read a script        POST /file/set
//   GET  /fixture?file=            read a fixture       POST /fixture/set
//   POST /surface/set              rewrite one literal in place
//   POST /flows/new                agent CLI writes a VejasScript flow
//   POST /reload                   rescan; restart changed files (mtime)

// A line of the log goes through the masks (`vejas_connector::said`): this
// takes the place of the standard macro in every module below, which stays
// written as it is.
macro_rules! eprintln {
    ($($line:tt)*) => { vejas_connector::said::line(format_args!($($line)*)) };
}

mod budget;
mod cluster;
mod configured;
mod machines;
mod command_line;
mod connectors;
mod control;
mod memory;
mod metrics;
mod mqtt;
mod owed;
mod proposals;
mod public;
mod ready;
mod refusals;
mod pages;
mod dlq_gauge;
mod room;
mod record;
mod review;
mod secrets;
mod signature;
mod tls;
mod versions;
mod vjs;
mod waiting;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs, thread};

use serde_json::{json, Value};

// The bus, the trace context and what a unit shares with every connector
// come from the connector crate (ADR-0038).
use vejas_connector::{bus, lease, trace, MAX_DELIVERIES, RUNNING};
use secrets::header_carries_credential;

mod units;
mod events;
mod travel;
mod canary;
mod files;
mod decide;
mod access;
mod jwt;
mod members;
mod tokens;
mod panel;
mod flows;
mod health;
mod hearing;
mod guard;
mod detects;
mod tool_reach;
mod tool_run;
mod topology;
mod provision;
mod letters;
mod traces;
mod api;
mod action;
mod mcp;
mod http;
mod rollback;
mod workspace;
use units::*;
use events::*;
use travel::*;
use canary::*;
use files::*;
use decide::*;
use access::*;
use panel::*;
use flows::*;
use guard::*;
use hearing::*;
use detects::*;
use topology::*;
use provision::*;
use letters::*;
use owed::*;
use dlq_gauge::*;
use waiting::*;
use traces::*;
use api::*;
use mcp::*;
use http::*;

// The faults are for debug builds: a build without debug assertions that
// asks for them stops here, whatever builds it.
#[cfg(all(feature = "test-faults", not(debug_assertions)))]
compile_error!("the test-faults feature is for debug builds: no release build may hold its faults");

/// Faults a test makes, with the `test-faults` feature, which no release
/// build and no image enables: `e2e/detect-poison.sh` and
/// `e2e/flow-poison.sh` run on a build of its own, in a CI job of its own.
/// Each one does, where the test says, what a unit can meet: a detect unit's
/// engine panics, or a flow's run, its store refuses a snapshot, its dead
/// letter queue refuses a letter, a batch ends early.
#[cfg(feature = "test-faults")]
mod faults;

/// Raise the soft limit on open files to the hard one, and say both. Each
/// connection the panel and API server serves takes two descriptors, so its
/// 512 connections alone reach 1024, the soft limit a service or a container
/// often gets. The commands the runtime starts get the limit it started with
/// (`connectors::with_started_limits`).
#[cfg(target_os = "linux")]
fn raise_open_files() {
    use nix::sys::resource::{getrlimit, setrlimit, Resource};
    match getrlimit(Resource::RLIMIT_NOFILE) {
        Err(e) => eprintln!("[vejas] open files: the limits could not be read: {e}"),
        Ok((soft, hard)) if soft >= hard => {
            eprintln!("[vejas] open files: soft limit {soft}, hard limit {hard}")
        }
        Ok((soft, hard)) => match setrlimit(Resource::RLIMIT_NOFILE, hard, hard) {
            Ok(()) => {
                connectors::started_with_open_files(soft, hard);
                eprintln!("[vejas] open files: soft limit {soft} raised to the hard limit {hard}")
            }
            Err(e) => eprintln!(
                "[vejas] open files: soft limit {soft}, hard limit {hard}: the soft limit could not be raised: {e}"
            ),
        },
    }
}

/// Make the runtime not dumpable (Linux). A process of the runtime's user
/// reads its environment, and with it its credentials, from
/// `/proc/<pid>/environ`: a connector's command could, from its parent's.
/// Not dumpable, the runtime's `/proc/<pid>` files that show its memory are
/// root's, no process of its user attaches to it with ptrace or perf, and a
/// crash leaves no core, which would hold the credentials too. A command it
/// starts is dumpable again, as `execve` makes it.
#[cfg(target_os = "linux")]
fn not_dumpable() {
    // SAFETY: PR_SET_DUMPABLE takes integers and no pointer, and sets a flag of
    // this process alone
    if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0 as libc::c_ulong, 0 as libc::c_ulong, 0 as libc::c_ulong, 0 as libc::c_ulong) } != 0 {
        eprintln!("[vejas] the runtime could not make itself not dumpable: {}", std::io::Error::last_os_error());
    }
}

/// A line of the log, masked as the trace record masks an error. The unit a
/// line begins with is a name and not a key: what follows `flow:auth: ` is
/// read as the error it is, the same text its letter and `/topology` show.
fn log_line(line: &str) -> String {
    let shown = record::shown();
    let unit = line.strip_prefix("[vejas] ").and_then(|rest| rest.split_once(": ")).filter(|(name, _)| {
        !name.contains(char::is_whitespace) && vejas_connector::said::UNIT_KINDS.iter().any(|kind| name.starts_with(kind))
    });
    match unit {
        Some((name, said)) => format!("[vejas] {}: {}", shown.name(name), shown.error(said)),
        None => shown.error(line),
    }
}

/// Wait, `most` at the longest, for the watch to have the versions' bucket.
/// With no bus there is none to wait for.
fn versions_read(most: Duration) {
    let url = vejas_connector::bus_url!();
    let until = Instant::now() + most;
    while bus::connect(&url).is_ok() && !versions::is_filled() && Instant::now() < until {
        thread::sleep(Duration::from_millis(5));
    }
}

fn main() {
    // `ssh` starts this program to ask it for a password: a line, and nothing
    // else of the runtime
    if let Some(status) = connectors::answer_ssh(&mut std::io::stdout()) {
        std::process::exit(status);
    }
    std::sync::LazyLock::force(&STARTED);
    std::sync::LazyLock::force(&connectors::OURS);
    // before the first line: the log is masked as the trace record is
    vejas_connector::said::mask_with(log_line);
    // and a dead letter keeps where its payload held a secret
    vejas_connector::dlq::places_with(|text| record::shown().places(text));
    let arguments: Vec<std::ffi::OsString> = env::args_os().skip(1).collect();
    // The runtime's log may be written as JSON, its first line included. A
    // command is read by a person: its lines stay text.
    if arguments.is_empty() {
        match vejas_connector::said::asks_json(env::var_os("VEJAS_LOG_FORMAT").as_deref()) {
            Ok(true) => vejas_connector::said::as_json(),
            Ok(false) => {}
            Err(why) => {
                eprintln!("[vejas] {why}");
                std::process::exit(1);
            }
        }
    }
    // read before anything else writes a line: a line written by the masks'
    // own first reading of it would be withheld
    public::on();
    // the runtime's own credentials are masked from the first line on
    secrets::hold_runtime_credentials();
    // before anything starts: no child yet, and no credential read
    #[cfg(target_os = "linux")]
    not_dumpable();
    // With arguments this process is the one command they name, and ends with it.
    match command_line::parse(&arguments) {
        Ok(None) => {}
        Ok(Some(command)) => std::process::exit(command.run()),
        Err(why) => {
            eprint!("{why}\n\n{}", command_line::usage_after(&arguments));
            std::process::exit(2);
        }
    }
    // a panic of the runtime is a line of its log, masked as the others are
    vejas_connector::said::report_panics();

    if let Err(why) = vejas_connector::names::here().check() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }

    let root = vejas_root();
    let addr = env::var("VEJAS_HTTP_ADDR").unwrap_or_else(|_| DEFAULT_HTTP_ADDR.into());
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));

    // A yes-or-no setting takes 1, true, 0 or false. Any other value used to
    // read as no without a word: `VEJAS_REQUIRE_APPROVAL=yes` started a runtime
    // with no governance, and `VEJAS_CLUSTER=TRUE` one instance that ran its
    // files while its peers ran promoted versions.
    for name in ["VEJAS_REQUIRE_APPROVAL", "VEJAS_CLUSTER"] {
        if let Err(why) = vejas_connector::lease::flag(name) {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }

    // a token that is set protects: one that holds nothing would be read as unset
    for (name, what) in [("VEJAS_TOKEN", "write"), ("VEJAS_READ_TOKEN", "read")] {
        if env::var_os(name).is_some_and(|t| t.to_str().map_or(true, |t| t.trim().is_empty())) {
            eprintln!(
                "[vejas] {name} is set and holds nothing, which would leave every {what} open: \
                 give it a value, or leave it out"
            );
            std::process::exit(1);
        }
    }
    if let Some(why) = wrong_address(&addr) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    let hosts = env::var_os("VEJAS_HOSTS").unwrap_or_default();
    match pages::hosts_of(&hosts.to_string_lossy()) {
        Ok(hosts) => pages::listens(&addr, hosts),
        Err(why) => {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }

    // Governed-change mode (ADR-0024): refuse to boot without both credentials, or
    // with one value for both. A governance mode whose approve door shares
    // VEJAS_TOKEN is a governance mode in name only (whoever deploys could also
    // approve), and one without VEJAS_TOKEN leaves the business API open to
    // anyone, the agent included.
    if require_approval() {
        if let Some(why) = governed_start_refusal(write_token().as_deref(), approval_token().as_deref()) {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }
    // The agent's own credential (ADR-0045 point 7), in every mode: when set, it
    // differs from the two others, and its rate is a number.
    if let Some(why) = agent_token_refusal(
        agent_token().as_deref(),
        write_token().as_deref(),
        approval_token().as_deref(),
    ) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // The reads' own credential (ADR-0048).
    if let Some(why) = read_token_refusal(
        read_token().as_deref(),
        write_token().as_deref(),
        approval_token().as_deref(),
        agent_token().as_deref(),
        public::on(),
    ) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // The clients of the API flows (ADR-0049).
    if let Err(why) = api_clients_start(public::on()) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = agent_rate_set() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = agent_inflight_set(http_max_inflight()) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = canaries_at_once_set() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // the proposal queue's bounds (ADR-0045 point 8): a bucket that could not
    // keep room for the decisions on what it admits is refused here
    if let Err(why) = proposals::Bounds::from(|name| env::var(name).ok()) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = stop_wait_set() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // kafka-in's instance settings (ADR-0044): a decode budget that is no
    // power of two takes close to three times itself
    if let Err(e) = connectors::kafka_check_instance() {
        eprintln!("[vejas] {e}. Refusing to start.");
        std::process::exit(1);
    }
    // the listener's certificate and key (ADR-0050)
    tls::start_or_exit();
    // what the machine trusts (SSL_CERT_FILE is said of at the start)
    connectors::trust::authorities();
    // every other number of the environment, within its bounds (the table of
    // the kit)
    if let Err(why) = vejas_connector::environment::check_runtime() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if require_approval() {
        eprintln!(
            "[vejas] governed-change mode — direct mutations refused; agents submit \
             proposals, a human approves with VEJAS_APPROVAL_TOKEN (ADR-0024); the agent's \
             credential, VEJAS_AGENT_TOKEN, opens /mcp and nothing else (ADR-0045)"
        );
        if agent_token().is_none() {
            eprintln!("[vejas] {MCP_CLOSED}");
        }
    }

    // what the HTTP server reports goes to this log, a request that fails
    // has one line in it; the open files it may hold, with both limits said
    http_server_log();
    one_line_per_request();
    #[cfg(target_os = "linux")]
    raise_open_files();

    // Traces to an OTLP collector iff OTEL_EXPORTER_OTLP_ENDPOINT is set; metrics
    // are always scrapeable at GET /metrics. No-op (no thread) when unset.
    metrics::otlp_init();
    // The trace record, on unless VEJAS_TRACES=off: each hop kept in the
    // VEJAS_TRACES stream for the panel and `vejas_trace` (ADR-0034, lot B).
    if public::on() {
        // a public record writes a subject only as the code declares it (ADR-0041)
        let root = root.clone();
        record::declare_subjects(move || declared_subjects(&root));
    }
    record::init(&vejas_connector::bus_url!());
    // the letters of what the stream let go of before the bus gave it again
    vejas_connector::left::on_letter(metrics::inc_dead_letter);

    // Clustering (ADR-0020): singleton sources take a KV lease so exactly one
    // instance runs them; announce this instance's identity for the operator.
    if cluster::clustered() {
        eprintln!(
            "[vejas] cluster mode — instance {} (singletons run under a lease)",
            lease::instance_id()
        );
    }

    let drain = Duration::from_secs(vejas_connector::environment::number("VEJAS_DRAIN_SECS"));
    ctrlc::set_handler(move || ready::stop_asked(drain))
    .expect("signal handler");

    // watch VEJAS_VERSIONS: a promote on any instance fans out here (ADR-0021)
    {
        let registry = registry.clone();
        let root = root.clone();
        background("version-watch", move || version_watch(registry.clone(), root.clone()));
    }

    // The versions first: one that runs may name a secret no file does, and
    // every secret is read before a unit starts (`panel::know_secrets`).
    versions_read(Duration::from_secs(2));

    // the values of the environment, before a file that reads one is parsed
    configured::reload(&root);
    if let Some(said) = configured::current().said_at_start() {
        eprintln!("[vejas] {said}");
    }
    configured::say_unread(&root);

    // flows AND declared connector instances start here (reload supervises both)
    let (total, started, _) = reload_units(&registry, &root);
    ready::loaded();
    eprintln!("[vejas] supervising {total} units ({started} started)");
    say_undeclared(&root);

    // a value changed in the store restarts the units that read it at their
    // start, as a set from the panel does
    {
        let (registry, root) = (registry.clone(), root.clone());
        secrets::on_change(move |references| {
            let restarted = panel::restart_users(&registry, &root, references, false);
            if !restarted.is_empty() {
                eprintln!("[vejas] secret {} changed: restarted {}", references.join(", "), restarted.join(", "));
            }
        });
    }

    // The stream's limits, when the operator set one: a stream made by an
    // earlier start takes them too.
    if bus::bus_max_age().is_some() || bus::bus_max_bytes().is_some() {
        background("stream-retention", stream_retention);
    }

    // the control channel, only when this runtime names a tenant (ADR-0013),
    // and never on a public runtime, which takes no command (ADR-0041)
    if public::on() {
        eprintln!(
            "[vejas] public mode (VEJAS_PUBLIC): the console's reads only; every write, \
             /mcp, the api flows and the secrets answer 404; no agent, no control channel"
        );
    } else {
        control::start(registry.clone(), root.clone());
    }

    background("dead-letter-queue", watch_dead_letter_queue);
    {
        let registry = registry.clone();
        background("what-waits", move || watch_what_waits(&registry));
    }

    // the proposal queue's bounds, then its records past their wait (ADR-0045
    // point 8); a public runtime takes no proposal
    if !public::on() {
        let root = root.clone();
        background("proposal-queue", move || proposal_queue(&root));
    }

    {
        let registry = registry.clone();
        let root = root.clone();
        thread::spawn(move || serve_http(registry, root, addr));
    }

    let mut server_judged = false;
    while RUNNING.load(Ordering::SeqCst) {
        // once, as soon as the bus says which server it is
        if !server_judged {
            if let Some(version) = bus::server_version(&vejas_connector::bus_url!()) {
                server_judged = true;
                if let Some(line) = health::server_too_old(&version) {
                    eprintln!("{line}");
                }
            }
        }
        thread::sleep(Duration::from_millis(300));
        tls::look_if_due();
        api_token_keys_look_if_due();
        // what large messages left with the allocator, once they have passed
        if vejas_connector::large::due() {
            give_back_freed_memory();
        }
    }
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for handle in reg.values() {
        handle.stop.store(true, Ordering::SeqCst);
    }
    drop(reg);
    // The units end what they do, and the process waits for them: a flow ends
    // once its run has, and has given back what it did not run; a detect unit
    // that keeps a snapshot takes its last one as it stops, at what it acked,
    // so that the next start replays none of it; a sink with requests in
    // flight (kafka-out) ends once it has their answers. The wait is
    // VEJAS_STOP_SECS at most, and each unit not waited for is named.
    let (stopping, wait) = (Instant::now(), stop_wait());
    thread::sleep(Duration::from_millis(800));
    for unit in ends_owed_by(stopping + wait) {
        eprintln!("{}", cut_at_stop(&unit, wait.as_secs()));
        say_losses_given_up(&unit);
    }
    // A command an exec unit still runs goes with the process, one that an
    // exec-source or exec-sink waits on among them: its process group is its
    // own, which a terminal's Ctrl-C does not reach.
    connectors::stop_commands();
    // Of what the units did not finish, what the stream holds no more: the
    // process ends, so its dead letters are written now.
    vejas_connector::left::last_look((stopping + wait).saturating_duration_since(Instant::now()));
    // What units lost that no line has said, while the connections are open.
    say_what_is_unsaid(Duration::from_secs(1));
    // The dead letters not announced yet, while the connections are open.
    vejas_connector::dlq::announce_at_stop(Duration::from_secs(2));
    // The units have stopped: what they traced last leaves before the process,
    // in what is left of the stop's time, 3 s at most: a bus that does not
    // answer would else hold the process that long past it.
    let left = (stopping + wait).saturating_duration_since(Instant::now() + Duration::from_millis(500));
    record::flush(left.clamp(Duration::from_millis(500), Duration::from_secs(3)));
    metrics::otlp_flush(Duration::from_secs(3));
}

#[cfg(test)]
#[path = "tests/supervision.rs"]
mod supervision_tests;

#[cfg(test)]
#[path = "tests/versions_readers.rs"]
mod versions_readers_tests;

#[cfg(test)]
#[path = "tests/reload.rs"]
mod reload_tests;

#[cfg(test)]
#[path = "tests/call_budget.rs"]
mod call_budget_tests;

#[cfg(test)]
#[path = "tests/language.rs"]
mod language_tests;

#[cfg(test)]
#[path = "tests/sink_carriage.rs"]
mod sink_carriage_tests;

#[cfg(test)]
#[path = "tests/received.rs"]
mod received_door_tests;

#[cfg(test)]
#[path = "tests/bind.rs"]
mod bind_tests;

#[cfg(test)]
#[path = "tests/general.rs"]
mod tests;

/// The bounds the HTTP server holds every client to (`http_limits`), on a real
/// socket: a declared length, a chunked body, a slow head, a slow body, a body
/// left unread, and the accept loop's 503.
#[cfg(test)]
#[path = "tests/http_limits.rs"]
mod http_limits_tests;

/// The doors governed mode keeps (ADR-0024): what an agent may call, the start
/// it refuses, the detect reader and what a cluster promotes.
#[cfg(test)]
#[path = "tests/governed_doors.rs"]
mod governed_doors_tests;

/// The agent's door (ADR-0045 point 7): a credential of its own that opens
/// `/mcp` and nothing else, a rate, a list that shows the door, and tools that
/// live in the files the runtime runs.
#[cfg(test)]
#[path = "tests/agent_door.rs"]
mod agent_door_tests;

#[cfg(test)]
#[path = "tests/queue.rs"]
mod queue_tests;

#[cfg(test)]
#[path = "tests/log_door.rs"]
mod log_door_tests;
