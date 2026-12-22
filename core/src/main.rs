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
//   GET  /            panel        GET /healthz        GET /topology
//   GET  /metrics     Prometheus exposition (OTLP traces: OTEL_EXPORTER_OTLP_ENDPOINT)
//   GET  /graph       pipeline     GET /surface        business surface
//   GET  /events?flow=             last processed events (in-memory ring)
//   GET  /preview?file=            fixture -> sample run
//   GET  /file?path=               read a script        POST /file/set
//   GET  /fixture?file=            read a fixture       POST /fixture/set
//   POST /surface/set              rewrite one literal in place
//   POST /flows/new                agent CLI writes a VejasScript flow
//   POST /reload                   rescan; restart changed files (mtime)

mod budget;
mod cluster;
mod connectors;
mod control;
mod memory;
mod metrics;
mod mqtt;
mod proposals;
mod public;
mod record;
mod review;
mod secrets;
mod signature;
mod versions;
mod vjs;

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
mod panel;
mod flows;
mod guard;
mod detects;
mod topology;
mod provision;
mod letters;
mod traces;
mod api;
mod mcp;
mod http;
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
use detects::*;
use topology::*;
use provision::*;
use letters::*;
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

fn main() {
    // before anything starts: no child yet, and no credential read
    #[cfg(target_os = "linux")]
    not_dumpable();
    // vjs one-shot helpers for scripting/tests:
    //   vejas-runtime vjs-check <file>
    //   vejas-runtime vjs-run <file> <fixture.json>
    let args: Vec<String> = env::args().collect();
    // `--version` answers and exits. It used to start a runtime, like any
    // argument the binary does not know: `docker run IMAGE --version` stayed
    // up for a day.
    if args.len() == 2 && matches!(args[1].as_str(), "--version" | "-V") {
        println!("vejas-runtime {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    // Print the single credential-mask pattern (secrets::SECRET_KEY_PATTERN) so
    // the admission lint (ADR-0017) reads it without parsing source — one
    // definition, shared by the panel mask and the lint.
    if args.len() >= 2 && args[1] == "secret-pattern" {
        println!("{}", secrets::SECRET_KEY_PATTERN);
        return;
    }
    if args.len() >= 3 && args[1] == "vjs-check" {
        let path = PathBuf::from(&args[2]);
        let checked = fs::read_to_string(&path).map_err(|e| e.to_string()).and_then(|s| vjs::parse(&s)).and_then(|prog| {
            // the arguments of its calls, against the services of its project
            let mut engine = vjs::Engine::shadow(project_of(&path), pkg_of_path(&path));
            match engine.check_invokes(&prog) {
                problems if problems.is_empty() => Ok(()),
                problems => Err(problems.join("\n")),
            }?;
            // what its emits set, against the sinks of its project (ADR-0043)
            refuse_what_no_sink_carries(&prog, &project_of(&path), &pkg_of_path(&path))
        });
        match checked {
            Ok(()) => {
                println!("ok");
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }
    if args.len() >= 3 && args[1] == "vpl-check" {
        // The embedded engine's own verdict (ADR-0031, point 8): the same
        // refusal a running detect unit would give, and its warnings on
        // stderr before the `ok`.
        match fs::read_to_string(&args[2])
            .map_err(|e| e.to_string())
            .and_then(|s| check_detect(&s))
        {
            Ok(warnings) => {
                for warning in &warnings {
                    eprintln!("{warning}");
                }
                println!("ok");
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }
    if args.len() >= 4 && args[1] == "vjs-run" {
        let src = fs::read_to_string(&args[2]).expect("read flow");
        let prog = vjs::parse(&src).expect("parse");
        let event: Value =
            serde_json::from_str(&fs::read_to_string(&args[3]).expect("read fixture"))
                .expect("fixture json");
        let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
        let mut engine = vjs::Engine::live(root, pkg_of_path(&PathBuf::from(&args[2])));
        match vjs::run(&prog, &event, &mut engine) {
            Ok(ctx) => {
                for (n, (s, p)) in ctx.emits.iter().enumerate() {
                    match ctx.options_of(n) {
                        Some(options) => println!("emit {s} {p} {}", options.to_kept()),
                        None => println!("emit {s} {p}"),
                    }
                }
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }

    // Golden-test runner: vejas-runtime vjs-test <dir>
    // Each <dir>/*.json case: {"flow": path, "input": {...} | "input_file": path,
    //   "envelope": {...} (optional: what a flow that reads `envelope` is given),
    //   "expect_emits": [{"subject": s, "payload": {...}, "options": {...}}]} or
    //   {"expect_error": "substring"}. An emit that sets no option lists none.
    if args.len() >= 3 && args[1] == "vjs-test" {
        let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
        let dir = PathBuf::from(&args[2]);
        let mut files: Vec<PathBuf> = fs::read_dir(&dir)
            .expect("test dir")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().map(|x| x == "json").unwrap_or(false))
            .collect();
        files.sort();
        let (mut pass, mut fail) = (0, 0);
        for case_path in files {
            let case: Value =
                serde_json::from_str(&fs::read_to_string(&case_path).unwrap()).unwrap();
            let name = case_path.file_stem().unwrap().to_string_lossy().to_string();
            let flow = case["flow"].as_str().expect("case.flow");
            let input: Value = if let Some(f) = case["input_file"].as_str() {
                serde_json::from_str(&fs::read_to_string(f).unwrap()).unwrap()
            } else {
                case["input"].clone()
            };
            let run = fs::read_to_string(flow)
                .map_err(|e| e.to_string())
                .and_then(|src| vjs::parse(&src))
                .and_then(|prog| {
                    let mut engine =
                        vjs::Engine::shadow(root.clone(), pkg_of_path(&PathBuf::from(flow)));
                    let given = envelope_given(&prog, case.get("envelope"), true);
                    vjs::run_with(&prog, &input, given, &mut engine).map(|ctx| ctx.shown_emits())
                });
            let verdict: Result<(), String> = match (&run, case["expect_error"].as_str()) {
                (Err(e), Some(want)) => {
                    if e.contains(want) {
                        Ok(())
                    } else {
                        Err(format!("error mismatch: got {e:?}, want substring {want:?}"))
                    }
                }
                (Err(e), None) => Err(format!("unexpected error: {e}")),
                (Ok(_), Some(want)) => Err(format!("expected error {want:?}, flow succeeded")),
                (Ok(emits), None) => {
                    let got = Value::Array(emits.clone());
                    let want = case["expect_emits"].clone();
                    if got == want {
                        Ok(())
                    } else {
                        Err(format!(
                            "emits mismatch\n     got:  {got}\n     want: {want}"
                        ))
                    }
                }
            };
            match verdict {
                Ok(()) => {
                    pass += 1;
                    println!("  ✓ {name}");
                }
                Err(e) => {
                    fail += 1;
                    println!("  ✗ {name}: {e}");
                }
            }
        }
        println!("{pass} passed, {fail} failed");
        std::process::exit(if fail > 0 { 1 } else { 0 });
    }

    let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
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
    // kafka-in's instance settings (ADR-0044): a decode budget that is no
    // power of two takes close to three times itself
    if let Err(e) = connectors::kafka_check_instance() {
        eprintln!("[vejas] {e}. Refusing to start.");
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
    record::init(&env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into()));

    // Clustering (ADR-0020): singleton sources take a KV lease so exactly one
    // instance runs them; announce this instance's identity for the operator.
    if cluster::clustered() {
        eprintln!(
            "[vejas] cluster mode — instance {} (singletons run under a lease)",
            lease::instance_id()
        );
    }

    ctrlc::set_handler(|| {
        eprintln!("[vejas] shutdown requested");
        RUNNING.store(false, Ordering::SeqCst);
    })
    .expect("signal handler");

    // flows AND declared connector instances start here (reload supervises both)
    let (total, started, _) = reload(&registry, &root);
    eprintln!("[vejas] supervising {total} units ({started} started)");

    // The stream's age limit, when the operator set one: a stream made by an
    // earlier start takes it too.
    if bus::bus_max_age().is_some() {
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

    // watch VEJAS_VERSIONS: a promote on any instance fans out here (ADR-0021)
    {
        let registry = registry.clone();
        let root = root.clone();
        background("version-watch", move || version_watch(registry.clone(), root.clone()));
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

    while RUNNING.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(300));
    }
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for handle in reg.values() {
        handle.stop.store(true, Ordering::SeqCst);
    }
    drop(reg);
    // The units end what they do. A detect unit that keeps a snapshot takes
    // its last one as it stops, at what it acked, so that the next start
    // replays none of it: the stop waits for those, at most
    // LAST_SNAPSHOT_WAIT, and says each one it did not wait for.
    let stopping = Instant::now();
    thread::sleep(Duration::from_millis(800));
    for unit in snapshots_owed_by(stopping + LAST_SNAPSHOT_WAIT) {
        eprintln!(
            "[vejas] {unit}: not ended {} s after the stop: no last snapshot, the next start replays what it \
             acked since the snapshot before",
            LAST_SNAPSHOT_WAIT.as_secs()
        );
    }
    // A command an exec unit still runs goes with the process, one that an
    // exec-source or exec-sink waits on among them: its process group is its
    // own, which a terminal's Ctrl-C does not reach.
    connectors::stop_commands();
    // The units have stopped: what they traced last leaves before the process.
    record::flush(Duration::from_secs(3));
    metrics::otlp_flush(Duration::from_secs(3));
}

#[cfg(test)]
#[path = "tests/supervision.rs"]
mod supervision_tests;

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
