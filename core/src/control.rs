// The control channel (ADR-0013, docs/CONTROL.md) — collector side, v1.
//
// When VEJAS_TENANT is set, the runtime serves a CLOSED command allowlist on
// `vx.<tenant>.ctl.cmd` (core NATS request/reply — interactive, fail-fast),
// pushes periodic state on `…ctl.status`, and echoes every command on
// `…ctl.audit`. The uplink itself is the NATS leaf node configured next to
// the runtime; this module neither knows nor cares — it talks to the local
// bus, subject interest propagates.
//
// v1 is telemetry and operations only. Content changes (proposals) are v2.
// Security invariants live in docs/CONTROL.md §normative; the ones enforced
// here: no secret value in any payload, unknown commands are errors, and the
// channel cannot reconfigure itself.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use std::{env, thread};

use serde_json::{json, Value};

use crate::connectors::iso8601_utc;
use crate::Registry;

/// Start the control thread if (and only if) this runtime names a tenant.
pub fn start(registry: Registry, root: PathBuf) {
    let Some(tenant) = env::var("VEJAS_TENANT").ok().filter(|t| !t.is_empty()) else {
        return;
    };
    crate::background("control", move || {
        supervise(registry.clone(), root.clone(), tenant.clone())
    });
}

fn supervise(registry: Registry, root: PathBuf, tenant: String) {
    let url = vejas_connector::bus_url!();
    let subj_root = vejas_connector::names::here().root.clone();
    // Control subjects live under their OWN root, outside the persisted data
    // root: a JetStream stream capturing the command subject answers requests
    // with its pub-ack before the runtime can — found live. Never bind a
    // stream to this root (CONTROL.md, normative).
    let ctl_root =
        env::var("VEJAS_CONTROL_ROOT").unwrap_or_else(|_| format!("{subj_root}c"));
    let status_every = Duration::from_secs(
        vejas_connector::environment::number("VEJAS_STATUS_SECS").max(5),
    );
    let cmd_subj = format!("{ctl_root}.{tenant}.cmd");
    let status_subj = format!("{ctl_root}.{tenant}.status");
    let audit_subj = format!("{ctl_root}.{tenant}.audit");
    let mut delay = Duration::from_secs(1);
    loop {
        if !crate::RUNNING.load(Ordering::SeqCst) {
            return;
        }
        let attempt = (|| -> Result<(), String> {
            let nc = crate::bus::connect(&url)?;
            let mut sub = nc.subscribe(&cmd_subj)?;
            eprintln!("[control] tenant {tenant}: serving {cmd_subj}, status every {}s", status_every.as_secs());
            // first status leaves immediately: the console sees us on connect
            let mut last_status = Instant::now() - status_every;
            loop {
                if !crate::RUNNING.load(Ordering::SeqCst) {
                    return Ok(());
                }
                if last_status.elapsed() >= status_every {
                    let _ = nc.publish(
                        &status_subj,
                        serde_json::to_vec(&status_payload(&registry, &root, &tenant)).unwrap_or_default(),
                    );
                    last_status = Instant::now();
                }
                match sub.next_timeout(Duration::from_millis(500)) {
                    Ok(msg) => {
                        let req: Value = serde_json::from_slice(&msg.data).unwrap_or(Value::Null);
                        let (reply, summary) = dispatch(&registry, &root, &req);
                        let ok = reply["ok"].as_bool().unwrap_or(false);
                        let id = id_of(&req);
                        let cmd = req["cmd"].as_str().unwrap_or("?");
                        // audit twice: the local ring (panel) and the hub
                        crate::record_trace_full(
                            "control", &cmd_subj, ok,
                            (!ok).then(|| reply["error"].as_str().unwrap_or("error").to_string()),
                            vec![], format!("{cmd} {summary}"), None, None, None, None,
                        );
                        let _ = nc.publish(
                            &audit_subj,
                            serde_json::to_vec(&json!({
                                "ts": iso8601_utc(crate::now_secs()),
                                "id": id, "cmd": cmd, "ok": ok, "summary": summary,
                            }))
                            .unwrap_or_default(),
                        );
                        let _ = msg.respond(serde_json::to_vec(&reply).unwrap_or_default());
                    }
                    Err(_) => {} // timeout: loop to re-check RUNNING / status schedule
                }
            }
        })();
        if let Err(e) = attempt {
            eprintln!("[control] {tenant}: {e}");
            thread::sleep(delay);
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    }
}

fn status_payload(registry: &Registry, root: &std::path::Path, tenant: &str) -> Value {
    // a unit's last error, masked as the panel and the agents read it
    let topo = crate::as_shown(crate::topology_json(registry, root));
    let mut units = Vec::new();
    for pool in ["flows", "connectors", "detects"] {
        for u in topo[pool].as_array().cloned().unwrap_or_default() {
            units.push(json!({
                "name": u["name"],
                "status": u["status"],
                "restarts": u["restarts"],
                "health": u["health"],
                "last_error_at": u["last_error_at"],
                "last_error": u["last_error"].as_str().map(|e| e.chars().take(200).collect::<String>()),
            }));
        }
    }
    json!({
        "ts": iso8601_utc(crate::now_secs()),
        "tenant": tenant,
        "bundle": env::var("VEJAS_BUNDLE").ok(),
        "runtime_version": env!("CARGO_PKG_VERSION"),
        "units": units,
        "bus": topo["bus"],
        "pending_proposals": pending_proposals(),
    })
}

/// How many proposals wait for a decision, or None when the queue does not
/// open.
fn pending_proposals() -> Option<usize> {
    let url = vejas_connector::bus_url!();
    let store = crate::proposals::open_store(&crate::bus::connect(&url).ok()?.jetstream())?;
    let listed = crate::proposals::list(&store).ok()?;
    Some(listed.iter().filter(|stored| stored.status() == "pending").count())
}

/// The request's id, a number or a text, as its reply gives it back.
fn id_of(req: &Value) -> Value {
    match &req["id"] {
        id @ (Value::String(_) | Value::Number(_)) => id.clone(),
        _ => "".into(),
    }
}

/// Execute one request against the CLOSED v1 allowlist. Returns the reply
/// envelope and a one-line audit summary. Pure with respect to the wire:
/// testable without NATS.
pub fn dispatch(registry: &Registry, root: &std::path::Path, req: &Value) -> (Value, String) {
    answer(registry, root, req, crate::reload_answer)
}

/// [`dispatch`], with the reload it runs. A command that fails, a reload
/// included, is answered `ok: false` with why: every request gets its
/// reply.
fn answer(registry: &Registry, root: &std::path::Path, req: &Value, reload: Reload) -> (Value, String) {
    match crate::caught(|| Ok(run(registry, root, req, reload))).and_then(|reply| reply) {
        Ok(reply) => reply,
        Err(why) => {
            let id = id_of(req);
            let cmd = req["cmd"].as_str().unwrap_or("");
            let error = format!("{cmd} failed: {why}");
            let summary = error.chars().take(120).collect::<String>();
            (json!({"id": id, "ok": false, "error": error}), summary)
        }
    }
}

/// What reloads the units, and answers what a reload does.
type Reload = fn(&Registry, &std::path::Path) -> Value;

fn run(registry: &Registry, root: &std::path::Path, req: &Value, reload: Reload) -> (Value, String) {
    let id = id_of(req);
    let cmd = req["cmd"].as_str().unwrap_or("");
    let args = &req["args"];
    let done = |result: Value, summary: String| {
        (json!({"id": id, "ok": true, "result": result}), summary)
    };
    let fail = |error: String| {
        let summary = error.chars().take(120).collect::<String>();
        (json!({"id": id, "ok": false, "error": error}), summary)
    };
    match cmd {
        "ping" => done(
            json!({
                "pong": true,
                "ts": iso8601_utc(crate::now_secs()),
                "runtime_version": env!("CARGO_PKG_VERSION"),
                "bundle": env::var("VEJAS_BUNDLE").ok(),
            }),
            "pong".into(),
        ),
        "status" => {
            let tenant = env::var("VEJAS_TENANT").unwrap_or_default();
            let mut payload = status_payload(registry, root, &tenant);
            // secret REFERENCES with resolve-status — statuses only, never values
            let secrets: Value =
                serde_json::from_str(&crate::secrets_json(root)).unwrap_or(Value::Null);
            payload["secrets"] = secrets["secrets"].clone();
            let n = payload["units"].as_array().map(|a| a.len()).unwrap_or(0);
            done(payload, format!("{n} units"))
        }
        // as `/events`: no message before every secret had an answer
        "events" => match crate::secrets::withheld(false) {
            Some(why) => fail(why),
            None => {
                let unit = args["unit"].as_str();
                let n = args["n"].as_u64().unwrap_or(20) as usize;
                let mut v: Value =
                    serde_json::from_str(&crate::events_json(unit)).unwrap_or(json!({"events": []}));
                if let Some(list) = v["events"].as_array_mut() {
                    list.truncate(n);
                }
                let n = v["events"].as_array().map(|a| a.len()).unwrap_or(0);
                done(v, format!("{n} events"))
            }
        },
        "probe" => match args["file"].as_str() {
            Some(file) => {
                let verdict = crate::as_shown(crate::probe_connector(root, file));
                let s = format!(
                    "{} {}",
                    file,
                    if verdict["ok"].as_bool().unwrap_or(false) { "ok" } else { "failed" }
                );
                done(verdict, s)
            }
            None => fail("probe: file required".into()),
        },
        "reload" => {
            let said = reload(registry, root);
            let summary = format!("{} units, {} started, {} stopped", said["total"], said["started"], said["stopped"]);
            done(said, summary)
        }
        "restart" => match args["unit"].as_str() {
            Some(unit) if crate::restart_unit(registry, root, unit) => {
                done(json!({"ok": true}), format!("restarted {unit}"))
            }
            Some(unit) => fail(format!("unknown unit {unit:?}")),
            None => fail("restart: unit required".into()),
        },
        "rotate_requested" => match args["ref"].as_str() {
            Some(r) => {
                crate::flag_rotation(r);
                done(json!({"ok": true}), format!("rotation flagged for {r}"))
            }
            None => fail("rotate_requested: ref required".into()),
        },
        // the allowlist is CLOSED: everything else is an error, including any
        // future-looking guess — extensions go through a spec revision
        other => fail(format!("unknown command {other:?} (closed allowlist, see CONTROL.md)")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    fn empty_registry() -> Registry {
        Arc::new(Mutex::new(HashMap::new()))
    }

    #[test]
    fn the_control_status_masks_a_units_error() {
        crate::secrets::hand_out("ctl-s3cr3t-HANDED-9931");
        let handle = Arc::new(crate::Handle {
            spec: crate::Spec {
                name: "connector:ctl_probe".into(),
                path: std::path::PathBuf::from("connectors/ctl_probe.vjs"),
                pkg: "default".into(),
                kind: crate::Kind::Connector,
                mtime: 0,
                digest: 0,
            },
            state: Mutex::new(crate::ProcState {
                status: "running (sink)".into(),
                restarts: 1,
                started_at: None,
                last_error: {
                    let mut said = crate::health::Supervision::default();
                    said.say(Some("POST https://hooks.example/ctl-s3cr3t-HANDED-9931 failed: 500".into()));
                    said
                },
                hold: None,
                consumer: None,
                place: None,
                reads: Vec::new(),
                configured: Vec::new(),
                waiting: None,
                rebuilding: Default::default(),
            }),
            stop: std::sync::atomic::AtomicBool::new(false),
            removed: Default::default(),
            acts: Arc::default(),
            exited: crate::Exited::already(),
            version: Default::default(),
            loaded: std::time::Instant::now(),
            text: Default::default(),
        });
        let reg: Registry = Arc::new(Mutex::new(HashMap::from([("connector:ctl_probe".to_string(), handle)])));
        let (reply, _) = dispatch(&reg, &std::env::temp_dir(), &json!({"id": "1", "cmd": "status"}));
        let shown = reply.to_string();
        assert!(!shown.contains("ctl-s3cr3t-HANDED-9931") && shown.contains("connector:ctl_probe"), "{shown}");
    }

    #[test]
    fn dispatch_ping_unknown_and_args_errors() {
        let reg = empty_registry();
        let root = std::env::temp_dir();
        let (r, s) = dispatch(&reg, &root, &json!({"id": "1", "cmd": "ping"}));
        assert_eq!(r["ok"], true);
        assert_eq!(r["result"]["pong"], true);
        assert_eq!(r["id"], "1");
        assert_eq!(dispatch(&reg, &root, &json!({"id": 9, "cmd": "ping"})).0["id"], 9);
        assert_eq!(s, "pong");
        // the allowlist is closed
        let (r, _) = dispatch(&reg, &root, &json!({"id": "2", "cmd": "set_secret"}));
        assert_eq!(r["ok"], false);
        assert!(r["error"].as_str().unwrap().contains("closed allowlist"));
        // missing args fail in words
        let (r, _) = dispatch(&reg, &root, &json!({"id": "3", "cmd": "restart"}));
        assert_eq!(r["ok"], false);
        let (r, _) = dispatch(&reg, &root, &json!({"id": "4", "cmd": "restart", "args": {"unit": "flow:nope"}}));
        assert_eq!(r["ok"], false);
    }

    #[test]
    fn dispatch_rotate_flags_and_events_bounded() {
        let reg = empty_registry();
        let root = std::env::temp_dir();
        let (r, s) = dispatch(&reg, &root, &json!({"id": "5", "cmd": "rotate_requested", "args": {"ref": "ctl/test_rotate"}}));
        assert_eq!(r["ok"], true);
        assert!(s.contains("ctl/test_rotate"));
        assert!(crate::rotation_flagged("ctl/test_rotate"));
        crate::clear_rotation("ctl/test_rotate");
        assert!(!crate::rotation_flagged("ctl/test_rotate"));
        let (r, _) = dispatch(&reg, &root, &json!({"id": "6", "cmd": "events", "args": {"n": 3}}));
        assert_eq!(r["ok"], true);
        assert!(r["result"]["events"].as_array().unwrap().len() <= 3);
    }

    /// A reload that fails is answered, `ok: false` with why, and the
    /// channel answers the next request.
    #[test]
    fn a_reload_that_fails_is_answered() {
        let reg = empty_registry();
        let root = std::env::temp_dir();
        let fails: Reload = |_, _| std::panic::resume_unwind(Box::new("the scan of the files stopped".to_string()));
        let (r, s) = answer(&reg, &root, &json!({"id": "7", "cmd": "reload"}), fails);
        assert_eq!(r, json!({"id": "7", "ok": false, "error": "reload failed: the scan of the files stopped"}));
        assert_eq!(s, "reload failed: the scan of the files stopped");
        let (r, _) = answer(&reg, &root, &json!({"id": "8", "cmd": "reload"}), |_, _| json!({"total": 3, "started": 1, "stopped": 0}));
        assert_eq!(r, json!({"id": "8", "ok": true, "result": {"total": 3, "started": 1, "stopped": 0}}));
    }
}
