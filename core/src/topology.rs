//! Topology, graph, surface, declared subjects, rules, shapes and previews.

use super::*;

// ───────────────────────── introspection ─────────────────────────

pub(crate) fn topology_json(registry: &Registry, root: &Path) -> Value {
    forget_removed(registry);
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut flows = Vec::new();
    // of each entry of `flows`, in its order
    let mut runs = Vec::new();
    let mut connectors = Vec::new();
    let mut detects = Vec::new();
    for handle in reg.values() {
        let st = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut entry = json!({
            "name": handle.spec.name,
            "file": handle.spec.path.display().to_string(),
            "pkg": handle.spec.pkg,
            "lang": if matches!(handle.spec.kind, Kind::Detect) { "vpl" } else { "vjs" },
            "status": st.status,
            "restarts": st.restarts,
            "started_at": st.started_at,
            // the file as it was loaded, of a unit stopped as it is now: it moves
            // when a page drawn from the file is out of date
            "loaded": if handle.stop.load(Ordering::SeqCst) { mtime_of(&handle.spec.path) } else { handle.spec.mtime }.to_string(),
            "hold": st.hold,
            // a unit started takes nothing until the run it replaces has ended
            "waiting": st.waiting.map(|since| json!({"reason": "the run it replaces has not ended", "since": since})),
        });
        // the older messages that a unit new on the bus does not read
        entry["older_left"] = json!(vejas_connector::durable::older_left(&handle.spec.name));
        say_health(&mut entry, health::view(&handle.spec.name, &st.status, &st.last_error));
        // what the engine lost without an error, since the process started
        if let Some(total) = matches!(handle.spec.kind, Kind::Detect).then(|| metrics::losses(&handle.spec.name)).flatten() {
            entry["losses"] = losses_json(&total);
        }
        // the consumer a detect unit reads now, which a lease names after its holding
        if matches!(handle.spec.kind, Kind::Detect) {
            entry["consumer"] = json!(st.consumer);
            if let Some(secs) = metrics::snapshot_seconds(&handle.spec.name) {
                entry["snapshot_seconds"] = json!(secs);
            }
        }
        // what the connector, or the rule with state, keeps is under this name
        if matches!(handle.spec.kind, Kind::Connector) || (matches!(handle.spec.kind, Kind::Detect) && st.place.is_some()) {
            entry["place"] = json!(st.place);
        }
        if st.status == "rebuilding" {
            let Rebuilding { read, at, to } = st.rebuilding;
            entry["rebuilding"] = json!({"read": read, "at": at, "to": to});
        }
        if let Some(kafka) = matches!(handle.spec.kind, Kind::Connector).then(|| metrics::kafka_of(&handle.spec.name)).flatten() {
            entry["kafka"] = kafka_topology(&kafka, vejas_connector::lease::instance_id(), public::on());
        }
        say_what_waits(&mut entry, &handle.spec.name);
        match handle.spec.kind {
            Kind::Flow => {
                flows.push(entry);
                runs.push(handle.clone());
            }
            Kind::Connector => connectors.push(entry),
            Kind::Detect => detects.push(entry),
        }
    }
    drop(reg);
    let away = health::bus_away();
    // the instance names are the operator's, as a partition's holder is; a
    // bus that is away is not asked
    if !public::on() && away.is_none() {
        say_holders(&mut connectors, &mut detects);
    }
    // which version each flow runs, read once the registry is given back
    for (entry, handle) in flows.iter_mut().zip(&runs) {
        match versions::answers().and_then(|()| versions::said_over(root, &handle.spec.path, &*handle.text()?)) {
            Ok((version, waits)) => say_version(entry, version.as_ref(), waits.as_ref()),
            Err(why) if why == versions::NOT_READ => entry["version_error"] = json!(why),
            Err(_) => {}
        }
    }
    let mut topology = json!({
        "not_reloaded": not_reloaded(registry, root),
        "services": service_files(root),
        "flows": flows, "connectors": connectors, "detects": detects,
        "dead_letters": dead_letter_queue(), "bus": health::bus_state(),
    });
    if let Some(said) = crate::configured::said() {
        let environment = &mut topology["environment"];
        *environment = json!({"name": said.name, "file": said.file, "names": said.names, "digest": said.digest});
        if let Some(why) = said.error {
            environment["error"] = json!(why);
        }
    }
    topology
}

/// Which values of the environment the constant of a card holds: `from`, one
/// for each, with the place inside the constant and what it is made of, the
/// `file`, the `variables` or both. A card with none has no `from`.
fn say_from(entry: &mut Value, prog: &vjs::Program, constant: &str) {
    let from: Vec<Value> = prog
        .configured
        .iter()
        .filter(|given| given.constant == constant)
        .map(|given| {
            let mut from = json!({"at": given.at.join("."), "name": given.name});
            if let Some(file) = &given.from.file {
                from["file"] = json!(file);
            }
            if !given.from.variables.is_empty() {
                from["variables"] = json!(given.from.variables);
            }
            from
        })
        .collect();
    if !from.is_empty() {
        entry["from"] = json!(from);
    }
}

/// Each service's file as it is, and its version: no unit moves when one
/// changes, and a page that shows one has to know.
fn service_files(root: &Path) -> Vec<Value> {
    let files = vjs_files(root).into_iter();
    let services = files.filter(|(path, _)| path.parent().and_then(Path::file_name).is_some_and(|dir| dir == "services"));
    let public = public::on();
    let counts = connectors::kept::table().counts();
    services
        .map(|(path, pkg)| {
            let said = versions::answers().and_then(|()| versions::said_of(root, &path));
            let version = said.ok().and_then(|(version, _)| version);
            let mut entry = json!({
                "file": path.display().to_string(),
                "at": mtime_of(&path).to_string(),
                "version": versions::Version::shown(version.as_ref(), public),
            });
            if let Some(reads) = declares_reads(&path) {
                entry["reads"] = json!(true);
                if let Reads::Keeps(keeps) = reads {
                    let name = format!("{pkg}:{}", path.file_stem().unwrap_or_default().to_string_lossy());
                    say_kept(&mut entry, keeps, counts.iter().find(|(service, _)| **service == *name).map(|(_, counts)| *counts));
                }
            }
            entry
        })
        .collect()
}

/// What a service that keeps its answers (`CACHE_SECS`) says of them: for how
/// long, when the file writes the number, and how many calls since the start
/// asked its system or were answered from what is kept.
fn say_kept(entry: &mut Value, keeps_secs: Option<u64>, counts: Option<connectors::kept::Counts>) {
    if let Some(secs) = keeps_secs {
        entry["keeps_secs"] = json!(secs);
    }
    let counts = counts.unwrap_or_default();
    entry["from_system"] = json!(counts.made);
    entry["from_kept"] = json!(counts.given);
}

/// What a service that only reads does with its answers.
enum Reads {
    /// Each call asks its system.
    Asks,
    /// It says `CACHE_SECS`: the seconds, when the file writes the number.
    Keeps(Option<u64>),
}

/// Whether the service at `path` is a declaration that only reads its system:
/// None when it is not.
fn declares_reads(path: &Path) -> Option<Reads> {
    // a file that does not name READS is not parsed
    let src = fs::read_to_string(path).ok()?;
    if !src.contains("READS") {
        return None;
    }
    let prog = vjs::parse(&src).ok()?;
    let reads = prog.driver.is_some()
        && tool_reach::reads_claim(&prog) == Some(Ok(()))
        // one that the runtime refuses answers no call
        && vjs::answers_calls(&prog, "").is_ok()
        && connectors::manifest::check(&prog).is_ok();
    if !reads {
        return None;
    }
    if prog.sets("CACHE_SECS") == 0 {
        return Some(Reads::Asks);
    }
    let written = prog.surface.iter().find(|entry| entry.name == "CACHE_SECS");
    Some(Reads::Keeps(written.and_then(|entry| entry.value.as_u64().or_else(|| entry.value.as_str()?.parse().ok()))))
}

/// The unit's health beside its status (`health`).
fn say_health(entry: &mut Value, unit: health::View) {
    entry["health"] = json!(unit.health);
    entry["failures"] = json!(unit.failures);
    entry["failing_since"] = json!(unit.failing_since);
    entry["last_error_at"] = json!(unit.last_error_at);
    entry["last_ok_at"] = json!(unit.last_ok_at);
    entry["last_error"] = json!(unit.last_error);
    if let Some(turns) = unit.turns {
        entry["turns"] = json!(turns);
    }
}

/// `version`, the one that runs, and `waits`, one made from another file
/// (ADR-0021), each null when there is none.
fn say_version(entry: &mut Value, version: Option<&versions::Version>, waits: Option<&versions::Version>) {
    let public = public::on();
    entry["version"] = versions::Version::shown(version, public);
    entry["waits"] = versions::Version::shown(waits, public);
}

/// Give each unit that stands by `held_by`, the instance that holds its
/// lease, read from the lease's value. A unit that runs leaves it out, and so
/// does an answer the bus does not give within a second.
fn say_holders(connectors: &mut [Value], detects: &mut [Value]) {
    let stands_by = |unit: &Value| unit["status"].as_str().is_some_and(|s| s.starts_with("standby"));
    let name = |unit: &Value| unit["name"].as_str().unwrap_or_default().to_string();
    let mut waiting: Vec<(&mut Value, String)> = Vec::new();
    for unit in connectors.iter_mut().filter(|unit| stands_by(unit)) {
        let key = connectors::dlq_unit_token(unit["place"].as_str().unwrap_or(&name(unit)));
        waiting.push((unit, key));
    }
    for unit in detects.iter_mut().filter(|unit| stands_by(unit)) {
        let key = vejas_connector::lease::unit_key(unit["place"].as_str().unwrap_or(&name(unit)));
        waiting.push((unit, key));
    }
    if waiting.is_empty() {
        return;
    }
    let url = vejas_connector::bus_url!();
    let keys: Vec<String> = waiting.iter().map(|(_, key)| key.clone()).collect();
    // a thread of its own: a frozen server answers in many seconds, and the
    // topology does not wait for it
    let (said, heard) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let Ok(leases) = bus::connect(&url).and_then(|nc| nc.jetstream().open_key_value(&vejas_connector::names::here().leases)) else { return };
        let holder = |key: &String| leases.get(key).ok().flatten().map(|id| String::from_utf8_lossy(&id).into_owned());
        let _ = said.send(keys.iter().map(holder).collect::<Vec<_>>());
    });
    let Ok(holders) = heard.recv_timeout(Duration::from_secs(1)) else { return };
    for ((unit, _), holder) in waiting.into_iter().zip(holders) {
        unit["held_by"] = json!(holder);
    }
}

/// A kafka-in unit in the topology (ADR-0044, point 6): its topic, and per
/// partition the instance that holds its lease, as this instance's view of
/// the leases saw it, and its lag, which the instance that holds the
/// partition knows. A public page shows the topic alone: the instances and
/// the lags are the operator's, as the metrics are (ADR-0041). A kafka-out
/// unit shows its topic.
pub(crate) fn kafka_topology(k: &metrics::Kafka, me: &str, public: bool) -> Value {
    // a kafka-out unit writes every partition from every instance: its topic
    if public || k.out {
        return json!({"topic": k.topic});
    }
    let partitions: Vec<Value> = (0..k.parts)
        .map(|part| {
            let lag = k.lag.get(&part);
            // a partition it fetches is its own, whatever its view says yet
            let holder = if lag.is_some() { Some(me) } else { k.holders.as_ref().and_then(|h| h.get(&part)).map(String::as_str) };
            let mut shown = json!({"partition": part, "holder": holder});
            if let Some(lag) = lag {
                shown["lag"] = json!(lag);
            }
            shown
        })
        .collect();
    json!({"topic": k.topic, "instance": me, "partitions": partitions})
}

/// Connector instances (manifests), for the graph: name, driver, kind, in/out.
pub(crate) fn connector_graph(root: &Path) -> Vec<Value> {
    let mut out = Vec::new();
    let subj_root = vejas_connector::names::here().root.clone();
    for (p, pkg) in connector_files(root) {
        let Ok(prog) = fs::read_to_string(&p).ok().map(|s| vjs::parse(&s)).unwrap_or(Err("".into()))
        else { continue };
        let Some(driver) = prog.driver.clone() else { continue };
        let cfg: std::collections::HashMap<String, Value> =
            prog.surface.iter().map(|s| (s.name.clone(), s.value.clone())).collect();
        let kind = connectors::driver_for(&driver).map(|d| d.kind()).unwrap_or("unknown");
        let name = p.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
        let unit = if pkg == ROOT_PACKAGE { name } else { format!("{pkg}:{name}") };
        let mut entry = json!({"name": unit, "file": relative_to(root, &p), "driver": driver, "kind": kind});
        if kind.starts_with("source") {
            // NATS patterns: `*` is one token, `>` the rest. A webhook
            // publishes on <root>.<what the caller asked for>, within its
            // ALLOW list when it has one (an entry allows itself and below).
            let allow: Vec<&str> = cfg
                .get("ALLOW")
                .and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|v| v.as_str()).collect())
                .unwrap_or_default();
            let subjects: Vec<String> = match cfg.get("SUBJECT").and_then(|v| v.as_str()) {
                Some(s) => vec![s.to_string()],
                None if driver == "http-in" && !allow.is_empty() => {
                    allow.iter().flat_map(|a| [format!("{subj_root}.{a}"), format!("{subj_root}.{a}.>")]).collect()
                }
                None => vec![format!("{subj_root}.>")],
            };
            entry["subjects_out"] = json!(subjects);
        } else if let Some(s) = cfg.get("SUBJECT").and_then(|v| v.as_str()) {
            entry["subjects_in"] = json!([s]);
        }
        // which secrets a connector reads is not a public page's (ADR-0041)
        if !prog.secret_refs.is_empty() && !public::on() {
            entry["secret_refs"] = json!(prog
                .secret_refs
                .iter()
                .map(|(n, r)| json!({"var": n, "ref": r}))
                .collect::<Vec<_>>());
        }
        out.push(entry);
    }
    out
}

pub(crate) fn vjs_kind_of(name: &str, value: &Value) -> &'static str {
    if name.starts_with("MAPPING") && value.is_object() {
        "mapping"
    } else if value.is_object() {
        "table"
    } else {
        "constant"
    }
}

pub(crate) fn vjs_files(root: &Path) -> Vec<(PathBuf, String)> {
    let mut out = Vec::new();
    let mut push_dir = |dir: PathBuf, pkg: &str| {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().map(|x| x == "vjs").unwrap_or(false)
                    && p.file_name().map(|f| f != "package.vjs").unwrap_or(false)
                {
                    out.push((p, pkg.to_string()));
                }
            }
        }
    };
    push_dir(root.join("flows"), "default");
    push_dir(root.join("services"), "default");
    for dir in package_folders(root) {
        let pkg = package_name(&dir);
        push_dir(dir.join("flows"), &pkg);
        push_dir(dir.join("services"), &pkg);
    }
    out.sort();
    out
}

/// Connector manifests (root connectors/ + packages/<pkg>/connectors/).
pub(crate) fn connector_files(root: &Path) -> Vec<(PathBuf, String)> {
    let mut out = Vec::new();
    fn push_dir(dir: PathBuf, pkg: &str, out: &mut Vec<(PathBuf, String)>) {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().map(|x| x == "vjs").unwrap_or(false) {
                    out.push((p, pkg.to_string()));
                }
            }
        }
    }
    push_dir(root.join("connectors"), "default", &mut out);
    for dir in package_folders(root) {
        let pkg = package_name(&dir);
        // a package of the root's name is refused, and has no connector
        if pkg != ROOT_PACKAGE {
            push_dir(dir.join("connectors"), &pkg, &mut out);
        }
    }
    out.sort();
    out
}

/// The business surface of every flow, read from the source that runs, and
/// of every service and connector. An error in a cluster whose versions are
/// not read yet.
pub(crate) fn surface_json(root: &Path) -> Result<Value, String> {
    versions::answers()?;
    let mut entries: Vec<Value> = Vec::new();
    for (path, pkg) in vjs_files(root) {
        let Ok(flow) = versions::running(root, &path) else { continue };
        let (src, Ok(prog)) = (&flow.src, &flow.prog) else { continue };
        let is_service = path
            .parent()
            .and_then(|p| p.file_name())
            .map(|f| f == "services")
            .unwrap_or(false);
        let first = entries.len();
        for e in &prog.surface {
            entries.push(json!({
                "file": path.display().to_string(),
                "doc": vjs::literal_doc(src, e.value_span.0),
                "name": e.name,
                "kind": vjs_kind_of(&e.name, &e.value),
                "value": e.value,
                "list": e.value.is_array(),
                "lang": "vjs",
                "pkg": pkg,
                "service": is_service,
            }));
            if let Some(entry) = entries.last_mut() {
                say_from(entry, prog, &e.name);
            }
        }
        // ensure a card exists even without surface entries
        if entries
            .iter()
            .all(|v| v["file"].as_str() != Some(&path.display().to_string()))
        {
            entries.push(json!({
                "file": path.display().to_string(),
                "name": "",
                "kind": "none",
                "value": Value::Null,
                "lang": "vjs",
                "pkg": pkg,
                "service": is_service,
            }));
        }
        // what a change typed on these entries is written over
        let hash = json!(file_hash(src));
        entries[first..].iter_mut().for_each(|entry| entry["hash"] = hash.clone());
        if !is_service {
            let (version, waits) = (flow.version.as_ref(), flow.waits.as_ref());
            entries[first..].iter_mut().for_each(|entry| say_version(entry, version, waits));
        }
    }
    // connector manifests get cards too: their literal config IS a business
    // surface (edited with the same set_literal machinery, applied directly)
    for (path, pkg) in connector_files(root) {
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let Some(driver) = prog.driver.clone() else { continue };
        let driver_kind = connectors::driver_for(&driver)
            .map(|d| d.kind())
            .unwrap_or("unknown");
        let base = json!({
            "file": path.display().to_string(),
            "lang": "vjs",
            "pkg": pkg,
            "service": false,
            "connector": true,
            "driver": driver,
            "driver_kind": driver_kind,
            "hash": file_hash(&src),
        });
        let mut pushed = false;
        for e in &prog.surface {
            let mut v = base.clone();
            let o = v.as_object_mut().unwrap();
            o.insert("name".into(), json!(e.name));
            o.insert("doc".into(), json!(vjs::literal_doc(&src, e.value_span.0)));
            o.insert("kind".into(), json!(vjs_kind_of(&e.name, &e.value)));
            o.insert("value".into(), e.value.clone());
            o.insert("list".into(), json!(e.value.is_array()));
            say_from(&mut v, &prog, &e.name);
            entries.push(v);
            pushed = true;
        }
        if !pushed {
            let mut v = base.clone();
            let o = v.as_object_mut().unwrap();
            o.insert("name".into(), json!(""));
            o.insert("kind".into(), json!("none"));
            o.insert("value".into(), Value::Null);
            entries.push(v);
        }
    }
    Ok(Value::Array(entries))
}

pub(crate) fn graph_json(root: &Path) -> Result<Value, String> {
    versions::answers()?;
    Ok(graph_of(root, |path| versions::running(root, path)))
}

/// The graph of the sources `read` gives.
fn graph_of(root: &Path, read: impl Fn(&Path) -> Result<Arc<versions::Running>, String>) -> Value {
    let mut flows: Vec<Value> = Vec::new();
    let mut services: Vec<Value> = Vec::new();
    let connectors: Vec<Value> = connector_graph(root);
    for (path, pkg) in vjs_files(root) {
        let Ok(flow) = read(&path) else { continue };
        let Ok(prog) = &flow.prog else { continue };
        let stem = path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        let is_service = path
            .parent()
            .and_then(|p| p.file_name())
            .map(|f| f == "services")
            .unwrap_or(false);
        let entry = json!({
            "file": path.display().to_string(),
            "name": if pkg == "default" { stem.clone() } else { format!("{pkg}:{stem}") },
            "sources": prog.source.clone().map(|s| vec![s]).unwrap_or_default(),
            "emits": prog.emit_subjects,
            "invokes": prog.invokes,
            "lang": "vjs",
            "pkg": pkg,
        });
        if is_service {
            services.push(entry);
        } else {
            flows.push(entry);
        }
    }
    json!({ "flows": flows, "services": services, "connectors": connectors })
}

/// The subjects the code under the root declares, as written: the flows'
/// sources and literal emits, the services' emits, the connectors' subjects.
pub(crate) fn declared_subjects(root: &Path) -> Vec<String> {
    // what the code declares: the files, not the versions
    let graph = graph_of(root, versions::on_file);
    let mut out = Vec::new();
    for group in ["flows", "services", "connectors"] {
        for unit in graph[group].as_array().into_iter().flatten() {
            for key in ["sources", "emits", "subjects_in", "subjects_out"] {
                let named = unit[key].as_array().into_iter().flatten().filter_map(Value::as_str);
                out.extend(named.map(str::to_string));
            }
        }
    }
    out
}

/// The rules-view projection of a flow (ADR-0019): its top-level if/elif/else
/// arms as faithful sentences or verbatim-raw blocks, plus the source file (so
/// the panel can edit the inline literals through the existing surface loop).
pub(crate) fn rules_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    let (src, prog) = (&flow.src, flow.prog.clone()?);
    let rules = vjs::flow_rules(&prog, src, &prog.surface);
    Ok(json!({"file": file, "rules": rules}).to_string())
}

/// A flow as its page shows it: what it reads from its event, each value it
/// computes and from what, what it checks (the rules-view), where it sends,
/// and the comment each business literal carries. Derived from the code,
/// read-only: the panel changes literals through the surface.
pub(crate) fn shape_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    let (src, prog) = (&flow.src, flow.prog.clone()?);
    // what each service invoked as a statement makes, resolved as a run would
    // resolve it: a call inside an expression merges nothing into the pipeline
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(root, &path));
    let services: Vec<(String, Vec<String>)> = prog
        .statement_invokes()
        .into_iter()
        .filter_map(|name| engine.service_makes(name).ok().map(|made| (name.to_string(), made)))
        .collect();
    let mut shape = vjs::flow_shape(&prog, src, &services);
    shape["file"] = json!(file);
    shape["source"] = json!(prog.source);
    shape["rules"] = Value::Array(vjs::flow_rules(&prog, src, &prog.surface));
    Ok(shape.to_string())
}

pub(crate) fn preview_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    let prog = flow.prog.clone()?;
    let fixture = fixture_path_for(&path);
    if !fixture.exists() {
        return Ok(json!({"fixture": null, "entries": {}, "emits": [], "respond": null, "error": null}).to_string());
    }
    let event: Value = serde_json::from_str(
        &fs::read_to_string(&fixture).map_err(|e| e.to_string())?,
    )
    .map_err(|e| format!("fixture: {e}"))?;
    // package context: services resolve relative to the file's package
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(root, &path));
    // a fixture is an event that arrives now, and the answer says when
    engine.arrived(Some(now_millis()));
    // a fixture is an event: the envelope it is given is an empty one
    let (emits, respond, error, pipeline) = match vjs::run_with(&prog, &event, envelope_given(&prog, None, true), &mut engine) {
        Ok(ctx) => {
            let (emits, respond) = (ctx.shown_emits(), ctx.shown_answer());
            let mut vars = ctx.vars.clone();
            vars.remove("event");
            vars.remove("envelope");
            (emits, respond, Value::Null, Value::Object(vars))
        }
        // no room for it among the runs: there is no preview to show
        Err(e) if budget::crowded() => return Err(e),
        Err(e) => (vec![], None, Value::String(e), Value::Null),
    };
    let mut answer = json!({
        "fixture": fixture.display().to_string(),
        "input": event,
        "entries": {},
        "emits": emits,
        "respond": respond,
        "pipeline": pipeline,
        "error": error,
        "invokes": prog.invokes,
    });
    if let Some(at) = engine.received_read() {
        answer["received"] = vjs::instant_text(at)?.into();
    }
    Ok(answer.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_preview_and_a_shown_run_say_what_an_api_flow_answers() {
        let root = std::env::temp_dir().join(format!("vejas-answer-{}", std::process::id()));
        let flows = root.join("flows");
        fs::create_dir_all(flows.join("fixtures")).unwrap();
        fs::write(flows.join("fixtures/a.json"), "{}").unwrap();
        let preview = |src: &str| -> Value {
            fs::write(flows.join("a.vjs"), src).unwrap();
            serde_json::from_str(&preview_json(&root, "flows/a.vjs").unwrap()).unwrap()
        };
        let answer = json!({"status": 200, "body": {"id": 1}});
        assert_eq!(preview("api \"GET /a\"\nrespond 200, {id: 1}\n")["respond"], answer);
        let shown = run_flow_on_input(&root, "flows/a.vjs", &json!({}), None, 0).unwrap();
        assert_eq!(shown.respond, Some(answer.clone()));
        // a golden case captured from an event of the flow holds it
        let unit = flow_proc_name(&root, &flows.join("a.vjs"));
        record_trace(&unit, "api", true, None, vec![], "{}".into(), Some(processed(json!({}))), None, None);
        let seq = ring().unit(&unit).last().unwrap().seq;
        let saved = golden_from_event(&root, &unit, seq, None).map_err(|_| "no case").unwrap();
        let case = fs::read_to_string(root.join("tests/vjs").join(saved["case"].as_str().unwrap())).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&case).unwrap()["expect_respond"], answer);
        // a run that fails answers nothing, and neither does one that only emits
        assert_eq!(preview("api \"GET /a\"\nrespond 200, {}\nx = 1 / 0\n")["respond"], Value::Null);
        assert_eq!(preview("api \"GET /a\"\nemit \"vx.a\", {}\n")["respond"], Value::Null);
        fs::remove_dir_all(&root).unwrap();
    }
}
