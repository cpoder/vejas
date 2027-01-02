//! The files of units: paths, fixtures, writes, promotes, rollbacks and refusals.

use super::*;
use crate::configured;
use std::collections::BTreeSet;

/// A unit's file as traces and the panel name it: relative to the project
/// root when it is under it.
pub(crate) fn relative_to(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).display().to_string()
}

/// Whether `inner`, a path relative to the root, names a file in `dir/` or in
/// a package's `dir/`: `<dir>/<file>` or `packages/<pkg>/<dir>/<file>`, plain
/// components only.
pub(crate) fn in_unit_dir(inner: &Path, dir: &str) -> bool {
    use std::path::Component;
    let parts: Option<Vec<&std::ffi::OsStr>> = inner
        .components()
        .map(|c| match c {
            Component::Normal(part) => Some(part),
            _ => None,
        })
        .collect();
    let is = |part: &std::ffi::OsStr, name: &str| part == std::ffi::OsStr::new(name);
    match parts.as_deref() {
        Some([d, _file]) => is(d, dir),
        Some([packages, _pkg, d, _file]) => is(packages, "packages") && is(d, dir),
        _ => false,
    }
}

/// A flow's file, as `scan_all` runs one: `flows/<name>.vjs` or
/// `packages/<pkg>/flows/<name>.vjs` of an enabled package, a name that does
/// not start with `_`, under the path guard.
pub(crate) fn flow_file(root: &Path, rel: &str) -> Option<PathBuf> {
    let path = guard_path(root, rel)?;
    let inner = path.strip_prefix(root).ok()?;
    let name = inner.file_name()?.to_str()?;
    let flow = in_unit_dir(inner, "flows") && name.ends_with(".vjs") && !name.starts_with('_');
    (flow && package_runs(root, inner)).then_some(path)
}

/// Whether the package a path from the root lies in runs, as `scan_all`
/// decides it (`package_enabled`). A path outside `packages/` is in none.
pub(crate) fn package_runs(root: &Path, inner: &Path) -> bool {
    package_in(inner).is_none_or(|pkg| package_enabled(&root.join("packages").join(pkg)))
}

/// A unit's path from the root, `/` between its parts: the name an overlay's
/// key is made from (`versions::key_for`), the same on every instance whatever
/// its root.
pub(crate) fn unit_rel(root: &Path, path: &Path) -> Option<String> {
    let parts: Option<Vec<&str>> = path
        .strip_prefix(root)
        .ok()?
        .components()
        .map(|c| match c {
            std::path::Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();
    Some(parts?.join("/"))
}

/// A file under the root as a reader is shown it: a flow's, the source that
/// runs (`versions::effective`); any other, the file.
pub(crate) fn shown_source(root: &Path, path: &Path) -> Result<String, String> {
    let rel = unit_rel(root, path).ok_or("path not allowed")?;
    versions::effective(root, &rel).map(|effective| effective.source)
}

/// A service's file, as the engine reads one: `services/<name>.vjs` or
/// `packages/<pkg>/services/<name>.vjs`, under the path guard.
pub(crate) fn service_path(root: &Path, rel: &str) -> Option<PathBuf> {
    let path = guard_path(root, rel)?;
    let inner = path.strip_prefix(root).ok()?;
    let name = inner.file_name()?.to_str()?;
    (in_unit_dir(inner, "services") && name.ends_with(".vjs")).then_some(path)
}

/// The drivers whose declarations a proposal may change (ADR-0024, amended
/// 2026-12-03). A driver decides what a unit reaches and with which
/// credentials, so a file that declares one, a connector's manifest or an
/// answering service (ADR-0032), changes in the repository. None opts in: a
/// driver stays closed until it is named here.
pub(crate) const PROPOSABLE_DRIVERS: &[&str] = &[];

/// Why a proposal may not take a source: it declares a driver that has not
/// opted in (`PROPOSABLE_DRIVERS`).
pub(crate) fn driver_refusal(file: &str, src: &str) -> Result<(), String> {
    let closed = declared_drivers(src).into_iter().find(|driver| !PROPOSABLE_DRIVERS.contains(&driver.as_str()));
    match closed {
        Some(driver) => Err(format!(
            "{file} declares the driver {driver:?}: a file that declares a driver changes in the \
             repository, not through a proposal (ADR-0024)"
        )),
        None => Ok(()),
    }
}

/// The drivers a source declares. A source the parser refuses still declares
/// what it writes: each word `driver` followed by a text in quotes.
fn declared_drivers(src: &str) -> Vec<String> {
    if let Ok(program) = vjs::parse(src) {
        return program.driver.into_iter().collect();
    }
    let of_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    src.match_indices("driver")
        .filter(|&(at, _)| !src[..at].ends_with(of_word))
        .filter_map(|(at, word)| src[at + word.len()..].trim_start().strip_prefix('"'))
        .map(|text| text.split(['"', '\n', '\r']).next().unwrap_or_default().to_string())
        .collect()
}

/// The file of a flow whose effective source is read, and its path from the
/// root: time travel and the canary take a flow's file and refuse any other
/// (ADR-0021). A fixture or a service named like a flow used to be read as
/// that flow, deleting its promoted version.
pub(crate) fn flow_source(root: &Path, file: &str, what: &str) -> Result<(PathBuf, String), String> {
    let refused = || {
        format!(
            "{file} is not a flow: {what} takes a flow's file, flows/<name>.vjs or \
             packages/<pkg>/flows/<name>.vjs of an enabled package"
        )
    };
    let path = flow_file(root, file).ok_or_else(refused)?;
    let rel = unit_rel(root, &path).ok_or_else(refused)?;
    Ok((path, rel))
}

/// In a cluster a promotion is a version overlay (ADR-0021), and only a flow's
/// supervisor reads one. The engine reads a service from its file and a
/// connector reads its manifest, so an overlay of either would change nothing
/// that runs while the queue and the audit said it had.
pub(crate) fn overlay_refusal(root: &Path, file: &str) -> Result<(), String> {
    if flow_file(root, file).is_some() {
        return Ok(());
    }
    Err(format!(
        "clustered: {file} is not a flow (flows/ or an enabled package's flows/), and in a cluster \
         a promotion is a version overlay that only a flow reads. The engine reads a service from its file, and a connector reads its \
         manifest, so this promotion would change nothing that runs. Change it through git \
         (ADR-0020)."
    ))
}

/// A file as its unit would load it: why `text` is refused as the file at
/// `path` of the project `root`, or the warnings it loads with. Every door
/// that writes a file asks before it writes. It needs no bus and no secret.
pub(crate) fn checked(root: &Path, path: &Path, text: &str) -> Result<Vec<String>, String> {
    if let Some(name) = path.strip_prefix(root).ok().and_then(environment_of) {
        return checked_environment(root, name, text).map(|()| Vec::new());
    }
    match path.extension().and_then(|ext| ext.to_str()) {
        Some("vpl") => check_detect(text),
        Some("json") => checked_alone(path, text).map(|()| Vec::new()),
        _ => checked_script(root, path, text),
    }
}

/// The environment whose file `inner`, a path from the root, is:
/// `environments/<name>.json`.
pub(crate) fn environment_of(inner: &Path) -> Option<&str> {
    use std::path::Component;
    let mut parts = inner.components();
    let (Some(Component::Normal(folder)), Some(Component::Normal(file)), None) = (parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let name = file.to_str()?.strip_suffix(".json")?;
    (folder == std::ffi::OsStr::new(configured::FOLDER) && configured::is_name(name)).then_some(name)
}

/// An environment's file: it reads as one, and for the environment that runs,
/// no script of the project is refused with it that loads without.
fn checked_environment(root: &Path, name: &str, text: &str) -> Result<(), String> {
    let runs = configured::current();
    let written = std::sync::Arc::new(runs.with_text(name, text)?);
    if name != runs.name() {
        return Ok(());
    }
    for path in scripts_of_the_environment(root) {
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let load = || script_alone(&path, &src).map(drop);
        if let Err(why) = configured::under(&written, load) {
            if configured::under(&runs, load).is_ok() {
                return Err(format!("{}: {why}", relative_to(root, &path)));
            }
        }
    }
    Ok(())
}

/// The scripts of the project that read a value of the environment.
fn scripts_of_the_environment(root: &Path) -> BTreeSet<PathBuf> {
    let units = vjs_files(root).into_iter().chain(connector_files(root)).map(|(path, _)| path);
    let manifests = package_folders(root).map(|dir| dir.join("package.vjs"));
    let reads = |path: &PathBuf| {
        fs::read_to_string(path).is_ok_and(|src| !configured::names_read(&src).is_empty())
    };
    units.chain(manifests).filter(reads).collect()
}

/// `checked`, short of what the file asks of the others of its project.
pub(crate) fn checked_alone(path: &Path, text: &str) -> Result<(), String> {
    match path.extension().and_then(|ext| ext.to_str()) {
        Some("vpl") => check_detect(text).map(drop),
        Some("json") => serde_json::from_str::<Value>(text).map(drop).map_err(|e| format!("invalid JSON: {e}")),
        _ => script_alone(path, text).map(drop),
    }
}

/// The program of a script, once it parses and gives what is read of it when
/// it is a manifest, a connector's or a package's.
fn script_alone(path: &Path, src: &str) -> Result<vjs::Program, String> {
    let prog = vjs::parse(src)?;
    crate::connectors::manifest::check(&prog)?;
    if is_package_manifest(path) {
        manifest_of(&prog)?;
    }
    Ok(prog)
}

/// Whether `path` is the `package.vjs` of a package: a unit may have that name.
fn is_package_manifest(path: &Path) -> bool {
    let of_units = |dir: &std::ffi::OsStr| ["flows", "services", "connectors"].iter().any(|units| dir == *units);
    path.file_name().is_some_and(|name| name == "package.vjs")
        && !path.parent().and_then(Path::file_name).is_some_and(of_units)
}

/// `checked`, of a script: a flow, a service, a connector or a `package.vjs`.
pub(crate) fn checked_script(root: &Path, path: &Path, src: &str) -> Result<Vec<String>, String> {
    let prog = script_alone(path, src)?;
    let pkg = pkg_of_path(root, path);
    // the arguments of its invokes, against the services of its project
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg.clone());
    let problems = engine.check_invokes(&prog);
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    // what its emits set, against the sinks of its project (ADR-0043)
    refuse_what_no_sink_carries(&prog, root, &pkg)?;
    let kept = engine.kept_constants(&prog);
    let written = credential_warnings(&prog);
    Ok([prog.warnings, kept, written].concat())
}

/// `checked`, of `after`, which an edit of the literal `name` made of
/// `before`. What was wrong in the file already does not refuse the edit,
/// unless it is in the manifest's value the edit gives: two wrong values are
/// put right one after the other. A `package.vjs` has two values in all: an
/// edit leaves it right or is refused.
pub(crate) fn checked_edit(root: &Path, path: &Path, before: &str, after: &str, name: &str) -> Result<(), String> {
    let Err(why) = checked(root, path, after) else { return Ok(()) };
    if is_package_manifest(path) || checked(root, path, before).is_ok() {
        return Err(why);
    }
    crate::connectors::manifest::check_edit(before, after, name)
}

/// Each text that `prog` writes out under a name that ends as a credential's
/// does (ADR-0017), and each private key in PEM, whatever its name.
fn credentials_written(prog: &vjs::Program) -> Vec<vjs::WrittenText> {
    let mut written = prog.written_texts();
    let credential = |w: &vjs::WrittenText| secrets::names_a_credential(&w.name) || w.text.contains("PRIVATE KEY-----");
    written.retain(|w| !w.text.is_empty() && credential(w));
    written
}

/// Letters and `_`, two digits at most at the end, 32 characters at most: a
/// word of a configuration (`oauth2`, `userPassword`), which is no reason to
/// refuse a file.
pub(crate) fn plain_word(text: &str) -> bool {
    let word = text.trim_end_matches(|c: char| c.is_ascii_digit());
    text.len() <= 32
        && !word.is_empty()
        && text.len() - word.len() <= 2
        && word.chars().all(|c| c.is_ascii_alphabetic() || c == '_')
}

/// What is said of one, never with its value. No name stands before a `=` or a
/// `:`, which the masks would read as a pair.
fn credential_words(written: &vjs::WrittenText) -> String {
    let what = if plain_word(&written.text) {
        "holds a text: if it is a credential,"
    } else {
        "reads as a credential, and a file never holds one:"
    };
    format!(
        "{} {what} store it (POST /secrets/set, vejas_set_secret) and give secret(\"path/key\") in its place",
        written.at
    )
}

/// The warnings of a script that is loaded as it is: what runs goes on.
pub(crate) fn credential_warnings(prog: &vjs::Program) -> Vec<String> {
    credentials_written(prog).iter().map(credential_words).collect()
}

/// [`credential_warnings`], in the answer of a door that took the file.
fn warned(mut answer: Value, src: &str) -> Value {
    let warnings = vjs::parse(src).map(|prog| credential_warnings(&prog)).unwrap_or_default();
    if !warnings.is_empty() {
        answer["warnings"] = json!(warnings);
    }
    answer
}

/// Refuses what is written out and is no plain word.
fn refused(written: &[vjs::WrittenText]) -> Result<(), String> {
    let why: Vec<String> = written.iter().filter(|w| !plain_word(&w.text)).map(credential_words).collect();
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("\n"))
    }
}

/// Why a door writes no file that holds `src`, a script: a credential is given
/// by `secret()`.
pub(crate) fn no_credential(src: &str) -> Result<(), String> {
    refused(&credentials_written(&vjs::parse(src)?))
}

/// [`no_credential`], of a change of a file that says `before`: what it held
/// already does not refuse it.
pub(crate) fn no_new_credential(before: &str, after: &str) -> Result<(), String> {
    let mut held = vjs::parse(before).map(|prog| credentials_written(&prog)).unwrap_or_default();
    let mut new = credentials_written(&vjs::parse(after)?);
    new.retain(|w| match held.iter().position(|h| h.at == w.at && h.text == w.text) {
        Some(n) => {
            held.swap_remove(n);
            false
        }
        None => true,
    });
    refused(&new)
}

/// The hash by which a file is known to the one who read it (`GET /file`), and
/// by which the audit names what a write replaced and made.
pub(crate) fn file_hash(text: &str) -> String {
    review::sha256_hex(text)
}

/// That there is a file at `path`, else why not (404 at the doors).
pub(crate) fn there(root: &Path, path: &Path) -> Result<(), String> {
    match path.is_file() {
        true => Ok(()),
        false => Err(format!("there is no {}", relative_to(root, path))),
    }
}

/// A change made over what was read: `baseline` is the hash of the text the
/// caller was given, when it names one. 409 when the file says something else
/// now, with its hash. The caller holds the file's `decision_lock`.
pub(crate) fn still_as_read(root: &Path, path: &Path, baseline: Option<&Value>) -> Result<(), Refused> {
    if baseline.is_none() {
        return Ok(());
    }
    let now = if path.exists() { file_hash(&shown_source(root, path)?) } else { String::new() };
    as_read(baseline, now)
}

/// [`still_as_read`], of a text already read: `now` is its hash.
fn as_read(baseline: Option<&Value>, now: String) -> Result<(), Refused> {
    let Some(baseline) = baseline else { return Ok(()) };
    if baseline.as_str().ok_or("`baseline` is wanted, as a text")? == now {
        return Ok(());
    }
    Err(Refused(409, json!({"error": "the file has changed since it was read", "hash": now}).to_string()))
}

/// The kinds of the audit records of a write of a whole file: through the file
/// routes and tools, by a generation, a provisioning, an approved version.
pub(crate) const FILE_WRITTEN: &str = "file-written";
pub(crate) const FILE_GENERATED: &str = "file-generated";
pub(crate) const PROVISIONED: &str = "provisioned";
pub(crate) const VERSION_APPLIED: &str = "version-applied";
pub(crate) const WHOLE_WRITES: [&str; 4] = [FILE_WRITTEN, FILE_GENERATED, PROVISIONED, VERSION_APPLIED];

/// A whole file written by `/file/set` or `vejas_write_flow`, at a path
/// `guard_path` gave: over what was read, checked, recorded, then reloaded.
pub(crate) fn write_file(
    registry: &Registry,
    root: &Path,
    path: &Path,
    text: &str,
    baseline: Option<&Value>,
    actor: &str,
) -> Result<Value, Refused> {
    if path.extension().is_some_and(|ext| ext == "vjs") {
        code_within("the content", text)?;
    }
    let (warnings, writing) = {
        let lock = decision_lock(root, &relative_to(root, path));
        let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        still_as_read(root, path, baseline)?;
        let warnings = checked(root, path, text)?;
        if path.extension().is_some_and(|ext| ext == "vjs") {
            // the file as it is, "" when there is none
            no_new_credential(&fs::read_to_string(path).unwrap_or_default(), text)?;
        }
        // what is wrong in the request is said first, the state of the disk
        // last; the file's own text is replaced, so its own unit may wait
        outside_the_root_package(root, path)?;
        let mut replaced = vec![path.to_path_buf()];
        // a value's file replaces the units that read a value
        if path.strip_prefix(root).ok().and_then(environment_of).is_some() {
            replaced.extend(scripts_of_the_environment(root));
        }
        let own = own_units(registry, root, &replaced);
        let writing = refuse_unreloaded(registry, root, vec![path.to_path_buf()], |name| !own.contains(name))?;
        write_recorded(root, path, text, FILE_WRITTEN, actor)?;
        (warnings, writing)
    };
    let (_, started, stopped) = reload(registry, root);
    drop(writing);
    let mut answer = json!({"ok": true, "started": started, "stopped": stopped, "hash": file_hash(text)});
    if !warnings.is_empty() {
        answer["warnings"] = json!(warnings);
    }
    crate::connectors::say_turns(&mut answer, text);
    say_whether_it_runs(registry, root, path, &mut answer);
    Ok(answer)
}

/// Write a file that `guard_path` gave (`write_unit`) and leave the audit's
/// record of it. The caller holds the file's `decision_lock`.
pub(crate) fn write_recorded(root: &Path, path: &Path, text: &str, kind: &str, actor: &str) -> Result<(), Refused> {
    let before = fs::read_to_string(path).ok();
    write_unit(root, path, text)?;
    record_write(root, kind, path, actor, before.as_deref(), text);
    Ok(())
}

/// The audit's record of a write of a file (ADR-0018): which file, by whom,
/// the SHA-256 of what was there and of what is, its size. Never the text.
pub(crate) fn record_write(root: &Path, kind: &str, path: &Path, actor: &str, before: Option<&str>, after: &str) {
    let unit = flow_proc_name(root, path);
    record_door(&unit, &json!({
        "ts": now_secs(), "actor": actor, "kind": kind, "unit": unit, "file": relative_to(root, path),
        "sha256_before": before.map(file_hash), "sha256_after": file_hash(after), "bytes": after.len(),
    }));
}

/// The audit's record of a secret written: its name alone.
pub(crate) fn record_secret(reference: &str, actor: &str) {
    record_door("secrets", &json!({"ts": now_secs(), "actor": actor, "kind": "secret-set", "name": reference}));
}

/// Append the record of what a door wrote. Best effort, as a live promote: the
/// write stands, and a record the audit does not take is logged.
fn record_door(unit: &str, record: &Value) {
    let written = bus::connect(&vejas_connector::bus_url!())
        .map_err(|e| format!("NATS unreachable: {e}"))
        .and_then(|bus| connectors::to_audit(&bus.jetstream(), unit, record));
    if let Err(e) = written {
        audit_unwritten(unit, record, &e);
    }
}

/// The log's line for a record the audit did not take.
pub(crate) fn audit_unwritten(unit: &str, record: &Value, why: &str) {
    eprintln!("[vejas] audit: the {} record of {unit} was not written: {why}", record["kind"].as_str().unwrap_or("?"));
}

/// What a door that changes a value, or tries a change, takes: the fields it
/// reads. A door that reads `value` wants it.
pub(crate) const SET_FIELDS: &[&str] = &["file", "name", "key", "value"];
/// A value made live may say over which text it was typed.
pub(crate) const LIVE_FIELDS: &[&str] = &["file", "name", "key", "value", "baseline"];
pub(crate) const REPLAY_FIELDS: &[&str] = &["file", "name", "key", "value", "n"];
pub(crate) const ROLLBACK_FIELDS: &[&str] = &["file", "name", "key"];

pub(crate) struct Edit<'a> {
    pub(crate) file: &'a str,
    pub(crate) name: &'a str,
    pub(crate) key: Option<&'a str>,
    /// Null where the door reads none.
    pub(crate) value: &'a Value,
    pub(crate) baseline: Option<&'a Value>,
}

/// The one reading of such a request. Nothing in it is passed over: a field
/// that the door does not read is refused by name, and so is one it wants and
/// does not find. A `value` written as null is a value.
pub(crate) fn edit_of<'a>(body: &'a Value, fields: &[&str]) -> Result<Edit<'a>, String> {
    let given = only_fields(body, fields)?;
    let text = |field: &str| {
        given.get(field).and_then(Value::as_str).ok_or_else(|| format!("`{field}` is wanted, as a text"))
    };
    let value = match given.get("value") {
        Some(value) => value,
        None if fields.contains(&"value") => return Err("`value` is wanted (null is a value)".into()),
        None => &Value::Null,
    };
    let (key, baseline) = (vjs::edit_key(&body["key"])?, given.get("baseline"));
    Ok(Edit { file: text("file")?, name: text("name")?, key, value, baseline })
}

/// The fields of a request that changes something, none passed over: another
/// than `fields` is refused by name.
pub(crate) fn only_fields<'a>(body: &'a Value, fields: &[&str]) -> Result<&'a serde_json::Map<String, Value>, String> {
    let read = fields.join(", ");
    let given = body.as_object().ok_or_else(|| format!("an object is wanted, with the fields {read}"))?;
    match given.keys().find(|field| !fields.contains(&field.as_str())) {
        Some(other) => {
            let other: String = other.chars().take(64).collect();
            Err(format!("`{other}` is not a field here (the fields are {read})"))
        }
        None => Ok(given),
    }
}

/// How many events a check replays: 20 when `n` is not given, else the whole
/// number above 0 it gives.
pub(crate) fn replay_count(body: &Value) -> Result<usize, String> {
    match body.get("n") {
        None => Ok(20),
        Some(n) => match n.as_u64() {
            Some(n) if n > 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX)),
            _ => Err("`n` is a whole number above 0".into()),
        },
    }
}

/// A write of one literal made directly, from the panel or a tool: a version
/// in a cluster, and without one when the flow runs a version, as an approval
/// does, so that what is edited is what is shown. Otherwise the file, which is
/// then reloaded.
pub(crate) fn set_literal_now(
    registry: &Registry,
    root: &Path,
    file: &str,
    name: &str,
    key: Option<&str>,
    value: &Value,
    baseline: Option<&Value>,
    actor: &str,
) -> Result<Value, Refused> {
    let mut answer = set_literal_held(registry, root, file, name, key, value, baseline, actor)?;
    // nothing is waited for under the file's lock, nor when nothing was written
    if answer["unchanged"] != true {
        if let Some(path) = guard_path(root, file) {
            say_whether_it_runs(registry, root, &path, &mut answer);
        }
    }
    Ok(answer)
}

/// [`set_literal_now`], under the lock of the file.
#[allow(clippy::too_many_arguments)]
fn set_literal_held(
    registry: &Registry,
    root: &Path,
    file: &str,
    name: &str,
    key: Option<&str>,
    value: &Value,
    baseline: Option<&Value>,
    actor: &str,
) -> Result<Value, Refused> {
    // one change of a file at a time on this instance
    let lock = decision_lock(root, file);
    let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if cluster::clustered() || flow_runs_version(root, file) {
        return promote_version(registry, root, file, name, key, value, baseline, actor);
    }
    let path = guard_path(root, file).ok_or_else(|| Refused(400, "path not allowed".into()))?;
    outside_the_root_package(root, &path)?;
    there(root, &path).map_err(|why| Refused(404, why))?;
    let _writing = refuse_unreloaded(registry, root, vec![path.clone()], |_| true)?;
    let src = fs::read_to_string(&path).map_err(|e| Refused(500, e.to_string()))?;
    as_read(baseline, file_hash(&src))?;
    let before = vjs::get_literal(&src, name, key);
    let new_src = vjs::set_literal(&src, name, key, value)?;
    if new_src == src {
        return Ok(unchanged());
    }
    let key = vjs::audit_key(&src, name, key);
    code_within("the patched flow", &new_src)?;
    no_new_credential(&src, &new_src)?;
    checked_edit(root, &path, &src, &new_src, name)?;
    let rel = unit_rel(root, &path).ok_or("path not allowed")?;
    evict_before_a_value(registry, root, &path);
    write_whole(&path, &new_src).map_err(|e| Refused(500, e))?;
    let pair = paired(&new_src, name, key.as_str());
    let promote = Promote { file: &rel, name, key: &key, before: before.as_ref(), after: value, actor, parent: None, takes_back: None, pair };
    record_promote(root, &promote, None);
    let _ = reload(registry, root);
    Ok(warned(json!({"ok": true, "file": file, "name": name, "key": key}), &new_src))
}

/// The answer to an edit whose value is there already: nothing was written.
fn unchanged() -> Value {
    json!({"ok": true, "unchanged": true})
}

/// `versions::runs_version` for the flow's file as it is.
fn flow_runs_version(root: &Path, file: &str) -> bool {
    let Some(path) = flow_file(root, file) else { return false };
    let (Some(rel), Ok(src)) = (unit_rel(root, &path), fs::read_to_string(&path)) else { return false };
    let url = vejas_connector::bus_url!();
    let store = bus::connect(&url)
        .map_err(|e| e.to_string())
        .and_then(|bus| versions::open_store(&bus.jetstream()));
    versions::runs_version(store.as_ref().map_err(Clone::clone), root, &rel, &src)
}

/// Promote a literal change as a cluster-wide VERSION (ADR-0021) instead of a
/// local file write: compute the new source by applying set_literal to the
/// current EFFECTIVE source (overlay-or-baseline), then publish it to
/// VEJAS_VERSIONS forked from the git baseline hash. Every instance's version
/// watch then hot-reloads the flow. Also records the ADR-0018 audit trail.
fn promote_version(
    registry: &Registry,
    root: &Path,
    file: &str,
    name: &str,
    key: Option<&str>,
    value: &Value,
    baseline_read: Option<&Value>,
    actor: &str,
) -> Result<Value, Refused> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    there(root, &path).map_err(|why| Refused(404, why))?;
    overlay_refusal(root, file)?;
    let rel = unit_rel(root, &path).ok_or("path not allowed")?;
    let baseline = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let unit = flow_proc_name(root, &path);
    // a version is this flow's alone: no other unit is taken with it, and no
    // file is written
    let _writing = refuse_unreloaded(registry, root, Vec::new(), |name| name == unit)?;
    let url = vejas_connector::bus_url!();
    let unwritten = |why: String| Refused(503, format!("the promote wrote nothing: {why}"));
    let js = bus::connect(&url).map_err(|e| unwritten(format!("NATS unreachable: {e}")))?.jetstream();
    let store = versions::open_store(&js).map_err(unwritten)?;
    // current effective source: a prior overlay if valid, else the baseline,
    // and the entry read, which the write expects
    let (current, _, at) = versions::resolve_source_at(&store, &rel, &baseline)
        .map_err(unwritten)?;
    as_read(baseline_read, file_hash(&current))?;
    let before = vjs::get_literal(&current, name, key);
    let new_src = vjs::set_literal(&current, name, key, value)?;
    if new_src == current {
        return Ok(unchanged());
    }
    let key = vjs::audit_key(&current, name, key);
    code_within("the patched flow", &new_src)?;
    no_new_credential(&current, &new_src)?;
    checked_edit(root, &path, &current, &new_src, name)?;
    let parent = versions::hash_content(&baseline);
    let pair = paired(&new_src, name, key.as_str());
    let promote = Promote { file: &rel, name, key: &key, before: before.as_ref(), after: value, actor, parent: Some(&parent), takes_back: None, pair };
    write_version((registry, root), &js, &store, &rel, &unit, &baseline, &new_src, at, &promote)?;
    record_promote(root, &promote, None);
    Ok(warned(json!({"ok": true, "versioned": true, "flow": unit, "parent": parent}), &new_src))
}

/// One change of a literal, as the audit is told of it.
pub(crate) struct Promote<'a> {
    /// The flow's path from the root (`unit_rel`), whatever the caller sent:
    /// every instance of a cluster reads it, whatever its own root.
    pub(crate) file: &'a str,
    pub(crate) name: &'a str,
    /// As `vjs::audit_key` gives it: null for the whole constant.
    pub(crate) key: &'a Value,
    /// None where there was no value: the promote added the key.
    pub(crate) before: Option<&'a Value>,
    pub(crate) after: &'a Value,
    pub(crate) actor: &'a str,
    /// The hash of the file a change made as a version was made from, None
    /// for a change of the file.
    pub(crate) parent: Option<&'a str>,
    /// For a rollback, the time of the promote it takes back.
    pub(crate) takes_back: Option<&'a Value>,
    /// `paired`, in the source written: the audit's masks then keep neither value.
    pub(crate) pair: bool,
}

impl Promote<'_> {
    pub(crate) fn record(&self, unit: &str) -> Value {
        let mut record = json!({
            "ts": now_secs(), "actor": self.actor, "unit": unit,
            "file": self.file, "name": self.name, "key": self.key,
            "before": self.before, "after": self.after, "pair": self.pair,
        });
        if self.before.is_none() {
            record["absent"] = json!(true);
        }
        if let Some(parent) = self.parent {
            record["parent"] = json!(parent);
        }
        if let Some(ts) = self.takes_back {
            record["rolled_back_promote_ts"] = ts.clone();
        }
        record
    }
}

/// What a change of a version writes, audited before it writes (ADR-0018,
/// ADR-0045 point 8): a version that lands after its answer was lost, or never
/// came, is named. When the audit refuses the record, nothing is written.
fn intend(js: &bus::JetStream, unit: &str, promote: &Promote, hash: &str, at: Option<u64>) -> Result<(), Refused> {
    let mut intent = promote.record(unit);
    intent["kind"] = json!(PROMOTE_INTENT);
    intent["version"] = json!(hash);
    intent["version_at"] = json!(at);
    connectors::to_audit(js, unit, &intent).map_err(|e| {
        let Promote { name, file, .. } = promote;
        eprintln!("[vejas] promote of {name} in {file}: the audit refused its record ({e}): nothing was written");
        Refused(503, format!("the promote wrote nothing: the audit refused its record ({e})"))
    })
}

/// Write `source` as the version of the flow's file `rel`, over the entry
/// read at `at`.
#[allow(clippy::too_many_arguments)]
fn write_version(
    (registry, root): (&Registry, &Path),
    js: &bus::JetStream,
    store: &bus::Kv,
    rel: &str,
    unit: &str,
    baseline: &str,
    source: &str,
    at: Option<u64>,
    promote: &Promote,
) -> Result<(), Refused> {
    // overlays always fork from the GIT baseline, so a deploy that moves the
    // baseline evicts the whole overlay chain. A stale overlay is replaced
    // here, and stays in the bucket's history.
    let parent = versions::hash_content(baseline);
    // over the entry read: of a promote and another write of the flow's
    // version made against one read, on any instance, one is written
    // (ADR-0045 point 6)
    let record = versions::version_record(rel, unit, source, &parent, promote.actor, now_secs());
    intend(js, unit, promote, record["hash"].as_str().unwrap_or("?"), at)?;
    match versions::put_version_if(store, &record, at) {
        Ok(revision) => version_written(registry, root, rel, &record, revision),
        // the version may land still, later: neither refused nor written
        Err(versions::NotWritten::Unanswered(e)) => {
            let Promote { name, file, .. } = promote;
            eprintln!("[vejas] promote of {name} in {file}: {e}");
            return Err(Refused(503, format!(
                "the promote was sent, and {e}. The audit names it ({PROMOTE_INTENT}, version {}): read the \
                 flow's version before promoting again",
                record["hash"].as_str().unwrap_or("?")
            )));
        }
        Err(versions::NotWritten::Refused(e)) => return Err(e.into()),
    }
    Ok(())
}

/// A version of `rel` this instance wrote: its readers have it at once, and
/// its flow starts again on it without waiting for the watch to say so.
pub(crate) fn version_written(registry: &Registry, root: &Path, rel: &str, record: &Value, revision: u64) {
    versions::wrote(rel, record, revision);
    start_on_version(registry, root, &versions::key_for(rel), revision);
}

/// The kind of the audit record a promote writes before its version
/// (`promote_version`): what it means to write, which may never land. A
/// rollback takes back a promote that landed, so it reads past these
/// (`rollback::rolled_back`).
pub(crate) const PROMOTE_INTENT: &str = "promote-intent";

/// One decision on a file at a time (ADR-0024): an approval holds it from the
/// baseline check to the write and the proposal's new status, and the queue's
/// listing holds it to expire a proposal, so that two approvals of one file
/// cannot both pass the check, and none lands between a check and a write.
/// Within this process. It is keyed on the file itself (`real_file`), so that
/// every name of one file, a link's included, takes the same lock.
pub(crate) fn decision_lock(root: &Path, file: &str) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();
    // of a file not written yet, its folder's links followed, as they are
    // once it is there
    let named = |path: PathBuf| {
        let in_dir = || Some(path.parent()?.canonicalize().ok()?.join(path.file_name()?));
        path.canonicalize().ok().or_else(in_dir).unwrap_or_else(|| real_file(&path)).display().to_string()
    };
    let key = guard_path(root, file).map_or_else(|| file.to_string(), named);
    let mut locks = LOCKS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    locks.entry(key).or_default().clone()
}

/// Write a file whole or not at all: the text to a file beside it, then a
/// rename over it, so that no reader sees it half written. It keeps the
/// file's permissions, and a file that they keep from being written is not.
/// A link stays a link: the file it leads to is written, beside itself. Where
/// no file can be put in its place (a folder that takes none, a file that is
/// a mount of its own), the file itself is written. The caller has checked
/// the path (`guard_path`), the file a link leads to included.
pub(crate) fn write_whole(path: &Path, text: &str) -> Result<(), String> {
    use std::io::{ErrorKind, Write as _};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = &real_file(path);
    let name = path.file_name().ok_or("no file name")?.to_string_lossy();
    let there = match fs::OpenOptions::new().write(true).open(path) {
        Ok(file) => Some(file),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => return Err(e.to_string()),
    };
    // not a `.vjs`: nothing reads it as a unit
    let tmp = path.with_file_name(format!(".{name}.{}-{}.tmp", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let written = fs::write(&tmp, text).and_then(|()| match &there {
        Some(file) => fs::set_permissions(&tmp, file.metadata()?.permissions()),
        None => Ok(()),
    });
    let Err(e) = written.and_then(|()| fs::rename(&tmp, path)) else { return Ok(()) };
    let _ = fs::remove_file(&tmp);
    let closed = matches!(
        e.kind(),
        ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem | ErrorKind::ResourceBusy | ErrorKind::CrossesDevices
    );
    match there {
        Some(mut file) if closed => {
            file.write_all(text.as_bytes()).and_then(|()| file.set_len(text.len() as u64)).map_err(|e| e.to_string())
        }
        _ => Err(e.to_string()),
    }
}

/// The hash of the source a proposal's file runs: the baseline it is pinned to.
pub(crate) fn effective_source_hash(
    js: &bus::JetStream,
    root: &Path,
    file: &str,
) -> Result<String, String> {
    proposal_target(js, root, file, cluster::clustered()).map(|target| target.baseline)
}

/// The most bytes of code a call takes: a candidate, or a flow's whole
/// source. A proposal's change is computed from no larger a source.
pub(crate) const CODE_MAX: usize = review::MAX_SOURCE;

/// Whether the entry `key` of the table `name` in `src` is the value of a pair
/// that names a credential, `{name: "DB_PASSWORD", value: …}`: the entry's own
/// name says nothing of it.
pub(crate) fn paired(src: &str, name: &str, key: Option<&str>) -> bool {
    key.is_some_and(record::pair_value) && matches!(vjs::get_literal(src, name, None), Some(Value::Object(table)) if record::pair_named(&table))
}

/// Append a promote that was written to the audit trail (ADR-0018): file,
/// name, key, before → after, actor, ts. Best effort: a record VEJAS_AUDIT
/// does not take here is logged, and the promote stands. On one instance a
/// live promote writes its file first and is never blocked by the audit; git
/// remains the durable trail for repo-deployed changes. In a cluster the
/// promote named its version in the audit before writing it
/// (`promote-intent`, `promote_version`), and wrote nothing when the audit
/// refused that record (ADR-0018, amended 2026-12-04).
pub(crate) fn record_promote(root: &Path, promote: &Promote, kind: Option<&str>) {
    let Some(path) = guard_path(root, promote.file) else { return };
    let unit = flow_proc_name(root, &path);
    let name = promote.name;
    let url = vejas_connector::bus_url!();
    let Ok(bus) = bus::connect(&url) else {
        eprintln!(
            "[vejas] audit: NATS unreachable — live promote of {name} not recorded \
             (git remains the trail for committed changes)"
        );
        return;
    };
    let js = bus.jetstream();
    let mut record = promote.record(&unit);
    if let Some(kind) = kind {
        record["kind"] = json!(kind);
    }
    if let Err(e) = connectors::to_audit(&js, &unit, &record) {
        eprintln!("[vejas] audit: promote of {name} not recorded: {e}");
    }
}

/// Roll a literal back to the value it held before the newest promote that
/// still stands (ADR-0018, `rollback::rolled_back`). A rollback is itself a
/// promote, audited, to that value: a version in a cluster and where the flow
/// runs one, else the file, which is then reloaded.
pub(crate) fn rollback_literal(
    registry: &Registry,
    root: &Path,
    file: &str,
    name: &str,
    key: Option<&str>,
    actor: &str,
) -> Result<Value, Refused> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let rel = unit_rel(root, &path).ok_or("path not allowed")?;
    there(root, &path).map_err(|why| Refused(404, why))?;
    let unit = flow_proc_name(root, &path);
    let versioned = cluster::clustered() || flow_runs_version(root, file);
    if versioned {
        overlay_refusal(root, file)?;
    }
    // one rollback or approval of a file at a time on this instance
    let lock = decision_lock(root, file);
    let held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let written = if versioned { Vec::new() } else { vec![path.clone()] };
    let writing = refuse_unreloaded(registry, root, written, |name| !versioned || name == unit)?;
    let url = vejas_connector::bus_url!();
    let unwritten = |why: String| Refused(503, format!("the rollback wrote nothing: {why}"));
    let js = bus::connect(&url).map_err(|e| unwritten(format!("NATS unreachable: {e}")))?.jetstream();
    let on_file = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    // the version is read before the audit: a rollback made since is then
    // either in the records, or refuses this write
    let (store, runs, overlay, at) = if versioned {
        let store = versions::open_store(&js).map_err(unwritten)?;
        let (runs, outcome, at) = versions::resolve_source_at(&store, &rel, &on_file).map_err(unwritten)?;
        if matches!(outcome, versions::Outcome::Stale { .. }) {
            return Err(Refused(409, format!(
                "the version of {rel} was made from another file than this instance's, and does not run here: \
                 nothing was written. An instance that still has that file can roll it back; if none does, no \
                 instance runs this version, as its file changed: promote the value"
            )));
        }
        (Some(store), runs, matches!(outcome, versions::Outcome::Overlay), at)
    } else {
        (None, on_file.clone(), false, None)
    };
    // one more than are read, to say when there are more
    let records = connectors::audit_recent(&js, &unit, rollback::READ + 1).map_err(unwritten)?;
    let alone = !name_shared(root, &path);
    let of_file = |named: Option<&str>| match named {
        Some(named) => {
            let here = |from_root: &str| guard_path(root, from_root).is_some_and(|path| path.is_file());
            rollback::named_file(named, here).as_deref() == Some(rel.as_str())
        }
        None => alone,
    };
    let asked = rollback::Asked { name, key, of_file: &of_file, on_file: &on_file, runs: &runs, versioned: overlay };
    let back = rollback::rolled_back(&records, &asked)?;
    code_within("the patched flow", &back.source)?;
    checked_edit(root, &path, &runs, &back.source, name)?;
    let after = back.restored.clone().unwrap_or(Value::Null);
    // a rollback of a version is a change made as one, one of the file is not
    let parent = store.is_some().then(|| versions::hash_content(&on_file));
    let audit = vjs::audit_key(&runs, name, key);
    let promote = Promote {
        file: &rel, name, key: &audit, before: back.was.as_ref(), after: &after, actor,
        parent: parent.as_deref(), takes_back: Some(&back.promote_ts),
        // of the value taken out or of the one put back
        pair: paired(&runs, name, key) || paired(&back.source, name, key),
    };
    match &store {
        Some(store) if back.gives_file => {
            intend(&js, &unit, &promote, parent.as_deref().unwrap_or_default(), at)?;
            let gone = versions::withdraw(store, &rel, at.unwrap_or(0))
                .map_err(|e| Refused(503, format!("the rollback is not known to be done: {e}")))?;
            if let Some(revision) = gone {
                start_on_version(registry, root, &versions::key_for(&rel), revision);
            }
        }
        Some(store) => write_version((registry, root), &js, store, &rel, &unit, &on_file, &back.source, at, &promote)?,
        None => {
            evict_before_a_value(registry, root, &path);
            write_whole(&path, &back.source)?
        }
    }
    record_promote(root, &promote, Some(rollback::ROLLED_BACK));
    if store.is_none() {
        let _ = reload(registry, root);
    }
    let mut out = json!({
        "ok": true, "file": file, "name": name, "key": audit,
        "restored": after, "was": back.was,
        "rolled_back_promote_ts": back.promote_ts, "actor": actor,
    });
    if back.restored.is_none() {
        out["removed"] = json!(true);
    }
    if store.is_some() {
        out["versioned"] = json!(true);
    }
    drop((writing, held));
    say_whether_it_runs(registry, root, &path, &mut out);
    Ok(out)
}

/// Whether another file of the workspace gives the unit name `path` gives: an
/// audit record that names no file is then not known to be of this one.
fn name_shared(root: &Path, path: &Path) -> bool {
    let (unit, Some(stem)) = (flow_proc_name(root, path), path.file_name()) else { return true };
    std::iter::once(root.to_path_buf())
        .chain(package_folders(root))
        .flat_map(|package| ["flows", "services", "connectors"].map(|dir| package.join(dir).join(stem)))
        .any(|other| other != path && other.is_file() && flow_proc_name(root, &other) == unit)
}

/// The value a rollback of the promote `target` records puts back: its
/// `before`, unless the audit did not keep it (`masked`). `row` is None for
/// the whole constant.
pub(crate) fn restorable(target: &Value, name: &str, row: Option<&str>) -> Result<Value, String> {
    if target["masked"].as_array().is_some_and(|fields| fields.iter().any(|f| f == "before")) {
        let what = row.unwrap_or(name);
        return Err(format!("the former value of {what} was not kept, as it reads as a credential; set it by hand"));
    }
    Ok(target["before"].clone())
}

pub(crate) fn fixture_path_for(flow_path: &Path) -> PathBuf {
    let stem = flow_path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    flow_path
        .parent()
        .unwrap_or(Path::new("."))
        .join("fixtures")
        .join(format!("{stem}.json"))
}

/// An answer as a public page sees it: paths relative to the root. Any other
/// page sees them as the runtime does.
pub(crate) fn shown_paths(root: &Path, v: Value) -> Value {
    if public::on() { public::relative_paths(root, v) } else { v }
}

/// Does a file hold what the record's masks would hide (ADR-0017): a literal
/// named or shaped as a credential, or a text in its code they would mask? A
/// public page is not served its code, nor what its page derives from it,
/// since a source cannot be masked and still read as the code (ADR-0041). A
/// file that cannot be read or parsed counts as one that does, and so does a
/// flow whose version is not read yet. Both what runs and the file are read: a
/// page can show either.
pub(crate) fn holds_a_credential(root: &Path, rel: &str) -> bool {
    let Some(path) = guard_path(root, rel) else { return true };
    let holds = |flow: Result<Arc<versions::Running>, String>| {
        let Ok(flow) = flow else { return true };
        let (src, Ok(prog)) = (&flow.src, &flow.prog) else { return true };
        let scrub = record::shown();
        let literal_hidden = prog.surface.iter().any(|e| {
            let literal = json!({ e.name.clone(): e.value.clone() });
            scrub.json(&literal) != literal
        });
        literal_hidden || scrub.text(src, false) != *src
    };
    holds(versions::running(root, &path)) || holds(versions::on_file(&path))
}

// ───────────────────────── file access guard ─────────────────────────

pub(crate) fn guard_path(root: &Path, rel: &str) -> Option<PathBuf> {
    let mut rel = rel.trim_start_matches("./");
    // The introspection endpoints emit paths as the runtime sees them, which
    // are absolute when VEJAS_ROOT is (e.g. /app in the container). The panel
    // round-trips those, so accept an absolute path IF it lives under root.
    if let Ok(stripped) = Path::new(rel).strip_prefix(root) {
        rel = stripped.to_str()?;
    }
    // of what is read under the root: the root itself may hold a `..`
    if rel.contains("..") {
        return None;
    }
    // the first component whole, and a file in it: `flows_old/a.vjs` or a
    // `services.json` at the root is in none of these
    let mut parts = Path::new(rel).components();
    let ok_dir = matches!(parts.next(), Some(std::path::Component::Normal(d))
        if ["flows", "services", "connectors", "packages"].iter().any(|ok| d == std::ffi::OsStr::new(ok)))
        && parts.next().is_some();
    let ok_ext = rel.ends_with(".vjs") || rel.ends_with(".json");
    if !(ok_dir && ok_ext || environment_of(Path::new(rel)).is_some()) {
        return None;
    }
    // one spelling of a file for its lock, its record and what reads them: a
    // doubled `/` and a `.` between two are left out
    let p: PathBuf = root.join(rel).components().collect();
    // Symlink defense: the string checks above stop `..`, absolute escapes and
    // wrong extensions, but a symlink whose NAME ends `.vjs`/`.json` and sits in
    // an allowed dir would still pass them, and fs::read/write would follow it —
    // an arbitrary host-file read/write (e.g. flows/x.vjs → /etc/passwd or the
    // secrets file). So resolve symlinks and require the real target to stay under
    // the real root; reject anything that escapes. An existing path is
    // canonicalized whole (catches a symlinked FILE); a not-yet-existing path (a
    // new file being written) has the nearest folder that exists canonicalized
    // (catches a symlinked directory in the chain). We return `p`, not what
    // its links lead to: callers only fs-read/write it; the check is the guard.
    let canon_root = root.canonicalize().ok()?;
    let there = p.ancestors().find(|part| part.symlink_metadata().is_ok())?;
    let resolved = there.canonicalize().ok()?.join(p.strip_prefix(there).ok()?);
    if resolved.starts_with(&canon_root) {
        Some(p)
    } else {
        None
    }
}

/// Make the folder a new file goes in, when it is not there: `flows`,
/// `services`, `connectors` or `detects`, of the root or of a package that is
/// there, and no other folder. `path` is one `guard_path` gave. Says whether it
/// made the folder.
pub(crate) fn make_unit_dir(root: &Path, path: &Path) -> Result<bool, String> {
    const REFUSED: &str = "path not allowed";
    let dir = path.parent().ok_or(REFUSED)?;
    if dir.is_dir() {
        return Ok(false);
    }
    let inner = path.strip_prefix(root).map_err(|_| REFUSED)?;
    let of_units = ["flows", "services", "connectors", "detects"].iter().any(|unit| in_unit_dir(inner, unit));
    if !of_units && environment_of(inner).is_none() {
        return Err(REFUSED.into());
    }
    // one level: a package that is not there is not made
    fs::create_dir(dir).map(|()| true).or_else(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => Ok(false),
        std::io::ErrorKind::NotFound => Err(REFUSED.into()),
        _ => Err(e.to_string()),
    })
}

/// Write a file that `guard_path` gave, making its folder for a first one. A
/// write that fails leaves no folder that it made.
pub(crate) fn write_unit(root: &Path, path: &Path, content: &str) -> Result<(), Refused> {
    outside_the_root_package(root, path)?;
    let made = make_unit_dir(root, path).map_err(|e| Refused(400, e))?;
    write_whole(path, content).map_err(|e| {
        if let Some(dir) = path.parent().filter(|_| made) {
            // takes an empty folder only
            let _ = fs::remove_dir(dir);
        }
        Refused(500, e)
    })
}

/// No door writes under `packages/default`: its units are refused (`package_state`).
fn outside_the_root_package(root: &Path, path: &Path) -> Result<(), Refused> {
    match path.strip_prefix(root).ok().and_then(package_in) {
        Some(pkg) if pkg == ROOT_PACKAGE => {
            Err(Refused(400, "no package is called default: it is the name of the root".into()))
        }
        _ => Ok(()),
    }
}

/// The largest detect unit `vejas_vpl_check` reads.
pub(crate) const DETECT_READ_MAX: u64 = 1 << 20;

/// `read_detect`'s one answer to a path outside the detect tree.
pub(crate) fn detect_refusal(rel: &str) -> String {
    format!("vejas_vpl_check reads a .vpl file in detects/ or in a package's detects/: {rel} is not one")
}

/// The source of a detect unit, for `vejas_vpl_check`: a `.vpl` file in
/// `detects/` or in a package's `detects/`, a regular file whose directory is
/// under the root, of 1 MiB at most. Any other path gets one answer, the same
/// whether a file is there or not, so the check says nothing of the files
/// outside that tree. It used to read any path the host let it, `/dev/zero`
/// until the instance ran out of memory.
pub(crate) fn read_detect(root: &Path, rel: &str) -> Result<String, String> {
    use std::io::Read;
    let refused = || detect_refusal(rel);
    if rel.contains("..") {
        return Err(refused());
    }
    let mut inner = rel.trim_start_matches("./");
    if let Ok(stripped) = Path::new(inner).strip_prefix(root) {
        inner = stripped.to_str().ok_or_else(refused)?;
    }
    if !in_unit_dir(Path::new(inner), "detects") || !inner.ends_with(".vpl") {
        return Err(refused());
    }
    let path = root.join(inner);
    // Its directory is the root's, whatever links lead there, and the file is
    // no link itself: then the file is in the tree, and what follows may say
    // whether it is there.
    let canon_root = root.canonicalize().map_err(|_| refused())?;
    let dir = path.parent().and_then(|d| d.canonicalize().ok()).ok_or_else(refused)?;
    if !dir.starts_with(&canon_root) {
        return Err(refused());
    }
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("no detect unit at {rel}"));
        }
        Err(_) => return Err(refused()),
    };
    // symlink_metadata does not follow a link: a link is no file here
    if !meta.file_type().is_file() {
        return Err(refused());
    }
    let mut bytes = Vec::new();
    fs::File::open(&path)
        .and_then(|file| file.take(DETECT_READ_MAX + 1).read_to_end(&mut bytes))
        .map_err(|_| refused())?;
    if bytes.len() as u64 > DETECT_READ_MAX {
        return Err(format!("{rel} is larger than 1 MiB: vejas_vpl_check reads 1 MiB at most"));
    }
    String::from_utf8(bytes).map_err(|_| format!("{rel} is not UTF-8 text"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The places of `src` that a door refuses, and those it warns of.
    fn said(src: &str) -> (Vec<String>, Vec<String>) {
        let places = |lines: Vec<String>, before: &str| -> Vec<String> {
            lines.iter().filter_map(|line| line.split_once(before)).map(|(at, _)| at.to_string()).collect()
        };
        let refused = no_credential(src).err().map(|why| why.lines().map(String::from).collect()).unwrap_or_default();
        let warned = credential_warnings(&vjs::parse(src).unwrap());
        (places(refused, " reads as a credential, "), places(warned, " holds a text: "))
    }

    #[test]
    fn a_name_that_ends_as_a_credentials_does_holds_one() {
        let taken = [
            "AUTH", "USE_AUTH", "NEXT_PAGE_TOKEN", "PAGE_TOKEN", "SYNC_TOKEN", "CSRF_TOKEN", "API_TOKEN",
            "DB_PASSWORD", "PASSWD", "CLIENT_SECRET", "SIGNING_SECRET", "WEBHOOK_URL", "API_KEY", "APIKEY",
            "AUTHORIZATION",
        ];
        let not_taken = [
            "AUTH_TYPE", "AUTH_MODE", "AUTH_METHOD", "AUTH_URL", "AUTH_HEADER", "API_KEY_HEADER", "API_KEY_NAME",
            "APIKEY_PARAM", "PASSWORD_FIELD", "PASSWORD_POLICY", "PASSWORD_RESET_URL", "PASSWD_FILE",
            "SECRET_PATH", "SECRET_NAME", "SECRET_REF", "CLIENT_SECRET_FILE", "AUTHORIZATION_URL",
            "AUTHORIZATION_STATUS", "SECRETARY_EMAIL", "TOKEN_URL", "MAX_TOKENS",
        ];
        for (names, counted) in [(&taken[..], true), (&not_taken[..], false)] {
            for name in names {
                let at: Vec<String> = counted.then(|| name.to_string()).into_iter().collect();
                assert_eq!(said(&format!("{name} = \"oauth2\"\n")), (vec![], at.clone()), "{name}");
                assert_eq!(said(&format!("{name} = \"made-up-Value-1\"\n")), (at, vec![]), "{name}");
            }
        }
        // a key of a table, camelCase read as snake_case
        assert_eq!(said("JOBS = {Secretary: \"SEC-1\"}\n"), (vec![], vec![]));
        assert_eq!(said("F = {password: \"userPassword\"}\n"), (vec![], vec!["F.password".into()]));
        assert_eq!(said("F = {apiKey: \"made-up-Value-1\"}\n"), (vec!["F.apiKey".into()], vec![]));
        // what a plain word is
        for (text, plain) in [
            ("guest", true),
            ("nextPageToken", true),
            ("a_b12", true),
            (&"a".repeat(32), true),
            (&"a".repeat(33), false),
            ("abc123", false),
            ("a1b", false),
            ("12", false),
            ("two words", false),
            ("é", false),
        ] {
            assert_eq!(plain_word(text), plain, "{text}");
        }
    }

    #[test]
    fn a_credential_is_read_wherever_a_script_gives_a_name_a_text() {
        // (the script, the places refused)
        let rows: [(&str, &[&str]); 18] = [
            (
                "HEADERS = {Authorization: \"Bearer made-1\", \"X-Env\": secret(\"a/b\")}\n",
                &["HEADERS.Authorization"],
            ),
            ("A = {user: \"bob\", password: \"made-1\", ca: secret(\"a/b\")}\n", &["A.password"]),
            ("A = {b: [{client_secret: \"made-1\"}, {c: {token: \"made-1\"}}]}\n", &["A.b.0.client_secret", "A.b.1.c.token"]),
            ("A = [{token: secret(\"a/b\")}, {token: \"made-1\"}]\n", &["A.1.token"]),
            ("AUTHORIZATION = \"Bearer \" + \"made-1\"\n", &["AUTHORIZATION"]),
            ("AUTHORIZATION = \"Bearer \" + secret(\"a/b\")\n", &[]),
            ("API_TOKEN = f\"made-1\"\n", &["API_TOKEN"]),
            ("T = secret(\"a/b\")\nAPI_TOKEN = f\"Bearer {T}\"\n", &[]),
            ("out.token = \"made-1\"\n", &["out.token"]),
            ("if true:\n  h = {Authorization: \"made-1\"}\nend\n", &["h.Authorization"]),
            ("source \"vx.in\"\nemit \"vx.out\", {token: \"made-1\", to: [{password: \"made-1\"}]}\n", &["token", "to.0.password"]),
            ("r = invoke login(password: \"made-1\", user: \"bob\")\n", &["password"]),
            ("invoke login(options: {token: \"made-1\"})\n", &["options.token"]),
            ("x = lower(invoke login(api_key: \"made-1\"))\n", &["api_key"]),
            ("TEST_BODY = {token: \"made-1\"}\nSIGNED_PAYLOAD = {a: [{token: \"made-1\", b: secret(\"a/b\")}]}\n", &[]),
            ("API_TOKEN = \"\"\nPASSWORD = 7\nSECRET = true\nTOKEN = null\nAUTH = [\"made-1\"]\n", &[]),
            // a private key, whatever its name; a certificate is none
            ("CLIENT_KEY = \"-----BEGIN PRIVATE KEY-----made-----END PRIVATE KEY-----\"\n", &["CLIENT_KEY"]),
            ("CLIENT_CERT = \"-----BEGIN CERTIFICATE-----made-----END CERTIFICATE-----\"\n", &[]),
        ];
        for (src, places) in rows {
            assert_eq!(said(src), (places.iter().map(|at| at.to_string()).collect(), vec![]), "{src}");
        }
    }

    #[test]
    fn a_door_writes_no_file_that_holds_a_new_credential() {
        let root = std::env::temp_dir().join(format!("vejas-credential-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("services")).unwrap();
        let path = root.join("services/crm.vjs");
        let src = |token: &str, label: &str| {
            format!("LABEL = \"{label}\"\nAPI_TOKEN = {token}\nHEADERS = {{Authorization: \"\", Accept: \"text/plain\"}}\n")
        };
        let registry: Registry = Arc::default();
        let write = |text: &str| write_file(&registry, &root, &path, text, None, "test").map_err(|refused| refused.1);
        // said without its value, in words that the masks leave whole
        let why = write(&src("\"made-up-Value-1\"", "a")).unwrap_err();
        assert!(why.starts_with("API_TOKEN reads as a credential, and a file never holds one: "), "{why}");
        assert!(why.ends_with("give secret(\"path/key\") in its place"), "{why}");
        assert_eq!(record::shown().text(&why, false), why);
        assert!(!why.contains("made-up"), "{why}");
        assert!(!path.exists());
        // a plain word is taken, and said
        let answer = write(&src("\"guest\"", "a")).unwrap();
        let warning = answer["warnings"][0].as_str().unwrap();
        assert!(warning.starts_with("API_TOKEN holds a text: if it is a credential, store it "), "{warning}");
        assert_eq!(record::shown().text(warning, false), warning);
        let why = write(&src("\"made-up-Value-1\"", "a")).unwrap_err();
        assert!(why.starts_with("API_TOKEN reads"), "{why}");

        // a file that holds one already is saved with it, and said
        fs::write(&path, src("\"made-up-Value-1\"", "a")).unwrap();
        let answer = write(&src("\"made-up-Value-1\"", "b")).unwrap();
        assert!(answer["warnings"][0].as_str().unwrap().starts_with("API_TOKEN reads"), "{answer}");
        assert!(write(&src("\"made-up-Value-2\"", "b")).unwrap_err().starts_with("API_TOKEN reads"));
        assert!(fs::read_to_string(&path).unwrap().contains("made-up-Value-1"));
        // an edit of a literal, likewise
        let file = "services/crm.vjs";
        let set = |name: &str, key: Option<&str>, value: Value| {
            set_literal_now(&registry, &root, file, name, key, &value, None, "test").map_err(|refused| refused.1)
        };
        let answer = set("LABEL", None, json!("c")).unwrap();
        assert!(answer["warnings"][0].as_str().unwrap().starts_with("API_TOKEN reads"), "{answer}");
        // a value typed over another text than the file's writes nothing
        let held = fs::read_to_string(&path).unwrap();
        let old = json!(file_hash("LABEL = \"b\"\n"));
        let Refused(code, why) = set_literal_now(&registry, &root, file, "LABEL", None, &json!("d"), Some(&old), "test").unwrap_err();
        assert!(code == 409 && why.contains(&file_hash(&held)), "{code} {why}");
        assert_eq!(fs::read_to_string(&path).unwrap(), held);
        let read = json!(file_hash(&held));
        set_literal_now(&registry, &root, file, "LABEL", None, &json!("d"), Some(&read), "test").unwrap();
        for (name, key) in [("API_TOKEN", None), ("HEADERS", Some("Authorization"))] {
            let why = set(name, key, json!("made-up-Value-3")).unwrap_err();
            assert!(why.contains("reads as a credential"), "{why}");
            assert!(!why.contains("made-up"), "{why}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_file_is_checked_as_its_unit_loads_it_and_over_what_was_read() {
        let root = std::env::temp_dir().join(format!("vejas-checked-{}", std::process::id()));
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::create_dir_all(root.join("connectors")).unwrap();
        fs::write(root.join("connectors/out.vjs"), "driver \"http-out\"\nURL = \"http://x\"\nSUBJECT = \"vx.o\"\n").unwrap();
        let path = root.join("flows/a.vjs");
        let flow = |options: &str| format!("source \"vx.a\"\nemit \"vx.o\", {{id: event.id}}{options}\n");
        assert_eq!(checked(&root, &path, &flow("")), Ok(Vec::new()));
        assert!(checked(&root, &path, &flow(", {key: event.id}")).unwrap_err().contains("this emit sets the key"));
        assert!(checked(&root, &root.join("flows/a.json"), "{").unwrap_err().starts_with("invalid JSON"));
        assert!(checked(&root, &root.join("detects/a.vpl"), "nonsense {").is_err());
        // a package's manifest, and a flow of that name
        let manifest = root.join("packages/p/package.vjs");
        assert_eq!(checked(&root, &manifest, "ENABLED = false\n"), Ok(Vec::new()));
        let refused = |on: &str| Err(format!("ENABLED is true or false, not {on}"));
        assert_eq!(checked(&root, &manifest, "ENABLED = 1\n").map(drop), refused("1"));
        assert_eq!(checked(&root, &root.join("flows/package.vjs"), "ENABLED = 1\n"), Ok(Vec::new()));
        assert_eq!(checked_edit(&root, &manifest, "ENABLED = 1\n", "ENABLED = 2\n", "ENABLED"), refused("2"));
        assert_eq!(checked_edit(&root, &manifest, "ENABLED = 1\n", "ENABLED = true\n", "ENABLED"), Ok(()));

        fs::write(&path, flow("")).unwrap();
        let read = json!(file_hash(&flow("")));
        assert!(still_as_read(&root, &path, None).is_ok());
        assert!(still_as_read(&root, &path, Some(&read)).is_ok());
        fs::write(&path, flow(" ")).unwrap();
        let Err(Refused(409, why)) = still_as_read(&root, &path, Some(&read)) else { panic!("a moved file is written over") };
        assert!(why.contains("changed since it was read") && why.contains(&file_hash(&flow(" "))), "{why}");
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_replay_counts_whole_events_above_0() {
        assert_eq!(replay_count(&json!({})), Ok(20));
        assert_eq!(replay_count(&json!({"n": 3})), Ok(3));
        for n in [json!(0), json!(-1), json!(2.5), json!("3"), Value::Null] {
            assert!(replay_count(&json!({"n": n})).is_err(), "{n}");
        }
    }

    #[test]
    fn a_change_takes_the_fields_its_door_reads_and_no_other() {
        let given = |fields, body: Value| edit_of(&body, fields).map(|e| (e.key.map(String::from), e.value.clone()));
        let whole = json!({"file": "f.vjs", "name": "N", "value": null});
        assert_eq!(given(SET_FIELDS, whole.clone()), Ok((None, Value::Null)));
        let row = json!({"file": "f.vjs", "name": "N", "key": "404", "value": 1, "n": 3});
        assert_eq!(given(REPLAY_FIELDS, row.clone()), Ok((Some("404".into()), json!(1))));
        assert_eq!(given(ROLLBACK_FIELDS, json!({"file": "f.vjs", "name": "N", "key": null})), Ok((None, Value::Null)));
        for (fields, body, named) in [
            (SET_FIELDS, json!({"file": "f.vjs", "name": "N"}), "`value` is wanted"),
            (SET_FIELDS, json!({"file": "f.vjs", "name": "N", "val": 1}), "`val` is not a field"),
            (SET_FIELDS, row.clone(), "`n` is not a field"),
            (SET_FIELDS, json!({"file": "f.vjs", "value": 1}), "`name` is wanted"),
            (SET_FIELDS, json!({"file": 7, "name": "N", "value": 1}), "`file` is wanted"),
            (SET_FIELDS, json!({"file": "f.vjs", "name": "N", "key": 404, "value": 1}), "`key` is a row"),
            (ROLLBACK_FIELDS, whole, "`value` is not a field"),
            (SET_FIELDS, Value::Null, "an object is wanted"),
        ] {
            let why = given(fields, body.clone()).unwrap_err();
            assert!(why.starts_with(named), "{body}: {why}");
        }
    }
}
