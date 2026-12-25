//! The files of units: paths, fixtures, writes, promotes, rollbacks and refusals.

use super::*;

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

/// A write of one literal made directly, from the panel or a tool: a version
/// in a cluster, and without one when the flow runs a version, as an approval
/// does, so that what is edited is what is shown. Otherwise the file, which is
/// then reloaded.
pub(crate) fn set_literal_now(
    registry: &Registry,
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    value: &Value,
    actor: &str,
) -> Result<Value, Refused> {
    if cluster::clustered() || flow_runs_version(root, file) {
        return promote_version(root, file, name, key, value, actor);
    }
    let path = guard_path(root, file).ok_or_else(|| Refused(400, "path not allowed".into()))?;
    let src = fs::read_to_string(&path).map_err(|e| Refused(500, e.to_string()))?;
    let before = vjs::get_literal(&src, name, key).unwrap_or(Value::Null);
    let new_src = vjs::set_literal(&src, name, key, value)?;
    code_within("the patched flow", &new_src)?;
    fs::write(&path, new_src).map_err(|e| Refused(500, e.to_string()))?;
    record_promote(root, file, name, key, &before, value, actor);
    let _ = reload(registry, root);
    Ok(json!({"ok": true, "file": file, "name": name, "key": key}))
}

/// `versions::runs_version` for the flow's file as it is.
fn flow_runs_version(root: &Path, file: &str) -> bool {
    let Some(path) = flow_file(root, file) else { return false };
    let (Some(rel), Ok(src)) = (unit_rel(root, &path), fs::read_to_string(&path)) else { return false };
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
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
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    value: &Value,
    actor: &str,
) -> Result<Value, Refused> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    overlay_refusal(root, file)?;
    let rel = unit_rel(root, &path).ok_or("path not allowed")?;
    let baseline = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let unit = flow_proc_name(root, &path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = versions::open_store(&js)?;
    // current effective source: a prior overlay if valid, else the baseline,
    // and the entry read, which the write expects
    let (current, _, at) = versions::resolve_source_at(&store, &rel, &baseline)
        .map_err(|e| Refused(503, format!("the promote wrote nothing: {e}")))?;
    let before = vjs::get_literal(&current, name, key).unwrap_or(Value::Null);
    let new_src = vjs::set_literal(&current, name, key, value)?;
    code_within("the patched flow", &new_src)?;
    // overlays always fork from the GIT baseline, so a deploy that moves the
    // baseline evicts the whole overlay chain (the flow's supervisor does). A
    // stale overlay is replaced here, and stays in the bucket's history.
    let parent = versions::hash_content(&baseline);
    // over the entry read: of a promote and another write of the flow's
    // version made against one read, on any instance, one is written
    // (ADR-0045 point 6)
    let record = versions::version_record(&rel, &unit, &new_src, &parent, actor, now_secs());
    // what it writes, audited before it writes (ADR-0018, ADR-0045 point 8):
    // a version that lands after its answer was lost, or never came, is
    // named. When the audit refuses the record, nothing is written
    let intent = json!({
        "ts": now_secs(), "actor": actor, "unit": unit, "kind": PROMOTE_INTENT, "file": file, "name": name,
        "key": key, "before": before, "after": value, "version": record["hash"], "version_at": at,
    });
    if let Err(e) = connectors::to_audit(&js, &unit, &intent) {
        eprintln!("[vejas] promote of {name} in {file}: the audit refused its record ({e}): nothing was written");
        return Err(Refused(503, format!("the promote wrote nothing: the audit refused its record ({e})")));
    }
    match versions::put_version_if(&store, &record, at) {
        Ok(revision) => versions::wrote(&rel, &record, revision),
        // the version may land still, later: neither refused nor written
        Err(versions::NotWritten::Unanswered(e)) => {
            eprintln!("[vejas] promote of {name} in {file}: {e}");
            return Err(Refused(503, format!(
                "the promote was sent, and {e}. The audit names it ({PROMOTE_INTENT}, version {}): read the \
                 flow's version before promoting again",
                record["hash"].as_str().unwrap_or("?")
            )));
        }
        Err(versions::NotWritten::Refused(e)) => return Err(e.into()),
    }
    record_promote(root, file, name, key, &before, value, actor);
    Ok(json!({"ok": true, "versioned": true, "flow": unit, "parent": parent}))
}

/// The kind of the audit record a promote writes before its version
/// (`promote_version`): what it means to write, which may never land. A
/// rollback restores what a promote that landed replaced, so it reads past
/// these (`last_promote`).
pub(crate) const PROMOTE_INTENT: &str = "promote-intent";

/// One decision on a file at a time (ADR-0024): an approval holds it from the
/// baseline check to the write and the proposal's new status, and the queue's
/// listing holds it to expire a proposal, so that two approvals of one file
/// cannot both pass the check, and none lands between a check and a write.
/// Within this process. It is keyed on the file itself (`real_file`), so that
/// every name of one file, a link's included, takes the same lock.
pub(crate) fn decision_lock(root: &Path, file: &str) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();
    let key = guard_path(root, file).map_or_else(|| file.to_string(), |path| real_file(&path).display().to_string());
    let mut locks = LOCKS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    locks.entry(key).or_default().clone()
}

/// Write a file whole or not at all: the text to a file beside it, then a
/// rename over it, so that no reader sees it half written. It keeps the
/// file's permissions. A link stays a link: the file it leads to is written,
/// beside itself. The caller has checked the path (`guard_path`), the file a
/// link leads to included.
pub(crate) fn write_whole(path: &Path, text: &str) -> Result<(), String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = &real_file(path);
    let name = path.file_name().ok_or("no file name")?.to_string_lossy();
    // not a `.vjs`: nothing reads it as a unit
    let tmp = path.with_file_name(format!(".{name}.{}-{}.tmp", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let written = fs::write(&tmp, text).and_then(|()| match fs::metadata(path) {
        Ok(meta) => fs::set_permissions(&tmp, meta.permissions()),
        Err(_) => Ok(()),
    });
    match written.and_then(|()| fs::rename(&tmp, path)) {
        Ok(()) => Ok(()),
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            Err(e.to_string())
        }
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

/// Append a promote that was written to the audit trail (ADR-0018): file,
/// name, key, before → after, actor, ts. Best effort: a record VEJAS_AUDIT
/// does not take here is logged, and the promote stands. On one instance a
/// live promote writes its file first and is never blocked by the audit; git
/// remains the durable trail for repo-deployed changes. In a cluster the
/// promote named its version in the audit before writing it
/// (`promote-intent`, `promote_version`), and wrote nothing when the audit
/// refused that record (ADR-0018, amended 2026-12-04).
pub(crate) fn record_promote(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    before: &Value,
    after: &Value,
    actor: &str,
) {
    let Some(path) = guard_path(root, file) else { return };
    let unit = flow_proc_name(root, &path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let Ok(bus) = bus::connect(&url) else {
        eprintln!(
            "[vejas] audit: NATS unreachable — live promote of {name} not recorded \
             (git remains the trail for committed changes)"
        );
        return;
    };
    let js = bus.jetstream();
    let record = json!({
        "ts": now_secs(), "actor": actor, "unit": unit,
        "file": file, "name": name, "key": key,
        "before": before, "after": after,
    });
    if let Err(e) = connectors::to_audit(&js, &unit, &record) {
        eprintln!("[vejas] audit: promote of {name} not recorded: {e}");
    }
}

/// Roll a literal back to the value it held before its most recent promote
/// (ADR-0018). Rollback is itself a promote — to the recorded previous value —
/// so it is forward-only (never rewrites the trail), reuses the same write +
/// reload + audit path, and can be previewed with the same shadow-replay rail.
/// The caller reloads after this returns. Writes the file; returns what it did.
pub(crate) fn rollback_literal(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    actor: &str,
) -> Result<Value, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(root, &path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let records = connectors::audit_recent(&js, &unit, 500)?;
    let target = last_promote(&records, name, key).ok_or("no audit record to roll back for this literal")?;
    let restore = restorable(target, name, key)?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let current = vjs::get_literal(&src, name, key).unwrap_or(Value::Null);
    let new_src = vjs::set_literal(&src, name, key, &restore)?;
    code_within("the patched flow", &new_src)?;
    fs::write(&path, new_src).map_err(|e| e.to_string())?;
    record_promote(root, file, name, key, &current, &restore, actor);
    Ok(json!({
        "ok": true, "file": file, "name": name, "key": key,
        "restored": restore, "was": current,
        "rolled_back_promote_ts": target["ts"], "actor": actor,
    }))
}

/// The value a rollback of the promote `target` records puts back: its
/// `before`, unless the audit did not keep it (`masked`).
pub(crate) fn restorable(target: &Value, name: &str, key: &str) -> Result<Value, String> {
    if target["masked"].as_array().is_some_and(|fields| fields.iter().any(|f| f == "before")) {
        let what = if key.is_empty() || key == "-" { name } else { key };
        return Err(format!("{what}: its former value was not kept, as it reads as a credential; set it by hand"));
    }
    Ok(target["before"].clone())
}

/// The most recent promote of exactly this literal among a unit's audit
/// records, newest last. A promote's intent (`PROMOTE_INTENT`) names a write
/// that may never have landed: it is not one.
pub(crate) fn last_promote<'a>(records: &'a [Value], name: &str, key: &str) -> Option<&'a Value> {
    records.iter().rev().find(|r| r["name"] == name && r["key"] == key && r["kind"] != PROMOTE_INTENT)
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
    if !(ok_dir && ok_ext) {
        return None;
    }
    let p = root.join(rel);
    // Symlink defense: the string checks above stop `..`, absolute escapes and
    // wrong extensions, but a symlink whose NAME ends `.vjs`/`.json` and sits in
    // an allowed dir would still pass them, and fs::read/write would follow it —
    // an arbitrary host-file read/write (e.g. flows/x.vjs → /etc/passwd or the
    // secrets file). So resolve symlinks and require the real target to stay under
    // the real root; reject anything that escapes. An existing path is
    // canonicalized whole (catches a symlinked FILE); a not-yet-existing path (a
    // new file being written) has the nearest folder that exists canonicalized
    // (catches a symlinked directory in the chain). We return the original `p` — callers only fs-read/
    // write it — so no caller's path form changes; the check is the guard.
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
/// there, and no other folder. `path` is one `guard_path` gave.
pub(crate) fn make_unit_dir(root: &Path, path: &Path) -> Result<(), String> {
    const REFUSED: &str = "path not allowed";
    let dir = path.parent().ok_or(REFUSED)?;
    if dir.is_dir() {
        return Ok(());
    }
    let inner = path.strip_prefix(root).map_err(|_| REFUSED)?;
    if !["flows", "services", "connectors", "detects"].iter().any(|unit| in_unit_dir(inner, unit)) {
        return Err(REFUSED.into());
    }
    // one level: a package that is not there is not made
    fs::create_dir(dir).or_else(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => Ok(()),
        std::io::ErrorKind::NotFound => Err(REFUSED.into()),
        _ => Err(e.to_string()),
    })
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
