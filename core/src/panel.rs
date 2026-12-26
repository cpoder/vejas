//! The panel's page, and the secrets' doors with their rotation flags.

use super::*;
use std::collections::BTreeSet;

/// Secret references the operator asked to rotate (`rotate_requested` over
/// the control channel, CONTROL.md). A flag, nothing more: the value is typed
/// locally, and setting the secret clears it.
pub(crate) static ROTATIONS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

pub fn flag_rotation(reference: &str) {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .insert(reference.to_string());
}

pub(crate) fn rotation_flagged(reference: &str) -> bool {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .contains(reference)
}

pub(crate) fn clear_rotation(reference: &str) {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .remove(reference);
}

/// The panel HTML with the credential-mask pattern injected from its single
/// definition (secrets::SECRET_KEY_PATTERN) — so the mask and the admission lint
/// (ADR-0017) share one source and cannot drift.
pub(crate) fn panel_html() -> String {
    include_str!("panel.html")
        .replace("{{SECRET_PATTERN}}", secrets::SECRET_KEY_PATTERN)
        // what a change shows as an escape, from its single definition (ADR-0024)
        .replace("{{ESCAPED}}", &review::escaped_class())
        // the panel shows no action on a public runtime (ADR-0041)
        .replace("{{PUBLIC}}", if public::on() { "true" } else { "false" })
        // a stream's name is letters, digits, '-' and '_' (names::check)
        .replace("{{VERSIONS}}", &vejas_connector::names::here().versions)
}

/// Every secret reference declared anywhere, aggregated: ref -> using files.
pub(crate) fn secrets_inventory(root: &Path) -> Vec<(String, Vec<String>)> {
    let mut map: HashMap<String, BTreeSet<String>> = HashMap::new();
    for (path, _pkg) in vjs_files(root).into_iter().chain(connector_files(root)) {
        // what runs, a promoted version, may name a reference its file does not
        let runs = versions::running(root, &path).ok();
        let file = match &runs {
            Some(flow) if flow.version.is_none() => None,
            _ => versions::on_file(&path).ok(),
        };
        for flow in runs.iter().chain(&file) {
            let Ok(prog) = &flow.prog else { continue };
            for (_var, r) in &prog.secret_refs {
                map.entry(r.clone()).or_default().insert(path.display().to_string());
            }
        }
    }
    let mut out: Vec<(String, Vec<String>)> =
        map.into_iter().map(|(r, used_by)| (r, used_by.into_iter().collect())).collect();
    out.sort();
    out
}

/// Tell the table what the workspace names, and read what is new of it before
/// going on, for two seconds at most.
pub(crate) fn know_secrets(root: &Path) {
    secrets::declare(secrets_inventory(root).into_iter().map(|(reference, _)| reference));
    secrets::read_declared(Duration::from_secs(2));
}

/// The Secrets surface: references, who uses them, and whether each one
/// RESOLVES (probed against the store, the value immediately discarded).
/// Values never appear anywhere.
pub(crate) fn secrets_json(root: &Path) -> String {
    let store = secrets::default_store();
    let list: Vec<Value> = secrets_inventory(root)
        .into_iter()
        .map(|(r, used_by)| {
            let (status, error) = secrets::status(&*store, &r);
            let mut secret = json!({"ref": r, "used_by": used_by, "status": status,
                                    "rotation_requested": rotation_flagged(&r)});
            if let Some(error) = error {
                secret["error"] = Value::String(error);
            }
            secret
        })
        .collect();
    json!({"backend": store.kind(), "writable": !matches!(store.kind(), "env"), "secrets": list})
        .to_string()
}

/// Restart the units whose text names one of `references`, each once: their
/// settings were evaluated at start. A flow reads the table at each run, so a
/// change the store made restarts none (`flows`). Answers their names.
pub(crate) fn restart_users(registry: &Registry, root: &Path, references: &[String], flows: bool) -> Vec<String> {
    let mut units: Vec<Arc<Handle>> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.values().filter(|handle| flows || handle.spec.kind != Kind::Flow).cloned().collect()
    };
    units.sort_by(|a, b| a.spec.name.cmp(&b.spec.name));
    let names_one = |handle: &Arc<Handle>| {
        let Ok(prog) = handle.text().and_then(|src| vjs::parse(&src)) else { return false };
        prog.secret_refs.iter().any(|(_, r)| references.contains(r))
    };
    let users = units.iter().filter(|handle| names_one(handle)).map(|handle| handle.spec.name.clone());
    users.filter(|name| restart_unit(registry, root, name)).collect()
}

/// Write one secret, then restart every unit whose file references it. Answers the restarted unit names, and the
/// store's note when it could not make sure of a set that stands all the same
/// (the note is logged too).
pub(crate) fn set_secret(registry: &Registry, root: &Path, reference: &str, value: &str, actor: &str) -> Result<Value, String> {
    let note = secrets::default_store().set(reference, value)?;
    record_secret(reference, actor);
    if let Some(note) = &note {
        eprintln!("[vejas] secret {reference} set: {note}");
    }
    clear_rotation(reference); // a set satisfies an operator rotation request
    let restarted = restart_users(registry, root, &[reference.to_string()], true);
    let mut answer = json!({"ok": true, "ref": reference, "restarted": restarted});
    if let Some(note) = note {
        answer["note"] = Value::String(note);
    }
    Ok(answer)
}
