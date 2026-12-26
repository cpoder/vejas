//! A trace's view and its sources.

use super::*;

/// What a view of a trace gives at most: to a page, and to an agent.
pub(crate) const PAGE: record::Most = record::Most { hops: 500, bytes: 8 << 20 };
pub(crate) const TOOL: record::Most = record::Most { hops: 200, bytes: 1 << 20 };

/// One trace from the record (ADR-0034): `most` of its hops at most, those
/// that failed first, in the order they started, and how many there are. A
/// 404 says why a trace can be missing.
pub(crate) fn trace_view(root: &Path, id: &str, most: record::Most) -> Result<Value, (u16, String)> {
    let Some(key) = record::trace_key(id) else {
        return Err((400, "a trace id is 32 hexadecimal digits".into()));
    };
    let js = record_js().map_err(|e| (503, e))?;
    match record::read(&js, &key, most) {
        Ok(trace) if trace.in_record == 0 => Err((
            404,
            format!("no hop of trace {key} is in the record: sampled out, past the retention limits, or never seen by this cell"),
        )),
        Ok(record::Trace { mut hops, in_record, failed, read }) => {
            let mut sources = Sources::new(Some(js));
            for hop in &mut hops {
                join_code(root, hop, &mut sources);
            }
            let not_shown = in_record.saturating_sub(hops.len() as u64);
            let mut view = json!({"trace_id": key, "hops": hops, "hops_in_record": in_record, "not_shown": not_shown, "failed": failed});
            if let Some(read) = read {
                view["read"] = read.into();
            }
            Ok(view)
        }
        Err(e) if record_absent(&e) => Err(absent().unwrap_or((
            404,
            "the trace record holds nothing: VEJAS_TRACES is off, or no hop has ended yet".into(),
        ))),
        Err(e) => Err((500, e)),
    }
}

/// Why there is no record to read, when it is that it cannot be kept.
fn absent() -> Option<(u16, String)> {
    record::not_kept().map(|why| (503, why))
}

/// A file read for a trace view: the version it hashes to, and its lines.
pub(crate) struct Source {
    version: String,
    lines: Arc<Vec<String>>,
}

impl Source {
    pub(crate) fn of(src: &str) -> Source {
        Source {
            version: versions::hash_content(src),
            lines: Arc::new(src.lines().map(|l| l.trim().chars().take(200).collect()).collect()),
        }
    }
}

/// One trace view's reads: each file once, whatever version a hop names, and
/// the version store's overlays the same way.
pub(crate) struct Sources {
    js: Option<bus::JetStream>,
    store: Option<Option<bus::Kv>>,
    pub(crate) files: HashMap<String, Option<Source>>,
    pub(crate) overlays: HashMap<String, Option<Source>>,
    /// Bytes of code given so far.
    pub(crate) given: usize,
}

/// What one trace view reads and gives out, at most. Anyone who can publish
/// on the bus can write a record: these keep one from making a view slow or
/// huge.
pub(crate) const JOIN_FILES_MAX: usize = 64;
pub(crate) const JOIN_FILE_BYTES_MAX: u64 = 1 << 20;
pub(crate) const JOIN_CODE_MAX: usize = 1 << 20;
pub(crate) const JOIN_STEPS_MAX: usize = vjs::STEPS_HEAD + vjs::STEPS_TAIL + 1;

impl Sources {
    pub(crate) fn new(js: Option<bus::JetStream>) -> Sources {
        Sources { js, store: None, files: HashMap::new(), overlays: HashMap::new(), given: 0 }
    }

    /// The lines of `file` if it still hashes to `version`.
    fn file(&mut self, root: &Path, file: &str, version: &str) -> Option<Arc<Vec<String>>> {
        if !self.files.contains_key(file) {
            if self.files.len() >= JOIN_FILES_MAX {
                return None;
            }
            let read = || -> Option<Source> {
                let path = guard_path(root, file)?;
                if fs::metadata(&path).ok()?.len() > JOIN_FILE_BYTES_MAX {
                    return None;
                }
                Some(Source::of(&fs::read_to_string(&path).ok()?))
            };
            self.files.insert(file.to_string(), read());
        }
        let source = self.files.get(file)?.as_ref()?;
        (source.version == version).then(|| source.lines.clone())
    }

    /// The lines of the version promoted over a flow's file in a cluster
    /// (ADR-0024), if the version store still holds it as `version`. It is
    /// under the file's key (`versions::key_for`); until 2026-12 this read the
    /// flow's name, a key no promote wrote, and found none.
    fn overlay(&mut self, file: &str, version: &str) -> Option<Arc<Vec<String>>> {
        if !self.overlays.contains_key(file) {
            if self.overlays.len() >= JOIN_FILES_MAX {
                return None;
            }
            let js = &self.js;
            let store = self.store.get_or_insert_with(|| js.as_ref().and_then(|js| versions::open_store(js).ok()));
            let source = store
                .as_ref()
                .and_then(|store| versions::get_version(store, file))
                .and_then(|overlay| overlay["source"].as_str().map(Source::of));
            self.overlays.insert(file.to_string(), source);
        }
        let source = self.overlays.get(file)?.as_ref()?;
        (source.version == version).then(|| source.lines.clone())
    }
}

/// A service's file, from its name as steps give it.
pub(crate) fn service_file(service: &str) -> Option<String> {
    match service.split_once(':')? {
        ("default", svc) => Some(format!("services/{svc}.vjs")),
        (pkg, svc) => Some(format!("packages/{pkg}/services/{svc}.vjs")),
    }
}

/// Give each step of a hop the line of code it ran (ADR-0034, point 8): the
/// flow's from the file the record names, or from the version promoted over
/// it, when one of them is the version that ran (`vejas.flow.version`); a
/// service's from its file, when it is the version the record's `services`
/// gives. A step whose code is in neither keeps its line number only. The
/// record itself holds no code: any it carries is taken out first.
pub(crate) fn join_code(root: &Path, hop: &mut Value, sources: &mut Sources) {
    let Some(steps) = hop.get_mut("steps").and_then(Value::as_array_mut) else {
        return;
    };
    for step in steps.iter_mut() {
        if let Some(step) = step.as_object_mut() {
            step.remove("code");
        }
    }
    let attrs = &hop["attributes"];
    let flow = match (attrs["code.file.path"].as_str(), attrs["vejas.flow.version"].as_str()) {
        (Some(file), Some(version)) => sources.file(root, file, version).or_else(|| {
            // promoted in a cluster: the file is still the version it forked from
            let promoted = attrs["vejas.flow.baseline"].is_string();
            promoted.then(|| sources.overlay(file, version)).flatten()
        }),
        _ => None,
    };
    let services: HashMap<String, String> = hop["services"]
        .as_object()
        .map(|services| {
            let named = services.iter().filter_map(|(name, version)| Some((name.clone(), version.as_str()?.to_string())));
            named.take(vjs::SERVICES_MAX).collect()
        })
        .unwrap_or_default();
    let mut of_service: HashMap<String, Option<Arc<Vec<String>>>> = HashMap::new();
    // A public page (ADR-0041) is given no line of a file it may not read, and
    // each line it is given goes through the record's masks (ADR-0017).
    let flow_file = attrs["code.file.path"].as_str().map(str::to_string);
    let mut withheld: HashMap<String, bool> = HashMap::new();
    let scrub = public::on().then(record::shown);
    let Some(steps) = hop.get_mut("steps").and_then(Value::as_array_mut) else {
        return;
    };
    for step in steps.iter_mut().take(JOIN_STEPS_MAX) {
        let Some(step) = step.as_object_mut() else { continue };
        let Some(line) = step.get("line").and_then(Value::as_u64) else { continue };
        let lines = match step.get("service").and_then(Value::as_str) {
            None => flow.clone(),
            Some(service) => match of_service.get(service) {
                Some(lines) => lines.clone(),
                None => {
                    let lines = services
                        .get(service)
                        .and_then(|version| sources.file(root, &service_file(service)?, version));
                    of_service.insert(service.to_string(), lines.clone());
                    lines
                }
            },
        };
        let Some(code) = lines.as_ref().and_then(|l| l.get((line as usize).checked_sub(1)?)) else { continue };
        let code = match &scrub {
            None => code.clone(),
            Some(scrub) => {
                let file = match step.get("service").and_then(Value::as_str) {
                    None => flow_file.clone(),
                    Some(service) => service_file(service),
                };
                let Some(file) = file else { continue };
                let rel = public::relative(root, &file);
                let readable = public::file_allowed(root, &rel)
                    && !*withheld.entry(rel.clone()).or_insert_with(|| holds_a_credential(root, &rel));
                if !readable {
                    continue;
                }
                public::unnamed(&scrub.text(&code, false)).into_owned()
            }
        };
        if sources.given + code.len() > JOIN_CODE_MAX {
            return;
        }
        sources.given += code.len();
        step.insert("code".into(), Value::String(code));
    }
}

/// The latest traces whose recorded hops mention `text`, newest first.
pub(crate) fn trace_search(text: &str, limit: usize) -> Result<Value, (u16, String)> {
    if text.trim().is_empty() {
        return Err((400, "nothing to search for".into()));
    }
    let js = record_js().map_err(|e| (503, e))?;
    // a public runtime reads the newest hops only: strangers share it
    let window = if public::on() { public::SEARCH_WINDOW } else { record::SEARCH_WINDOW };
    let found = match record::search(&js, text, limit.clamp(1, 100), window) {
        Ok(found) => found,
        Err(e) if record_absent(&e) => match absent() {
            Some(not_kept) => return Err(not_kept),
            None => record::Found { traces: Vec::new(), found: 0, searched: 0, cut: 0, unread: 0 },
        },
        Err(e) => return Err((500, e)),
    };
    let record::Found { traces, found, searched, cut, unread } = found;
    let mut answer = json!({"search": text.trim(), "searched_hops": searched, "found": found, "cut": cut, "traces": traces});
    if unread > 0 {
        answer["unread"] = unread.into();
    }
    Ok(answer)
}
