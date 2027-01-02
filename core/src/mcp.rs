//! The MCP tools and their server.

use super::*;

/// The tools that flows and services declare (`tool "..."`), as (name, file,
/// description), and the names refused, with why (ADR-0045 point 7). A tool
/// lives in a file that serves (`serving_files`). Its
/// name comes from its file, `flow_<file>` or `flow_<package>_<file>`. It is
/// what clients take, `[A-Za-z0-9_-]` and 64 characters at most, and unique
/// even to a client that ignores case: a name two files give is no tool.
pub(crate) fn flow_tools(root: &Path) -> Result<Tools, String> {
    versions::answers()?;
    Ok(tools_in(root, |path| versions::running(root, path)))
}

/// The tools served, and the names refused with why.
pub(crate) type Tools = (Vec<(String, String, String)>, BTreeMap<String, String>);

/// `flow_tools` of the sources `read` gives.
pub(crate) fn tools_in(root: &Path, read: impl Fn(&Path) -> Result<Arc<versions::Running>, String>) -> Tools {
    let mut refused = BTreeMap::new();
    // by the name as a client that ignores case reads it
    let mut by_name: BTreeMap<String, Vec<(String, String, String)>> = BTreeMap::new();
    let mut files = serving_files(root);
    // a file whose route another keeps is refused, and serves no tool
    let not_routed = routes_of(&files, &read).1;
    files.retain(|(path, _)| !not_routed.contains_key(path));
    for (path, pkg) in files {
        let Ok(flow) = read(&path) else { continue };
        let Ok(prog) = &flow.prog else { continue };
        let Some(desc) = prog.tool.clone() else { continue };
        let stem = path.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
        let name = if pkg == "default" {
            format!("flow_{stem}")
        } else {
            format!("flow_{pkg}_{stem}")
        };
        let file = path.display().to_string();
        if let Some(why) = tool_name_refusal(root, &name, &file) {
            refused.insert(name, why);
            continue;
        }
        by_name.entry(name.to_ascii_lowercase()).or_default().push((name, file, desc));
    }
    let mut tools = Vec::new();
    for (_, mut given) in by_name {
        if given.len() == 1 {
            tools.push(given.remove(0));
        } else {
            let why = tool_collision(root, &given);
            for (name, _, _) in given {
                refused.insert(name, why.clone());
            }
        }
    }
    (tools, refused)
}

/// `answer`, with the warnings the script `src`, the text of `file`, loads
/// with, when it has some.
pub(crate) fn warned(mut answer: Value, root: &Path, file: &str, src: &str) -> Value {
    if let Ok(prog) = vjs::parse(src) {
        let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(root, Path::new(file)));
        let warnings = [engine.kept_constants(&prog), prog.warnings].concat();
        if !warnings.is_empty() {
            answer["warnings"] = json!(warnings);
        }
    }
    crate::connectors::say_turns(&mut answer, src);
    answer
}

/// A file named from the root, for a refusal.
pub(crate) fn from_root(root: &Path, file: &str) -> String {
    Path::new(file).strip_prefix(root).map_or_else(|_| file.to_string(), |p| p.display().to_string())
}

/// Why `name`, the tool `file` declares, is refused for what it holds: a
/// client may refuse a name outside `[A-Za-z0-9_-]{1,64}`, and with it the
/// whole server. Outside ASCII, no two names that look alike can both pass.
pub(crate) fn tool_name_refusal(root: &Path, name: &str, file: &str) -> Option<String> {
    let file = from_root(root, file);
    if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        return Some(format!(
            "refused: the tool name {name:?}, of {file:?}, holds a character outside A-Z, a-z, 0-9, \
             _ and -, and a client may refuse such a name and the whole server with it: rename \
             the file (ADR-0045)"
        ));
    }
    (name.len() > 64).then(|| {
        format!(
            "refused: the tool name {name}, of {file}, takes {} characters, and a client takes 64 \
             at most: rename the file (ADR-0045)",
            name.len()
        )
    })
}

/// The tools flows and services declare and the runtime serves, as (name,
/// file, description).
pub(crate) fn tool_flows(root: &Path) -> Result<Vec<(String, String, String)>, String> {
    Ok(flow_tools(root)?.0)
}

/// Why a tool name more than one file gives, as (name, file, description),
/// is refused, naming the files from the root. Names that differ only in
/// case are one name to a client that ignores it.
pub(crate) fn tool_collision(root: &Path, given: &[(String, String, String)]) -> String {
    let mut files: Vec<String> = given.iter().map(|(_, file, _)| from_root(root, file)).collect();
    files.sort_unstable();
    let mut names: Vec<&str> = given.iter().map(|(name, _, _)| name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    let named = match names.as_slice() {
        [name] => format!("the tool {name} is"),
        _ => format!("the tools {}, one name to a client that ignores case, are", names.join(" and ")),
    };
    format!(
        "refused: {named} declared by {}: a tool's name is unique, so none of them is served \
         until all but one are renamed (ADR-0045)",
        files.join(" and ")
    )
}

/// The file of the flow tool `name`, None when no file the runtime runs
/// declares it. A name refused is refused here too, with why.
pub(crate) fn flow_tool_file(root: &Path, name: &str) -> Result<Option<String>, String> {
    let (tools, refused) = flow_tools(root)?;
    if let Some(why) = refused.get(name) {
        return Err(why.clone());
    }
    Ok(tools.into_iter().find(|(n, _, _)| n == name).map(|(_, file, _)| file))
}

/// The tools `/mcp` lists. In governed mode the list is the agent's door: the
/// built-in tools `AGENT_DOOR` serves, and the tools flows declare (ADR-0045
/// point 7).
pub(crate) fn mcp_tools(root: &Path, governed: bool) -> Result<Value, String> {
    let mut tools: Vec<Value> = builtin_tools(agent_available())
        .into_iter()
        .filter(|t| !governed || t["name"].as_str().and_then(agent_door) == Some(AgentDoor::Serves))
        .collect();
    // flow-as-tool: dynamic tools declared by `tool "..."` in a flow/service
    for (name, file, desc) in tool_flows(root)? {
        tools.push(json!({
            "name": name,
            "description": action::door::described(root, &file, &desc),
            "inputSchema": input_schema(root, Path::new(&file)),
            "annotations": {"readOnlyHint": only_reads(root, Path::new(&file))},
        }));
    }
    Ok(Value::Array(tools))
}

/// What to send the tool at `path`: the shape it takes (`EVENT`, ADR-0061),
/// as it runs now, else any document.
fn input_schema(root: &Path, path: &Path) -> Value {
    let running = versions::running(root, path).ok();
    match running.as_ref().and_then(|tool| tool.prog.as_ref().ok()?.event.as_deref()) {
        Some(model) => vjs::shape::schema(model, vjs::shape::Dialect::JsonSchema),
        None => json!({"type": "object", "description": "the input event for this flow"}),
    }
}

/// Whether the tool at `path`, as it runs now, changes nothing (ADR-0045).
fn only_reads(root: &Path, path: &Path) -> bool {
    versions::running(root, path).is_ok_and(|tool| tool_reach::reach(root, path, &tool.src).1 == tool_reach::Reach::Reads)
}

/// The tools the runtime itself serves over MCP. `with_agent` adds those that
/// generate by prompt, which need an agent CLI. Governed mode serves them as
/// `AGENT_DOOR` says.
pub(crate) fn builtin_tools(with_agent: bool) -> Vec<Value> {
    let obj = |props: Value, req: Vec<&str>| {
        json!({"type": "object", "properties": props, "required": req})
    };
    let mut tools = vec![
        json!({"name": "vejas_topology", "description": "List running flows, connectors and detect units with their status. Each unit has its `health` (`ok`, `failing`, `held`, `waiting`, `standby`, `stopped`), `failures` in a row, `failing_since`, `last_error_at`, `last_ok_at` and `last_error`, null once it works again. `bus` says whether the connection to the bus is up (`connected`), which nats-server it is (`server`, its version) and, when it is not, `since` when and why the last try failed (`error`). A flow or a sink that holds its message while a system is down has its `hold`: the service, since when, the last error, the probes, the next one, the messages behind (ADR-0040). A detect unit has the consumer it reads, which a unit with state names after its holding of its lease; its status says `standby` while another instance holds that lease (ADR-0020), and `held_by` names that instance, for a singleton source too. A unit that a reload or a restart starts says `waiting`, with since when, until the run it replaces has ended: it takes nothing meanwhile. `dead_letters` says how full the dead-letter queue is: `letters`, `limit` and `oldest`, when its first was stored.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_graph", "description": "The pipeline graph: sources, flows, composed services, destinations, connectors. A connector has the name of its unit without `connector:` (`out`, or `acme:out` in the package `acme`) and its `file` from the root. It shows the files of every package, whether or not they run: `vejas_topology` says which do.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_surface", "description": "The business surface of every flow: mappings, transcoding tables, constants. It shows the files of every package, whether or not they run: `vejas_topology` says which do. Each entry says the `hash` of the text it was read from.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_language", "description": "The VejasScript reference: grammar, builtins, and the rules for flow files and connector manifests. Read this before writing any .vjs.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_vpl_check", "description": "Check a detect unit (a VPL program in detects/ or in a package's detects/, run by the embedded Varpulis engine — ADR-0031): the engine's own verdict, the same refusal a running unit would give. Reads a .vpl file of 1 MiB at most in those directories, and no other file. Returns {ok, warnings}, the engine's warnings as it writes them, or {ok:false, error}.", "inputSchema": obj(json!({"file": {"type": "string", "description": "path of the .vpl file, as detects/<name>.vpl or packages/<pkg>/detects/<name>.vpl"}}), vec!["file"])}),
        json!({"name": "vejas_read", "description": "Read a script file (.vjs) or fixture (.json), then its SHA-256: the `baseline` that vejas_write_flow takes.", "inputSchema": obj(json!({"path": {"type": "string"}}), vec!["path"])}),
        json!({"name": "vejas_write_flow", "description": "Create or overwrite a .vjs script (checked as its unit would load it, hot-reloaded, 1 MiB at most) or a .json fixture. path under flows/, connectors/, or packages/<pkg>/flows|services|fixtures. `baseline`, when given, is the SHA-256 (hex) of the file as you read it: the write is refused when the file says something else now, with its hash. The answer holds the script's `warnings`, when it has some. A new text written out under a name that ends as a credential's is refused, unless it is a plain word, which is warned: store it and give `secret(\"path/key\")`. Refused while a file that changed on the disk waits for a reload, the file's own unit left aside. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.", "inputSchema": obj(json!({"path": {"type": "string"}, "content": {"type": "string"}, "baseline": {"type": "string"}}), vec!["path", "content"])}),
        json!({"name": "vejas_set_literal", "description": "Rewrite one literal of the business surface in place. Leave `key` out for a whole constant. A `key` is the row of that name in a table, else `{row}/map/{field}` for a rule of a mapping, else a new row (`-` and the empty key, when no row has that name, are the whole constant). The text of that value alone is rewritten. A value that is there already writes nothing and answers `{\"ok\": true, \"unchanged\": true}`. With `baseline`, the `hash` of the entry read in vejas_surface, a file that changed since is left as it is and the answer says so, with the new hash. Refused while a file that changed on the disk waits for a reload: reload first. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": ["string", "null"], "description": "entry key, or <row>/map/<field> for a rule of a mapping; left out for a whole constant"}, "value": {}, "baseline": {"type": "string"}}), vec!["file", "name", "value"])}),
        json!({"name": "vejas_rollback_literal", "description": "Roll a business-surface literal back one promote (from the audit trail): each rollback takes back one more, and says when there is nothing before. Rollback is itself an audited promote — forward-only, hot-reloaded, a version in a cluster, previewable first with vejas_replay_literal. A key the promote added is removed. Returns {restored, was, rolled_back_promote_ts}. The audit goes through the masks: its record names in masked which of before and after it did not keep, and a rollback to a value that was not kept writes nothing and answers so. Refused while a file that changed on the disk waits for a reload: reload first. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": ["string", "null"], "description": "entry key, or <row>/map/<field> for a rule of a mapping; left out for a whole constant"}}), vec!["file", "name"])}),
        json!({"name": "vejas_time_travel", "description": "Time-travel (ADR-0021): replay a window of REAL persisted traffic through a whole CANDIDATE version of a flow and diff its emissions against the current effective version, joined by stream sequence. Read-only, the bus untouched, a candidate's emits never reach a real subject. Use to preview an arbitrary rewrite (not just one literal) before promoting it. Returns {events, changed, not_recorded, results:[{seq, before, after, changed, hidden?}], differences_shown?, differences?, stopped?}: `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded, named in that run's `not_recorded`. A run that the shared bound refuses (VEJAS_RUNS_MAX_BYTES) ends the call with that error: nothing is compared. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps and 30 s: once they took either, the call runs no more events, and `stopped` says how many of how many were compared. Events are read, run and let go one at a time. The results take 64 MiB of JSON at most, the events that changed nothing half of it: past it no more result is listed, the counts go on, and `differences_shown` and `differences` say how many of the changes are listed. The candidate takes at most 1 MiB. `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs: any other is refused.", "inputSchema": obj(json!({"file": {"type": "string"}, "candidate": {"type": "string", "description": "the whole candidate VejasScript source"}, "n": {"type": "integer", "description": "how many recent events to replay (default 20)"}}), vec!["file", "candidate"])}),
        json!({"name": "vejas_canary_start", "description": "Start a canary (ADR-0021): shadow-follow a flow's LIVE traffic and diff a candidate version against the current effective version as events arrive, accumulating a diff. Read-only (shadow — no real emit). Refuses if a canary is already running for the flow. At most VEJAS_CANARIES canaries run at once, 2 by default: past that a start is refused with the reason, and nothing waits; a stopped canary gives its place back once its current run ends. Auto-stops if the live version changes under it (reason in status). Each run has the budget any run has (vejas_language), and the canary keeps its last 500 results. The canaries keep 64 MiB of results' JSON at most between them: when room is needed, a stopped canary's results go first, oldest first, then a running one's. The candidate takes at most 1 MiB. `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs: any other is refused.", "inputSchema": obj(json!({"file": {"type": "string"}, "candidate": {"type": "string", "description": "the whole candidate VejasScript source"}}), vec!["file", "candidate"])}),
        json!({"name": "vejas_canary_status", "description": "Read a canary's accumulating diff: {running, events, changed, not_recorded, dropped, stop_reason, results_kept, results:[{seq, before, after, changed, hidden?}]}. `results` lists a hundred at most, those that changed first, then the others, the newest first in each; `results_kept` says how many there are. `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded, or because the shared bound refused a run (VEJAS_RUNS_MAX_BYTES). `dropped` counts its results let go to keep the canaries' results within 64 MiB. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_canary_stop", "description": "Stop a running canary for a flow (its shadow consumer exits; the last diff stays readable).", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_propose", "description": "Submit a governed change PROPOSAL for a human to approve in the panel (ADR-0024) — you can propose but never approve. kind='set_literal' (payload {file, name, key, value}) or kind='version' (payload {file, candidate: whole source}). `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs, or outside a cluster a service's file, services/<name>.vjs or packages/<pkg>/services/<name>.vjs: any other is refused, and so is a file that declares a driver, or a version whose candidate declares one. The proposal is kept under the file's path from the root, as the runtime names it (flows//x.vjs is kept as flows/x.vjs). A version's candidate must parse. A proposal takes at most 512 KiB of JSON, its candidate and its evidence included, and at most VEJAS_PROPOSALS_PENDING_MAX proposals (20 by default) wait at once: past either, or when the queue's bucket is full, it is refused with the reason. The proposal carries the change a person reads before approving it: a line diff of what approving writes against the source the flow runs (its version when one runs, otherwise its file), every line, a credential masked at its own value; approving writes where that source comes from. A change past 500 lines or 64 KiB is refused, so propose it in smaller parts, and so is a file whose values have more than 4 MiB of paths between them, or a path longer than 4 KiB. A proposal never changes a value the panel masks, a credential, nor which of two definitions of one runs: it is refused, and a person changes one in the secret store or in the repository. Attach `evidence` you gathered (vejas_time_travel results, vejas_canary stats) — the panel shows it below the change, marked as yours, and flags 'no evidence' loudly. The proposal is pinned to the current baseline and auto-expires if a deploy/promote moves it, or once it waited half the age the queue keeps a record (3.5 days by default). Returns the stored proposal (id, status:pending, change, created_at), with the candidate's `warnings` when it has some.", "inputSchema": obj(json!({"kind": {"type": "string"}, "payload": {"type": "object"}, "evidence": {"type": "object"}}), vec!["kind", "payload"])}),
        json!({"name": "vejas_proposals", "description": "List the proposal queue with status (pending/approving/approved/failed/rejected/expired) and evidence, or with `id` that one entry alone. The action of a tool that acts goes pending/running/done/failed/rejected/expired/unknown, and shows its card as `change` and, once made, its `outcome`; an expired or failed one says why in `reason`, and so does a pending one that an approval did not apply, or that was made on another file than the one here. For an `unknown` one, whether its call was made is not known: look at the system it acts on, and do not propose it again before. Read-only. Approve/reject are human panel actions, not tools.", "inputSchema": obj(json!({"id": {"type": "string"}}), vec![])}),
        json!({"name": "vejas_replay_literal", "description": "Shadow-replay a proposed literal change against REAL persisted traffic: hydrate the flow's recent events from JetStream (read-only, the bus untouched — falls back to the in-memory trace ring when the stream is empty or the flow has no bus source), rerun them against the current AND the patched script, and return the before/after emit diff (with `source`: jetstream|trace-ring). `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded. A run that the shared bound refuses (VEJAS_RUNS_MAX_BYTES) ends the call with that error: nothing is compared. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps and 30 s: once they took either, the call runs no more events, and `stopped` says how many of how many were compared. Events are read, run and let go one at a time. The results take 64 MiB of JSON at most, the events that changed nothing half of it: past it no more result is listed, the counts go on, and `differences_shown` and `differences` say how many of the changes are listed. Nothing is written — promote with vejas_set_literal.", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": ["string", "null"], "description": "entry key, or <row>/map/<field> for a rule of a mapping; left out for a whole constant"}, "value": {}, "n": {"type": "integer", "description": "how many recent events to replay (default 20)"}}), vec!["file", "name", "value"])}),
        json!({"name": "vejas_preview", "description": "Run a flow on its fixture and return the emitted messages, `respond` (what it answers, or null) and the final pipeline.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_run_flow", "description": "Run any flow on a supplied input event and return its emits with their options, and `respond` ({status, body, type, base64}) when it answers (does not touch the bus). A flow that reads `envelope` is given the optional envelope ({key, headers, time, id, subject}), else an empty one. A flow that reads `received()` is given `received` (an instant, as `2027-01-01T00:39:12.123Z`), else the moment, and the answer says which.", "inputSchema": obj(json!({"file": {"type": "string"}, "input": {"type": "object"}, "envelope": {"type": "object"}, "received": {"type": "string"}}), vec!["file", "input"])}),
        json!({"name": "vejas_events", "description": "The most recent events processed by the flows — subject, ok/error, emitted subjects, payload preview — newest first: the newest 100 of all units, or 50 of one, since the runtime started. Optional filter: flow (e.g. \"flow:stripe_alerts\").", "inputSchema": obj(json!({"flow": {"type": "string"}}), vec![])}),
        json!({"name": "vejas_reload", "description": "Rescan flows and packages; start new, stop removed, restart changed. It waits on no run: a unit restarted starts once the run it replaces has ended, and says `waiting` until then. Refused in governed mode, where a human decides when code starts: a change an approval applies reloads on its own. A unit runs the text it was loaded with until a reload takes its file. With VEJAS_API_CLIENTS_FILE set, it reads that file again too and answers `api_clients`.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_drivers", "description": "List the available connector drivers (name, kind, description) for writing connector manifests.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_secrets", "description": "The secret references declared by flows and connectors, who uses each, and whether it RESOLVES against the store — references and statuses only, never values.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_set_secret", "description": "Write one secret value into the store (rotation included) and restart the units that reference it. WRITE-ONLY: no surface ever returns the value.", "inputSchema": obj(json!({"ref": {"type": "string", "description": "the secret(\"path/key\") reference"}, "value": {"type": "string"}}), vec!["ref", "value"])}),
        json!({"name": "vejas_test_connector", "description": "Synchronously test one connector instance: evaluate its manifest with the real secrets and reach the remote side with the driver's probe, which can act there (an http-out probe POSTs its TEST_BODY, an exec probe runs its CMD). Returns {ok, detail} in plain words. Refused in governed mode: a human tests a connector from the panel, with the approval token.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_provision", "description": "Instantiate a tenant package from a template (templates/<name>/, ${param} substitution, every file checked as its unit would load it, hot-started). Returns created files, the units `started` and those `refused` with the reason, waiting 3 s at most (a unit that has not said by then is in `starting`), and the secret references left to write. Refuses an existing package unless force (which overwrites template-rendered files). A template that writes a credential out is refused (it takes `secret()`), and a param that a `CMD` holds takes letters, digits and `_./:=@%+,-`, and does not begin with `-`. Refused while a file that changed on the disk waits for a reload and is not of a file it writes.", "inputSchema": obj(json!({"template": {"type": "string"}, "tenant_slug": {"type": "string"}, "params": {"type": "object"}, "force": {"type": "boolean"}}), vec!["template", "tenant_slug"])}),
        json!({"name": "sap_list", "description": "List SAP function modules (BAPIs/RFCs) on the live system whose name matches a pattern (SAP wildcards, e.g. \"BAPI_USER*\"). Needs one exec-rpc connector whose CMD starts the SAP bridge, vejas-sap-rfc: with none, or with several, the sap_* tools are refused.", "inputSchema": obj(json!({"pattern": {"type": "string"}}), vec![])}),
        json!({"name": "sap_describe", "description": "Describe a SAP function module's interface: every parameter's name, direction (import/export/changing/tables), type and length. Read this before sap_call.", "inputSchema": obj(json!({"func": {"type": "string"}}), vec!["func"])}),
        json!({"name": "sap_call", "description": "Call a SAP function module (BAPI/RFC) on the live system and return its outputs. `import` values may be scalars, structures (a JSON object) or tables (an array of row objects); every EXPORT/CHANGING scalar & structure and every TABLES parameter comes back auto-marshalled from metadata. `max_rows` caps table output. E.g. func=\"RFC_READ_TABLE\", import={\"QUERY_TABLE\":\"T000\"}. A BAPI that changes something needs `commit: true`: without it SAP saves nothing. With it, a RETURN of type E or A is rolled back and answered `ok:false`, else the change is committed. Refused in governed mode: a function can change the system, and no human approved the call.", "inputSchema": obj(json!({"func": {"type": "string"}, "import": {"type": "object"}, "max_rows": {"type": "integer"}, "commit": {"type": "boolean"}}), vec!["func"])}),
        json!({"name": "sap_send_idoc", "description": "Send an IDoc INTO SAP via transactional RFC, once for one `tid`. `control` is the EDI_DC40 control record (e.g. {TABNAM:\"EDI_DC40\", IDOCTYP:\"MATMAS05\", MESTYP:\"MATMAS\", SNDPRN, SNDPRT:\"LS\", RCVPRN, RCVPRT:\"LS\", DIRECT:\"2\"}); `data` is the array of EDI_DD40 segments ({SEGNAM, SDATA}). SAP takes one IDoc for one `tid`: pass the same one, derived from an idempotency key, each time the same IDoc is sent; a `tid` that is not 24 characters is sent as 24 digits of its SHA-256. Omit it for a new one. Returns the transaction id. Refused in governed mode: no human approved the send.", "inputSchema": obj(json!({"control": {"type": "object"}, "data": {"type": "array"}, "tid": {"type": "string"}}), vec!["control", "data"])}),
        json!({"name": "vejas_trace", "description": "What happened to one business event, end to end, from the trace record (ADR-0034). With `trace_id` (32 hex digits, as /events, vejas_events and every dead letter give it): the hops the event went through, in the order they started (200 and 1 MB at most: those that failed, then the first and the last; `hops_in_record`, `not_shown` and `failed` count them all, and `read` says where the reading of a longer trace stopped), each with unit, subject, delivery attempt, flow version, the subjects it emitted, the payload it received (credential-named keys masked, vault values taken out), the statements each flow ran with their line of code, a sink's downstream answer, the error and whether it was dead-lettered. With `search` instead (an order number, a customer id, any text): the latest traces whose payloads, subjects, units or errors mention it (a tool's run also by the tool's name and by its caller's trace id), newest first; read one of them by its trace_id. `ok`, `error` and `failed` (the unit) of each are those of its whole event, `found` says how many events mention the text, whatever `limit` is, and `cut` how many of the hops read carried a long message, of which the record keeps the first 2 KB: what comes after is not searched. `unread` counts the hops of the traces listed that were not read: an event that failed there still shows `ok`. Answer from the record, not from a guess.", "inputSchema": obj(json!({"trace_id": {"type": "string"}, "search": {"type": "string"}, "limit": {"type": "integer"}}), vec![])}),
        json!({"name": "vejas_dlq", "description": "List dead letters — poison messages parked in the DLQ (ADR-0015) instead of dropped: unit, original subject, attempts, last error, payload, each with a `seq` for replay/purge, and a `trace_id` for `vejas_trace`. Newest first, 100 unless `limit` says, at most 200; `letters` is how many the queue holds. A payload past 16 KB is cut there, and one that is not text shows its length in `bytes`.", "inputSchema": obj(json!({"limit": {"type": "integer"}}), vec![])}),
        json!({"name": "vejas_dlq_replay", "description": "Replay dead letters — re-inject each to its ORIGINAL subject, for the unit it died in alone (no other consumer of the subject runs it), so the (now corrected) flow reprocesses it, then remove it from the DLQ. The letter of an alert a stream refused (`emit`) goes to its subject for every reader. A letter that no unit would take (its unit removed, or reading another subject now) stays, and `errors` says why, as does one whose payload was cut to fit (`cut`). Name them with exactly one of `seq` (one letter), `unit` (a unit's) or `all: true`; several go back in the order their events came on the bus. `unit` and `all` take `up_to`, the last sequence to touch: a letter after it stays. Do this AFTER fixing the cause (vejas_set_literal, previewed with vejas_replay_literal). Refused in governed mode: a human replays them in the panel, after approving the fix.", "inputSchema": obj(json!({"seq": {"type": "integer", "minimum": 1}, "unit": {"type": "string"}, "all": {"type": "boolean", "enum": [true]}, "up_to": {"type": "integer", "minimum": 1}}), vec![])}),
        json!({"name": "vejas_dlq_purge", "description": "Discard dead letters without replaying. Name them with exactly one of `seq` (one letter), `unit` (a unit's) or `all: true`. `unit` and `all` take `up_to`, the last sequence to touch: a letter after it stays. Refused in governed mode: a human discards them in the panel.", "inputSchema": obj(json!({"seq": {"type": "integer", "minimum": 1}, "unit": {"type": "string"}, "all": {"type": "boolean", "enum": [true]}, "up_to": {"type": "integer", "minimum": 1}}), vec![])}),
    ];
    // generation-by-prompt shells out to the agent CLI: only advertised where
    // one exists (the stock container has none — external agents write .vjs)
    if with_agent {
        tools.push(json!({"name": "vejas_new_flow", "description": "Ask the agent to write a new VejasScript flow from a natural-language request; it lands running. Refused while a file that changed on the disk waits for a reload; if one changes while the agent writes, the new file is written and does not run, and `not_running` says why.", "inputSchema": obj(json!({"prompt": {"type": "string"}}), vec!["prompt"])}));
        tools.push(json!({"name": "vejas_new_connector", "description": "Ask the agent to write a new connector manifest from a natural-language request (picks a driver, writes config, uses secret() for credentials); it lands running. Refused while a file that changed on the disk waits for a reload; if one changes while the agent writes, the new file is written and does not run, and `not_running` says why.", "inputSchema": obj(json!({"prompt": {"type": "string"}}), vec!["prompt"])}));
    }
    tools
}

/// The file of the flow whose tool `name` is, None for a built-in tool; or
/// why the door refuses the call before any tool runs (ADR-0045 point 7).
pub(crate) fn mcp_tool_door(root: &Path, name: &str) -> Result<Option<String>, String> {
    // A name the list does not know is a flow's tool, by the name tools/list
    // shows, and none when two files give it or clients may not take it.
    let flow_file = if agent_door(name).is_none() { flow_tool_file(root, name)? } else { None };
    // Governed mode serves what its list says, and a tool it does not know only
    // when a flow declares it (ADR-0024): the arms of `mcp_call` gate their
    // own writes too, and this stops the tools that act before any of them runs.
    if require_approval() {
        if let Some(why) = governed_refusal(name, flow_file.is_some()) {
            return Err(why);
        }
    }
    Ok(flow_file)
}

const TOOLS_THAT_SHOW_MESSAGES: [&str; 8] = [
    "vejas_canary_start",
    "vejas_canary_status",
    "vejas_dlq",
    "vejas_events",
    "vejas_preview",
    "vejas_replay_literal",
    "vejas_time_travel",
    "vejas_trace",
];

/// Call the tool `name`, past its door (`mcp_tool_door`): `flow_file` is the
/// flow whose tool it is, None for a built-in tool.
pub(crate) fn mcp_call(
    root: &Path,
    registry: &Registry,
    name: &str,
    args: &Value,
    flow_file: Option<String>,
    incoming: Option<&trace::Context>,
) -> Result<Value, String> {
    let text = |v: String| Ok(json!({"content": [{"type": "text", "text": v}]}));
    // as the HTTP routes: no message is shown before every secret had an answer
    if TOOLS_THAT_SHOW_MESSAGES.contains(&name) {
        if let Some(why) = secrets::withheld(public::on()) {
            return Err(why);
        }
    }
    match name {
        "vejas_topology" => text(as_shown(topology_json(registry, root)).to_string()),
        "vejas_graph" => text(graph_json(root)?.to_string()),
        "vejas_surface" => text(surface_json(root)?.to_string()),
        "vejas_read" => {
            let p = args["path"].as_str().ok_or("path required")?;
            let path = guard_path(root, p).ok_or("path not allowed")?;
            there(root, &path)?;
            let read = shown_source(root, &path)?;
            let hash = format!("The SHA-256 of this file, the `baseline` of vejas_write_flow: {}", file_hash(&read));
            Ok(json!({"content": [{"type": "text", "text": read}, {"type": "text", "text": hash}]}))
        }
        "vejas_language" => text(LANGUAGE_VJS.to_string()),
        "vejas_vpl_check" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let src = read_detect(root, file)?;
            match check_detect(&src) {
                Ok(warnings) => text(json!({"ok": true, "file": file, "warnings": warnings}).to_string()),
                Err(e) => text(json!({"ok": false, "file": file, "error": e}).to_string()),
            }
        }
        "vejas_events" => text(events_json(args["flow"].as_str())),
        "vejas_write_flow" => {
            approval_gate()?;
            cluster_write_guard()?;
            only_fields(args, &["path", "content", "baseline"])?;
            let p = args["path"].as_str().ok_or("path required")?;
            let content = args["content"].as_str().ok_or("content required")?;
            let path = guard_path(root, p).ok_or("path not allowed")?;
            if !p.ends_with(".vjs") && !p.ends_with(".json") {
                return Err("only .vjs or .json files".into());
            }
            let answer = write_file(registry, root, &path, content, args.get("baseline"), "mcp")?;
            text(answer.to_string())
        }
        "vejas_set_literal" => {
            approval_gate()?;
            let edit = edit_of(args, LIVE_FIELDS)?;
            let out = set_literal_now(registry, root, edit.file, edit.name, edit.key, edit.value, edit.baseline, "mcp")?;
            text(out.to_string())
        }
        "vejas_rollback_literal" => {
            approval_gate()?;
            let edit = edit_of(args, ROLLBACK_FIELDS)?;
            let out = rollback_literal(registry, root, edit.file, edit.name, edit.key, "rollback:mcp")?;
            text(out.to_string())
        }
        "vejas_replay_literal" => {
            let edit = edit_of(args, REPLAY_FIELDS)?;
            let n = replay_count(args)?;
            text(replay_literal(root, edit.file, edit.name, edit.key, edit.value, n)?)
        }
        "vejas_time_travel" => {
            only_fields(args, &["file", "candidate", "n"])?;
            let file = args["file"].as_str().ok_or("file required")?;
            let candidate = args["candidate"].as_str().ok_or("candidate required")?;
            let n = replay_count(args)?;
            text(time_travel(root, file, candidate, n)?)
        }
        "vejas_canary_start" => {
            only_fields(args, &["file", "candidate"])?;
            let file = args["file"].as_str().ok_or("file required")?;
            let candidate = args["candidate"].as_str().ok_or("candidate required")?;
            text(as_shown(canary_start(root, file, candidate)?).to_string())
        }
        "vejas_canary_status" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(canary_read(root, file)?)
        }
        "vejas_canary_stop" => {
            only_fields(args, &["file"])?;
            let file = args["file"].as_str().ok_or("file required")?;
            text(as_shown(canary_stop(root, file)?).to_string())
        }
        "vejas_propose" => {
            let kind = args["kind"].as_str().ok_or("kind required")?;
            let payload = args["payload"].clone();
            let evidence = args.get("evidence").cloned().unwrap_or(Value::Null);
            let text_of = |key: &str| payload[key].as_str().unwrap_or_default().to_string();
            let (file, candidate) = (text_of("file"), text_of("candidate"));
            let answer = submit_proposal(root, kind, payload, "mcp", evidence)?;
            text(warned(answer, root, &file, &candidate).to_string())
        }
        "vejas_proposals" => {
            let listed = match args.get("id").filter(|id| !id.is_null()) {
                Some(id) => {
                    let id = id.as_str().ok_or("id is the text of an entry's id")?;
                    reconcile_one(root, id)?.into_iter().collect()
                }
                None => reconcile_and_list(root)?,
            };
            text(json!({"proposals": proposals_shown(listed)}).to_string())
        }
        "vejas_preview" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(preview_json(root, file)?)
        }
        "vejas_run_flow" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let received = match args.get("received").filter(|at| !at.is_null()) {
                Some(at) => {
                    let text = at.as_str().ok_or("received: it is no text")?;
                    vjs::instant_of(text).map_err(|why| format!("received: {why}"))?
                }
                None => now_millis(),
            };
            let ran = run_flow_on_input(root, file, &args["input"], args.get("envelope"), received)?;
            text(shown_run(ran)?.to_string())
        }
        "vejas_new_flow" => {
            approval_gate()?;
            cluster_write_guard()?;
            only_fields(args, &["prompt"])?;
            let prompt = args["prompt"].as_str().ok_or("prompt required")?;
            drop(refuse_unreloaded(registry, root, Vec::new(), |_| true)?);
            let res = generate_flow(root, prompt, "mcp")?;
            text(run_generated(registry, root, res).to_string())
        }
        "vejas_new_connector" => {
            approval_gate()?;
            cluster_write_guard()?;
            only_fields(args, &["prompt"])?;
            let prompt = args["prompt"].as_str().ok_or("prompt required")?;
            drop(refuse_unreloaded(registry, root, Vec::new(), |_| true)?);
            let res = generate_connector(root, prompt, "mcp")?;
            text(run_generated(registry, root, res).to_string())
        }
        "vejas_reload" => text(reload_answer(registry, root).to_string()),
        "vejas_drivers" => {
            let list: Vec<Value> = connectors::catalog()
                .into_iter()
                .map(|(n, k, a)| json!({"driver": n, "kind": k, "about": a}))
                .collect();
            text(Value::Array(list).to_string())
        }
        "vejas_secrets" => text(secrets_json(root)),
        "vejas_set_secret" => {
            approval_gate()?;
            // A shared Vault backend is cluster-safe; a local FileStore is not
            // (one instance's file only). Vault stays allowed, local refuses.
            if cluster::clustered() && secrets::default_store().kind() != "vault" {
                return Err("clustered: a local-file secret store would be written on \
                    one instance only — use a shared Vault backend, see ADR-0020"
                    .into());
            }
            only_fields(args, &["ref", "value"])?;
            let r = args["ref"].as_str().ok_or("ref required")?;
            let v = args["value"].as_str().ok_or("value required")?;
            if v.is_empty() {
                return Err("empty value".into());
            }
            text(set_secret(registry, root, r, v, "mcp")?.to_string())
        }
        "vejas_test_connector" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(as_shown(probe_connector(root, file)).to_string())
        }
        "vejas_provision" => {
            approval_gate()?;
            cluster_write_guard()?;
            only_fields(args, &["template", "tenant_slug", "params", "force"])?;
            let template = args["template"].as_str().ok_or("template required")?;
            let slug = args["tenant_slug"].as_str().ok_or("tenant_slug required")?;
            let params = args["params"].as_object().cloned().unwrap_or_default();
            let force = args["force"].as_bool().unwrap_or(false);
            text(provision(registry, root, template, slug, &params, force, "mcp")?.to_string())
        }
        "sap_list" => {
            let pattern = args.get("pattern").and_then(|v| v.as_str()).unwrap_or("*");
            text(sap_rpc_request(root, &json!({"op": "list", "pattern": pattern}))?.to_string())
        }
        "sap_describe" => {
            let func = args["func"].as_str().ok_or("func required")?;
            text(sap_rpc_request(root, &json!({"op": "describe", "func": func}))?.to_string())
        }
        "sap_call" => {
            let func = args["func"].as_str().ok_or("func required")?;
            let mut op = json!({"op": "call", "func": func});
            if let Some(imp) = args.get("import") {
                op["import"] = imp.clone();
            }
            if let Some(mr) = args.get("max_rows") {
                op["max_rows"] = mr.clone();
            }
            if let Some(commit) = args.get("commit") {
                op["commit"] = commit.clone();
            }
            text(sap_rpc_request(root, &op)?.to_string())
        }
        "sap_send_idoc" => {
            let mut op = json!({"op": "send_idoc"});
            op["control"] = args.get("control").cloned().unwrap_or(json!({}));
            op["data"] = args.get("data").cloned().unwrap_or(json!([]));
            if let Some(t) = args.get("tid") {
                op["tid"] = t.clone();
            }
            text(sap_rpc_request(root, &op)?.to_string())
        }
        "vejas_dlq" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(100).min(200) as usize;
            let (dead_letters, letters) = dlq_list(limit)?;
            text(json!({"dead_letters": dead_letters, "letters": letters}).to_string())
        }
        "vejas_trace" => {
            let found = match (args["trace_id"].as_str(), args["search"].as_str()) {
                (Some(id), _) => trace_view(root, id, traces::TOOL),
                (None, Some(search)) => {
                    trace_search(search, args["limit"].as_u64().unwrap_or(20) as usize)
                }
                (None, None) => Err((400, "give a trace_id, or a search".into())),
            };
            text(found.map_err(|(_, e)| e)?.to_string())
        }
        "vejas_dlq_replay" => {
            dlq_agent_gate()?;
            text(dlq_replay(root, registry, &Asked::read(args)?, "mcp")?.to_string())
        }
        "vejas_dlq_purge" => {
            dlq_agent_gate()?;
            text(dlq_purge(root, &Asked::read(args)?, "mcp")?.to_string())
        }
        other => {
            // flow-as-tool (ADR-0045): a tool that reads runs, one that acts
            // waits for a person, and where no one can approve it is shown
            if let Some(file) = flow_file {
                let note = match action::door::call(root, other, &file, args, incoming)? {
                    action::door::Called::Answered(result) => return Ok(result),
                    action::door::Called::Shown(note) => note,
                };
                let mut shown = shown_run(run_flow_on_input(root, &file, args, None, now_millis())?)?;
                if let Some(note) = note {
                    shown["note"] = note.into();
                }
                text(shown.to_string())
            } else {
                Err(format!("unknown tool {other:?}"))
            }
        }
    }
}

/// Answer one JSON-RPC call, and say what became of it for the agent's
/// trace: served, refused by the door, or served and stopped by a bound.
/// `incoming` is the trace of the request the call came in.
pub(crate) fn mcp_dispatch(
    root: &Path,
    registry: &Registry,
    req: &Value,
    incoming: Option<&trace::Context>,
) -> (Option<Value>, AgentOutcome) {
    let id = req.get("id").cloned();
    let method = req["method"].as_str().unwrap_or("");
    let ok = |result: Value| {
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    };
    let err = |code: i64, msg: String| {
        Some(json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}}))
    };
    let failed = |e: String| ok(json!({"content": [{"type": "text", "text": format!("error: {e}")}], "isError": true}));
    let served = match method {
        "initialize" => ok(json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {"listChanged": true}},
            "serverInfo": {"name": "vejas", "version": env!("CARGO_PKG_VERSION")},
        })),
        "notifications/initialized" | "notifications/cancelled" => None, // notifications: no reply
        "ping" => ok(json!({})),
        "tools/list" => match mcp_tools(root, require_approval()) {
            Ok(tools) => ok(json!({"tools": tools})),
            Err(why) => err(-32603, why),
        },
        "tools/call" => {
            let params = &req["params"];
            let name = params["name"].as_str().unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let flow_file = match mcp_tool_door(root, name) {
                Ok(file) => file,
                Err(why) => return (failed(why), AgentOutcome::Door),
            };
            // what an earlier call left noted is not this one's
            budget::noted();
            noted_no_place();
            let reply = match mcp_call(root, registry, name, &args, flow_file, incoming) {
                Ok(result) => ok(result),
                Err(e) => failed(e),
            };
            let outcome = if noted_no_place() {
                AgentOutcome::Slots
            } else if budget::noted() {
                AgentOutcome::Budget
            } else {
                AgentOutcome::Served
            };
            return (reply, outcome);
        }
        _ => err(-32601, format!("method not found: {method}")),
    };
    (served, AgentOutcome::Served)
}

/// What a JSON-RPC call names in the agent's trace: its method, and the tool
/// a `tools/call` calls. Never its arguments.
pub(crate) fn mcp_named(call: &Value) -> String {
    let method = call.get("method").and_then(Value::as_str).unwrap_or("(no method)");
    match call.pointer("/params/name").and_then(Value::as_str) {
        Some(tool) if method == "tools/call" => format!("{method} {tool}"),
        _ => method.to_string(),
    }
}

/// At most this many calls in one JSON-RPC batch on governed `/mcp`
/// (ADR-0045 point 7).
pub(crate) const MCP_BATCH_MAX: usize = 10;

/// 405: `/mcp` takes a `POST`.
fn post_alone(request: tiny_http::Request) {
    let allow = tiny_http::Header::from_bytes(&b"Allow"[..], &b"POST"[..]).unwrap();
    let answer = tiny_http::Response::from_string("/mcp takes POST").with_status_code(405).with_header(allow);
    let _ = request.respond(answer);
}

/// `/mcp`: JSON-RPC 2.0, one call or a batch, behind its door (`mcp_door`).
/// In governed mode a batch holds `MCP_BATCH_MAX` calls at most, and each call
/// on the agent's credential, in every mode, counts against its rate
/// (`VEJAS_AGENT_RATE`): past it, the call is refused with the reason, and
/// nothing waits.
pub(crate) fn serve_mcp(mut request: tiny_http::Request, registry: &Registry, root: &Path) {
    if *request.method() != tiny_http::Method::Post {
        // no route, for the agent's credential as for any
        if agent_token().is_some_and(|t| bearer_authorized(&request, &t)) {
            agent_trace(&format!("{} /mcp", request.method()), AgentOutcome::Closed);
        }
        // a client that asks for a stream, or ends a session: there is neither
        if matches!(request.method(), tiny_http::Method::Get | tiny_http::Method::Delete) {
            return post_alone(request);
        }
        return respond(request, 404, "not found".into(), "text/plain");
    }
    let governed = require_approval();
    let door = mcp_door(governed, agent_token().as_deref(), write_token().as_deref(), |t| {
        bearer_authorized(&request, t)
    });
    let caller = match door {
        Ok(caller) => caller,
        Err((code, why)) => return respond(request, code, why, "text/plain"),
    };
    // for a tool that reads, whose run names its caller's trace
    let incoming = request_trace(&request);
    let body = match read_body(&mut request) {
        Ok(body) => body,
        Err(why) => return respond(request, 400, why, "text/plain"),
    };
    let (batch, calls) = match body {
        Value::Array(calls) => (true, calls),
        one => (false, vec![one]),
    };
    let agent = caller == McpCaller::Agent;
    if governed && calls.len() > MCP_BATCH_MAX {
        if agent {
            agent_trace(&format!("a batch of {} calls", calls.len()), AgentOutcome::Batch);
        }
        let why = format!(
            "refused: governed /mcp takes at most {MCP_BATCH_MAX} calls in one batch, and this \
             one holds {} (ADR-0045)",
            calls.len()
        );
        let reply = json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": why}});
        return respond(request, 400, reply.to_string(), "application/json");
    }
    let rate = agent_rate_set().unwrap_or(AGENT_RATE_DEFAULT);
    let mut limited = false;
    let replies: Vec<Value> = calls
        .iter()
        .filter_map(|call| {
            if agent {
                let refused = {
                    let mut made = AGENT_CALLS.lock().unwrap_or_else(|e| e.into_inner());
                    agent_call(&mut made, rate, Instant::now()).err()
                };
                if let Some(wait) = refused {
                    limited = true;
                    agent_trace(&mcp_named(call), AgentOutcome::Rate);
                    let why = format!(
                        "refused: the agent's credential takes at most {rate} calls a minute \
                         (VEJAS_AGENT_RATE), and the next is taken in {} s; nothing waits \
                         (ADR-0045)",
                        (wait.as_millis() as u64).div_ceil(1000).max(1)
                    );
                    let id = call.get("id").cloned().unwrap_or(Value::Null);
                    return Some(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32000, "message": why}}));
                }
            }
            let (reply, outcome) = mcp_dispatch(root, registry, call, incoming.as_ref());
            if agent {
                agent_trace(&mcp_named(call), outcome);
            }
            reply
        })
        .collect();
    if batch {
        if replies.is_empty() {
            return respond(request, 202, String::new(), "application/json");
        }
        return respond(request, 200, Value::Array(replies).to_string(), "application/json");
    }
    match replies.into_iter().next() {
        // a tool whose run found no room among the runs
        Some(reply) if budget::crowded() => again(request, reply.to_string()),
        Some(reply) => respond(request, if limited { 429 } else { 200 }, reply.to_string(), "application/json"),
        None => respond(request, 202, String::new(), "application/json"),
    }
}

/// What the call of a shown run returns: its emits, what the flow answers
/// when it answers, and what `received()` gave it when the flow read it.
fn shown_run(shown: Shown) -> Result<Value, String> {
    let mut answer = json!({"emits": shown.emits});
    if let Some(respond) = shown.respond {
        answer["respond"] = respond;
    }
    if let Some(at) = shown.received {
        answer["received"] = vjs::instant_text(at)?.into();
    }
    Ok(answer)
}
