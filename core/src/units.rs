//! What runs: kinds, specs, handles, the scan, start, replace, reload and the connectors' supervisor.

use vejas_connector::hold::{Acts, Held};
use vejas_connector::environment;
use vejas_connector::settings::letters_apart;
use vejas_connector::{HopEvent, Host};

use super::*;
use crate::configured;
use crate::connectors::places;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::Component;

#[derive(Clone, PartialEq)]
pub(crate) enum Kind {
    Flow,
    Connector,
    /// A pattern-detection unit (ADR-0031): a VPL program under `detects/`,
    /// run by the embedded Varpulis engine.
    Detect,
}

#[derive(Clone)]
pub(crate) struct Spec {
    pub(crate) name: String,
    pub(crate) path: PathBuf,
    pub(crate) pkg: String,
    pub(crate) kind: Kind,
    pub(crate) mtime: u64,
    pub(crate) digest: u64,
}

impl Spec {
    /// Its file's time and a digest of its text: a file that differs by either
    /// is another one.
    pub(crate) fn file(&self) -> (u64, u64) {
        (self.mtime, self.digest)
    }
}

pub(crate) struct ProcState {
    pub(crate) status: String,
    pub(crate) restarts: u64,
    pub(crate) started_at: Option<u64>,
    /// What the supervision says; the rest of a unit's health is
    /// [`health`]'s.
    pub(crate) last_error: health::Supervision,
    /// While a flow or a sink holds its message because a system is down
    /// (ADR-0040): the service, since when, the last error, the probes, the
    /// next one.
    pub(crate) hold: Option<Value>,
    /// The consumer a detect unit reads now: under a lease, its holding's
    /// (`detect-seq-41-9f3a2c1b0e7d6a54`), which a new holder makes again
    /// under another name. None while it stands by, and for a unit that
    /// reads none.
    pub(crate) consumer: Option<String>,
    /// The place of a connector that keeps something ([`Ctx::place`]), once
    /// the bus said it.
    ///
    /// [`Ctx::place`]: connectors::Ctx::place
    pub(crate) place: Option<String>,
    /// The subjects it reads, as it last started to: what a replay of its
    /// dead letter asks. Empty until then.
    pub(crate) reads: Vec<String>,
    /// The values of the environment that the program it runs holds, by
    /// name: a version reads some that its file does not.
    pub(crate) configured: Vec<(String, Value)>,
    /// Since when the unit waits for the run it replaces to end, before it
    /// takes anything ([`after_the_runs_it_replaces`]).
    pub(crate) waiting: Option<u64>,
    /// How far a detect unit whose status is `rebuilding` got.
    pub(crate) rebuilding: Rebuilding,
}

/// A detect unit reads its stream again to have its state back
/// (`detects::rebuild`).
#[derive(Clone, Copy, Default)]
pub(crate) struct Rebuilding {
    /// The messages it read again so far.
    pub(crate) read: u64,
    /// The sequence it is at, and the one it reads up to.
    pub(crate) at: u64,
    pub(crate) to: u64,
}

pub(crate) struct Handle {
    pub(crate) spec: Spec,
    pub(crate) state: Mutex<ProcState>,
    pub(crate) stop: AtomicBool,
    /// Its file left, or its package is switched off: once its run has ended it
    /// is listed nowhere ([`forget_removed`]).
    pub(crate) removed: AtomicBool,
    /// What a person asks of the unit while it holds: to release its message,
    /// or to probe now (ADR-0040, point 5). Its loop takes them.
    pub(crate) acts: Arc<Acts>,
    /// Whether its supervisor has exited: a unit that starts on the durable
    /// consumer this one reads waits on it once it is stopped
    /// ([`after_the_runs_it_replaces`]).
    pub(crate) exited: Exited,
    /// Which version a flow read, for the watch of the versions.
    pub(crate) version: Mutex<VersionSeen>,
    /// When the unit's file was loaded ([`load_moment`]).
    pub(crate) loaded: Instant,
    /// The text it runs, read as it was loaded ([`Handle::text`]).
    pub(crate) text: OnceLock<Arc<str>>,
}

/// The entry of its flow's file in VEJAS_VERSIONS, as a unit and the watch
/// of the versions know it. Two revisions are the same or other, never older
/// or newer: a bucket made again counts from 1.
#[derive(Default)]
pub(crate) struct VersionSeen {
    /// The revision the unit's last read gave, 0 where the bucket holds
    /// none; None before its first read and during one.
    read: Option<u64>,
    /// The last revision the watch told of since that read began, while it
    /// had not ended.
    told: Option<u64>,
}

/// The start of the process.
pub(crate) static STARTED: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

/// When the files were last loaded: all the units of one load share it, so
/// that each reads what the others publish.
static LOADED: Mutex<Option<Instant>> = Mutex::new(None);

/// The packages that did not run at the last reload of each root.
static SWITCHES: Mutex<BTreeMap<PathBuf, HashMap<PathBuf, Result<bool, String>>>> = Mutex::new(BTreeMap::new());

pub(crate) fn load_moment() -> Instant {
    LOADED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).unwrap_or(*STARTED)
}

impl Handle {
    /// The text the unit runs until a reload takes its file again, whatever
    /// starts it again. A read that failed is tried again at the next call,
    /// and a unit that is stopped holds none that it does not have.
    pub(crate) fn text(&self) -> Result<Arc<str>, String> {
        if let Some(text) = self.text.get() {
            return Ok(text.clone());
        }
        let read: Arc<str> = fs::read_to_string(&self.spec.path).map_err(|e| e.to_string())?.into();
        if self.stop.load(Ordering::SeqCst) {
            return Ok(read);
        }
        Ok(self.text.get_or_init(|| read).clone())
    }

    fn version_seen(&self) -> std::sync::MutexGuard<'_, VersionSeen> {
        self.version.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The watch of the versions saw the entry at `revision`: true when the
    /// unit read another one, and starts again. A unit that reads now, or has
    /// not yet, compares as its read ends ([`Handle::has_read_version`]).
    pub(crate) fn told_of_version(&self, revision: u64) -> bool {
        let mut seen = self.version_seen();
        match seen.read {
            Some(read) => revision != read,
            None => {
                seen.told = Some(revision);
                false
            }
        }
    }

    /// Whether the unit's last read gave an entry.
    pub(crate) fn read_an_entry(&self) -> bool {
        self.version_seen().read.is_some_and(|read| read != 0)
    }

    /// A read of the entry begins: what the watch told before it is what it
    /// reads, or older.
    pub(crate) fn reads_version(&self) {
        *self.version_seen() = VersionSeen::default();
    }

    /// The read gave the entry at `revision`, None where there is none. False
    /// when the watch told of another one meanwhile: the unit reads again.
    /// Two changes within one read's time can cost a start that finds nothing
    /// new.
    pub(crate) fn has_read_version(&self, revision: Option<u64>) -> bool {
        let mut seen = self.version_seen();
        let read = revision.unwrap_or(0);
        if seen.told.is_some_and(|told| told != read) {
            return false;
        }
        seen.read = Some(read);
        true
    }
}

/// Whether a unit's supervisor has exited. A unit refused at load has none,
/// and counts as exited from the start.
#[derive(Default)]
pub(crate) struct Exited {
    yes: Mutex<bool>,
    told: std::sync::Condvar,
}

impl Exited {
    /// A unit with no supervisor.
    pub(crate) fn already() -> Exited {
        Exited { yes: Mutex::new(true), told: std::sync::Condvar::new() }
    }

    fn now(&self) {
        *self.yes.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.told.notify_all();
    }

    /// Wait until the supervisor has exited, `most` at most: whether it has.
    pub(crate) fn within(&self, most: Duration) -> bool {
        let deadline = Instant::now() + most;
        let mut yes = self.yes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*yes {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            yes = self.told.wait_timeout(yes, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner).0;
        }
        true
    }
}

/// The supervisors that have not exited, by the durable consumer their unit
/// reads ([`reads`]). A unit that starts takes nothing until those of them
/// that were stopped before it have exited: one supervisor reads a durable
/// consumer at a time.
pub(crate) static SUPERVISORS: Mutex<BTreeMap<String, Vec<Arc<Handle>>>> = Mutex::new(BTreeMap::new());

pub(crate) fn supervisors() -> std::sync::MutexGuard<'static, BTreeMap<String, Vec<Arc<Handle>>>> {
    SUPERVISORS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The durable consumer a unit reads, which its name gives: a flow's and a
/// detect unit's as [`supervise_vjs`] and [`supervise_detect`] name it, a
/// connector's as a sink names it (`vejas_connector::sink`). A unit that
/// reads none is known by it all the same: its supervisors run one at a
/// time, as a reader's do.
pub(crate) fn reads(spec: &Spec) -> String {
    durable_of(&spec.kind, &spec.name)
}

/// The durable of its own that the unit `name` of this kind has.
pub(crate) fn durable_of(kind: &Kind, name: &str) -> String {
    match kind {
        Kind::Flow | Kind::Detect => name.replace([':', '.'], "_"),
        Kind::Connector => name.replace([':', '.', '-'], "_"),
    }
}

/// Marks a supervisor exited as it drops, on every way out of the
/// supervisor's thread, and takes it out of [`SUPERVISORS`].
pub(crate) struct Exits(pub(crate) Arc<Handle>);

impl Drop for Exits {
    fn drop(&mut self) {
        let mut all = supervisors();
        let durable = reads(&self.0.spec);
        if let Some(on) = all.get_mut(&durable) {
            on.retain(|other| !Arc::ptr_eq(other, &self.0));
            if on.is_empty() {
                all.remove(&durable);
            }
        }
        drop(all);
        self.0.exited.now();
    }
}

/// Who shows what a unit does: its hops go where every connector's of this
/// runtime go ([`connectors::host`]), and its holds to its own state, which
/// `/topology` shows, and to the metrics (ADR-0040, point 4).
pub(crate) struct UnitHost {
    handle: Arc<Handle>,
    /// Its status while it holds nothing.
    running: String,
    /// The probes of the hold shown now, as last counted.
    probes: AtomicU64,
    /// Its status from before it waits.
    before: Mutex<Option<String>>,
    /// The digest of its manifest ([`Host::manifest`]).
    manifest: String,
}

impl UnitHost {
    pub(crate) fn of(handle: &Arc<Handle>, running: &str) -> UnitHost {
        UnitHost {
            handle: handle.clone(),
            running: running.into(),
            probes: AtomicU64::new(0),
            before: Mutex::default(),
            manifest: String::new(),
        }
    }
}

impl Host for UnitHost {
    fn reads(&self, _unit: &str, subjects: &[String]) {
        set_state(&self.handle, |st| st.reads = subjects.to_vec());
    }

    fn observing(&self) -> bool {
        connectors::host().observing()
    }

    fn hop(&self, hop: HopEvent<'_>) {
        connectors::host().hop(hop)
    }

    fn hold(&self, unit: &str, held: &Held) {
        metrics::set_held(unit, held.service.as_deref().unwrap_or_default(), !held.over);
        let before = self.probes.swap(if held.over { 0 } else { held.probes }, Ordering::SeqCst);
        metrics::add_probes(unit, held.probes.saturating_sub(before));
        set_state(&self.handle, |st| {
            if held.over {
                st.status = self.running.clone();
                st.hold = None;
            } else {
                st.status = "held".into();
                st.hold = Some(held.doc());
            }
        });
        health::trouble(unit, "hold", (!held.over).then_some(held.last_error.as_str()));
    }

    fn waits(&self, unit: &str, why: Option<&str>) {
        health::trouble(unit, "waits", why);
        let mut before = self.before.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        set_state(&self.handle, |st| {
            if why.is_some() {
                before.get_or_insert_with(|| st.status.clone());
                st.status = "waiting".into();
            } else if let Some(before) = before.take() {
                st.status = before;
            }
        });
    }

    fn trouble(&self, unit: &str, key: &str, why: Option<&str>) {
        health::trouble(unit, key, why)
    }

    fn works(&self, unit: &str) {
        health::works(unit)
    }

    fn manifest(&self) -> &str {
        &self.manifest
    }
}

pub(crate) type Registry = Arc<Mutex<HashMap<String, Arc<Handle>>>>;

pub(crate) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn mtime_of(path: &Path) -> u64 {
    // Nanoseconds, not seconds: `vejas_set_literal` writes the file and calls
    // reload() in the same wall-clock second, so a second-granularity stamp
    // collides and reload's comparison of the two misses the change —
    // the live flow keeps running the pre-promote surface (ADR-0005 no-op).
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// The digest of a file's text, and for a script of the values that the
/// environment gives it: a value that changed is a changed file.
fn digest_of(path: &Path) -> u64 {
    let mut digest = DefaultHasher::new();
    let text = fs::read(path).ok();
    text.hash(&mut digest);
    let script = path.extension().is_some_and(|ext| ext == "vjs");
    if let Some(src) = text.filter(|_| script).and_then(|text| String::from_utf8(text).ok()) {
        let names = configured::names_read(&src);
        if !names.is_empty() {
            let table = configured::current();
            for name in names {
                // a name without a value counts as such
                let value = table.value(&name).ok().map(|(value, _)| value.to_string());
                (name, value).hash(&mut digest);
            }
        }
    }
    digest.finish()
}

/// The names that the files of `root` that are loaded read with `config`:
/// flows, services and connectors, of the root and of the packages that are
/// enabled.
pub(crate) fn names_loaded(root: &Path) -> std::collections::BTreeSet<String> {
    let disabled: Vec<PathBuf> = packages_not_running(root)
        .into_iter()
        .filter(|(_, state)| *state == Ok(false))
        .map(|(dir, _)| dir)
        .collect();
    let scripts = crate::topology::vjs_files(root).into_iter().chain(crate::topology::connector_files(root));
    let loaded = scripts.map(|(path, _)| path).filter(|path| {
        // a flow or a connector whose name begins with `_` is not run
        let service = path.parent().and_then(Path::file_name).is_some_and(|dir| dir == "services");
        let hidden = path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.starts_with('_'));
        (service || !hidden) && !disabled.iter().any(|dir| path.starts_with(dir))
    });
    let texts = loaded.filter_map(|path| fs::read_to_string(path).ok());
    texts.flat_map(|src| configured::names_read(&src)).collect()
}

/// Whether what a unit's program holds of the environment is no longer what
/// `table` gives.
fn values_changed(handle: &Handle, table: &configured::Table) -> bool {
    let state = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    state.configured.iter().any(|(name, value)| table.value(name).ok().is_none_or(|(now, _)| now != *value))
}

// ───────────────────────── package scan ─────────────────────────

/// What a package's `package.vjs` says.
pub(crate) struct Manifest {
    pub(crate) enabled: bool,
    pub(crate) exports: Vec<String>,
}

/// The manifest of the package in `pkg_dir`, `shown` naming it, None with no
/// file. An error is one that cannot be read as meant: its package is refused.
pub(crate) fn package_manifest(pkg_dir: &Path, shown: &str) -> Result<Option<Manifest>, String> {
    manifest_read(fs::read_to_string(pkg_dir.join("package.vjs")), shown)
}

/// `package_manifest`, of what reading the file gave.
pub(crate) fn manifest_read<S: AsRef<str>>(read: std::io::Result<S>, shown: &str) -> Result<Option<Manifest>, String> {
    let src = match read {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{shown}: cannot be read: {e}")),
    };
    let manifest = vjs::parse(src.as_ref()).and_then(|prog| manifest_of(&prog));
    manifest.map(Some).map_err(|why| format!("{shown}: {why}"))
}

/// What the program of a `package.vjs` says. A name the runtime does not know
/// is left alone, unless it is close to one that it knows.
pub(crate) fn manifest_of(prog: &vjs::Program) -> Result<Manifest, String> {
    let mut names = prog.assigned();
    names.sort_unstable();
    for name in names.into_iter().filter(|name| !["ENABLED", "EXPORTS"].contains(name)) {
        let upper = name.to_ascii_uppercase();
        if let Some(meant) = ["ENABLED", "EXPORTS"].into_iter().find(|known| letters_apart(&upper, known) <= 1) {
            return Err(format!("{name} is no name of a manifest; did you mean {meant}?"));
        }
    }
    // a setting is written once, as it is: None with none
    let written = |name: &str, takes: &str| {
        let value = prog.surface.iter().find(|e| e.name == name).map(|e| &e.value);
        match (prog.sets(name), value) {
            (0, _) => Ok(None),
            (1, Some(value)) => Ok(Some(value)),
            _ => Err(format!("{name} is {takes}, written once as it is")),
        }
    };
    let enabled = match written("ENABLED", "true or false")? {
        None => true,
        Some(Value::Bool(on)) => *on,
        Some(other) => return Err(format!("ENABLED is true or false, not {other}")),
    };
    let takes = "a list of texts";
    let exports = match written("EXPORTS", takes)? {
        None => Vec::new(),
        Some(value) => value
            .as_array()
            .and_then(|list| list.iter().map(|v| v.as_str().map(String::from)).collect())
            .ok_or_else(|| format!("EXPORTS is {takes}, not {value}"))?,
    };
    Ok(Manifest { enabled, exports })
}

/// Whether the package in `pkg_dir` is switched on; with no manifest it is. An
/// error says why it is refused.
pub(crate) fn package_state(pkg_dir: &Path) -> Result<bool, String> {
    let pkg = pkg_dir.file_name().unwrap_or_default().to_string_lossy();
    if pkg == ROOT_PACKAGE {
        return Err(format!("packages/{pkg}: its units would have the names of the root's; rename the folder"));
    }
    let manifest = package_manifest(pkg_dir, &format!("packages/{pkg}/package.vjs"))?;
    Ok(manifest.is_none_or(|m| m.enabled))
}

pub(crate) fn package_enabled(pkg_dir: &Path) -> bool {
    matches!(package_state(pkg_dir), Ok(true))
}

/// The folder a new package is written in, before it takes its name: no name a
/// package is given begins with a dot.
pub(crate) fn aside(root: &Path, slug: &str) -> PathBuf {
    root.join("packages").join(format!(".{slug}.new"))
}

/// What `packages/` holds, but the folders a provisioning writes ([`aside`]).
pub(crate) fn package_folders(root: &Path) -> impl Iterator<Item = PathBuf> {
    let held = fs::read_dir(root.join("packages")).into_iter().flatten().flatten().map(|entry| entry.path());
    held.filter(|path| !is_aside(path))
}

pub(crate) fn is_aside(path: &Path) -> bool {
    let name = package_name(path);
    name.starts_with('.') && name.ends_with(".new")
}

pub(crate) fn package_name(dir: &Path) -> String {
    dir.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

/// Each package under `root` that does not simply run, by its folder: false
/// is switched off, an error why it is refused.
pub(crate) fn packages_not_running(root: &Path) -> HashMap<PathBuf, Result<bool, String>> {
    package_folders(root)
        .filter(|dir| dir.is_dir())
        .map(|dir| {
            let state = package_state(&dir);
            (dir, state)
        })
        .filter(|(_, state)| *state != Ok(true))
        .collect()
}

pub(crate) fn scan_units(dir: &Path, pkg: &str, kind: Kind, out: &mut Vec<Spec>) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    let (prefix, ext) = match kind {
        Kind::Flow => ("flow", ".vjs"),
        Kind::Connector => ("connector", ".vjs"),
        Kind::Detect => ("detect", ".vpl"),
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if fname.starts_with('_') || !fname.ends_with(ext) {
            continue;
        }
        let stem = fname.trim_end_matches(ext).to_string();
        let name = if pkg == "default" {
            format!("{prefix}:{stem}")
        } else {
            format!("{prefix}:{pkg}:{stem}")
        };
        out.push(Spec {
            name,
            mtime: mtime_of(&path),
            digest: digest_of(&path),
            path,
            pkg: pkg.to_string(),
            kind: kind.clone(),
        });
    }
}

/// The units of the files, those of a refused package among them.
pub(crate) fn scan_all(root: &Path) -> Vec<Spec> {
    scan_packages(root, &packages_not_running(root))
}

pub(crate) fn scan_packages(root: &Path, not_running: &HashMap<PathBuf, Result<bool, String>>) -> Vec<Spec> {
    let mut out = Vec::new();
    scan_units(&root.join("flows"), "default", Kind::Flow, &mut out);
    scan_units(&root.join("connectors"), "default", Kind::Connector, &mut out);
    scan_units(&root.join("detects"), "default", Kind::Detect, &mut out);
    for dir in package_folders(root) {
        if !dir.is_dir() || not_running.get(&dir) == Some(&Ok(false)) {
            continue;
        }
        let mut pkg = package_name(&dir);
        // listed to be said refused, under names that the root's do not have
        if pkg == ROOT_PACKAGE {
            pkg = format!("packages/{pkg}");
        }
        scan_units(&dir.join("flows"), &pkg, Kind::Flow, &mut out);
        scan_units(&dir.join("connectors"), &pkg, Kind::Connector, &mut out);
        scan_units(&dir.join("detects"), &pkg, Kind::Detect, &mut out);
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

// ───────────────────────── supervision ─────────────────────────

pub(crate) fn set_state(handle: &Handle, f: impl FnOnce(&mut ProcState)) {
    let mut st = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    f(&mut st);
}

/// How soon a flow picks up an edit of a service it invokes, or of a secret a
/// declaration reads: its engine loads them again at most this often, and a
/// declaration's secrets are resolved at most once in that time.
pub(crate) const SERVICES_FRESH: Duration = Duration::from_secs(1);

/// How long a unit's supervisor waits after a failed attempt, before and
/// after it gives back what the attempt took and did not settle (ADR-0015,
/// Amendment E): a second after a panic put on a message, else `delay`, its
/// backoff. Whatever the wait, the give-back comes a second after the
/// failure at the latest. The second lets the pull asked ahead expire, which
/// would take the messages in for no one. Later, a message's ack wait may
/// have run out: the server delivers it to another reader then, and still
/// takes this one's answer to its own delivery, and delivers it a third time
/// while that reader works on it.
pub(crate) fn pause_plan(on_message: bool, delay: Duration) -> (Duration, Duration) {
    let pause = if on_message { Duration::from_secs(1) } else { delay };
    let first = pause.min(Duration::from_secs(1));
    (first, pause - first)
}

/// Wait as [`pause_plan`] says, giving back in between what the attempt took
/// and did not settle, in the order it took them; a backoff doubles, up to
/// 30 s. A stop of the unit ends the wait after the give-back, and so does the
/// bus that is back.
pub(crate) fn pause_after(handle: &Handle, on_message: bool, delay: &mut Duration, give_back: Vec<bus::Keeper>) {
    let (first, rest) = pause_plan(on_message, *delay);
    thread::sleep(first);
    for keeper in give_back {
        let _ = keeper.nak();
    }
    let bus_back = sleep_unless_stopped(handle, rest);
    if bus_back || !on_message {
        *delay = next_delay(*delay, bus_back);
    }
}

/// The pause after an attempt that lasted `ran`, when `delay` is the next one
/// of its backoff: one that ran a while starts again soon.
pub(crate) fn after_a_run(delay: Duration, ran: Duration) -> Duration {
    if ran >= Duration::from_secs(60) {
        Duration::from_secs(1)
    } else {
        delay
    }
}

/// Sleep `pause`, or until the unit or the process stops. Begun while the bus
/// is away, it also ends when the bus is back, which it says.
pub(crate) fn sleep_unless_stopped(handle: &Handle, pause: Duration) -> bool {
    let until = Instant::now() + pause;
    let away = health::bus_away().is_some();
    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
        let now = Instant::now();
        if now >= until {
            break;
        }
        if away && health::bus_away().is_none() {
            return true;
        }
        thread::sleep((until - now).min(Duration::from_millis(100)));
    }
    false
}

/// The next pause of a backoff: twice this one, up to 30 s, or a second again
/// once the bus is back.
fn next_delay(delay: Duration, bus_back: bool) -> Duration {
    if bus_back { Duration::from_secs(1) } else { (delay * 2).min(Duration::from_secs(30)) }
}

/// The root of the project the process works on: VEJAS_ROOT, else the current
/// folder. Cleaned, so that each path the runtime shows under it is one that
/// `guard_path` takes back.
pub(crate) fn vejas_root() -> PathBuf {
    clean_root(&env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()))
}

/// `root` without its `.` parts: `./my-root/` is `my-root`, and nothing is `.`.
pub(crate) fn clean_root(root: &str) -> PathBuf {
    let root: PathBuf = Path::new(root).components().filter(|part| *part != Component::CurDir).collect();
    if root.as_os_str().is_empty() {
        return PathBuf::from(".");
    }
    root
}

/// The project a script is in, [`vejas_root`] when nothing says.
pub(crate) fn project_of(path: &Path) -> PathBuf {
    let set = env::var("VEJAS_ROOT").is_ok_and(|root| !root.is_empty());
    project_in(set.then(vejas_root).as_deref(), path).unwrap_or_else(vejas_root)
}

/// The project a script is in, for the root that is set: that root when the
/// script lies in it as a unit's file does, else the folder that holds its
/// `flows/` or `services/`, or the `packages/` its package is in. The path is
/// read as it is written first, as the runtime reads the files of its root,
/// then with its links followed.
pub(crate) fn project_in(root: Option<&Path>, path: &Path) -> Option<PathBuf> {
    let followed = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    // after a link, `..` leads elsewhere than its text says
    let written = match holds_parent(path) {
        false => std::path::absolute(path).unwrap_or_else(|_| followed.clone()),
        true => followed.clone(),
    };
    // a root may itself be in a folder named `packages`
    if let Some(root) = root {
        let holds = |root: &PathBuf, path: &Path| {
            path.strip_prefix(root).is_ok_and(|inner| in_unit_dir(inner, "flows") || in_unit_dir(inner, "services"))
        };
        let as_written = std::path::absolute(root).ok().filter(|root| holds(root, &written));
        if let Some(root) = as_written.or_else(|| root.canonicalize().ok().filter(|root| holds(root, &followed))) {
            return Some(root);
        }
    }
    holder_of(&written).or_else(|| holder_of(&followed))
}

/// The project the names in a path give.
fn holder_of(path: &Path) -> Option<PathBuf> {
    let scripts = path
        .ancestors()
        .skip(1)
        .find(|dir| matches!(dir.file_name().and_then(|n| n.to_str()), Some("flows" | "services" | "connectors")));
    let manifest = || path.parent().filter(|_| path.file_name().is_some_and(|name| name == "package.vjs"));
    scripts.and_then(Path::parent).or_else(manifest).map(|holder| match holder.parent() {
        Some(packages) if packages.file_name().is_some_and(|n| n == "packages") => {
            packages.parent().unwrap_or(holder).to_path_buf()
        }
        _ => holder.to_path_buf(),
    })
}

fn holds_parent(path: &Path) -> bool {
    path.components().any(|part| part == Component::ParentDir)
}

/// The package of a file of the project at `root`: `<pkg>` when its path from
/// the root is `packages/<pkg>/…`, else `default`. A relative path that is not
/// found under the root is read as one from it.
pub(crate) fn pkg_of_path(root: &Path, path: &Path) -> String {
    let under = |root: &Path, path: &Path| {
        path.strip_prefix(root).ok().filter(|inner| !holds_parent(inner)).map(Path::to_path_buf)
    };
    let inner = under(root, path)
        .or_else(|| under(&std::path::absolute(root).ok()?, &std::path::absolute(path).ok()?))
        .or_else(|| {
            let follow = path.is_absolute() || holds_parent(path);
            follow.then(|| under(&root.canonicalize().ok()?, &path.canonicalize().ok()?)).flatten()
        });
    let inner = inner.as_deref().unwrap_or(path);
    package_in(inner).map_or_else(|| "default".to_string(), |pkg| pkg.to_string_lossy().into_owned())
}

/// The package a path from the project's root lies in: the one reader of
/// `packages/<pkg>/` in a path.
pub(crate) fn package_in(inner: &Path) -> Option<&std::ffi::OsStr> {
    let mut parts = inner.components().filter(|part| *part != Component::CurDir);
    match (parts.next(), parts.next(), parts.next()) {
        (Some(Component::Normal(first)), Some(Component::Normal(pkg)), Some(_)) if first == "packages" => Some(pkg),
        _ => None,
    }
}

/// Run one supervised attempt with its panics caught. Each unit's supervisor is
/// the thread that runs it, so a panic used to end the supervision too: the unit
/// stopped for good while its status stayed `running`, `restarts` 0 and
/// `last_error` null. Caught here, a panic takes the path of any other failure:
/// `restarting`, the error on record, backoff, another attempt.
pub(crate) fn contained(attempt: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    caught(attempt).unwrap_or_else(|text| Err(format!("panic: {text}")))
}

/// [`contained`], telling a panic from an error: the attempt's own result, or
/// the text of the panic it ended in.
pub(crate) fn caught<T>(attempt: impl FnOnce() -> Result<T, String>) -> Result<Result<T, String>, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(attempt)).map_err(|p| {
        p.downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into())
    })
}

/// Start a background loop of the runtime itself, which no supervisor watches.
/// A panic used to end such a loop for good with nothing to show for it: in v0.4.0
/// a burst of connections during boot took `version_watch`, and a promoted version
/// no longer reached that instance. The thread carries a name, and a panic starts
/// the loop again.
pub(crate) fn background(name: &'static str, body: impl Fn() + Send + 'static) {
    let spawned = thread::Builder::new().name(name.into()).spawn(move || {
        while RUNNING.load(Ordering::SeqCst) {
            let run = contained(|| {
                body();
                Ok(())
            });
            match run {
                Ok(()) => break,
                Err(e) => {
                    eprintln!("[vejas] {name}: {e}; starting it again");
                    thread::sleep(Duration::from_secs(2));
                }
            }
        }
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] {name}: cannot start its thread: {e}");
    }
}

/// Raises a flag when dropped, so that a helper thread stops on every way out of
/// an attempt, a panic included.
pub(crate) struct StopOnDrop(pub(crate) Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A helper thread of an attempt, which raises its flag and waits for it to
/// end when dropped: on every way out of the attempt, an unwinding one too.
pub(crate) struct Joined(pub(crate) Arc<AtomicBool>, pub(crate) Option<thread::JoinHandle<()>>);

impl Drop for Joined {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        if let Some(thread) = self.1.take() {
            let _ = thread.join();
        }
    }
}

/// How long a clean stop waits for what runs to end (`ends_owed_by`), where
/// VEJAS_STOP_SECS says nothing else: a run of a flow, or a last snapshot. A
/// snapshot of 34 MB is taken and stored in about 0.7 s, and with the trace
/// flush after it (3 s at most) the process still ends inside the 10 s that
/// `docker stop` gives it before it kills it.
const STOP_SECS: u64 = 5;

/// The wait that the value `set` of VEJAS_STOP_SECS gives: a whole number of
/// seconds from 1 to 600. Anything else is refused at start.
pub(crate) fn stop_wait_from(set: Option<String>) -> Result<Duration, String> {
    let Some(set) = environment::given(set.as_deref()) else {
        return Ok(Duration::from_secs(STOP_SECS));
    };
    match vejas_connector::number(&Value::from(set)) {
        Some(secs) if (1..=600).contains(&secs) => Ok(Duration::from_secs(secs)),
        _ => Err(format!("VEJAS_STOP_SECS={set:?} is not a whole number from 1 to 600: refusing to start")),
    }
}

/// VEJAS_STOP_SECS, as the environment has it.
pub(crate) fn stop_wait_set() -> Result<Duration, String> {
    stop_wait_from(environment::set_as("VEJAS_STOP_SECS"))
}

/// The same, once the start has refused what it cannot read.
pub(crate) fn stop_wait() -> Duration {
    stop_wait_set().unwrap_or(Duration::from_secs(STOP_SECS))
}

/// What a clean stop waits for: the attempts of the flows that read the bus,
/// which end once their run has, those of the detect units that keep a
/// snapshot, which may owe a last one as they stop, and the sinks whose
/// requests wait for an answer.
pub(crate) static ENDS_OWED: Mutex<Vec<(u64, String)>> = Mutex::new(Vec::new());

/// What the stop of the process waits for, for as long as it lives.
/// On every way out of it, a panic included, it owes nothing.
pub(crate) struct Owing(u64);

impl Owing {
    pub(crate) fn new(unit: &str) -> Owing {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::SeqCst);
        ENDS_OWED.lock().unwrap_or_else(|p| p.into_inner()).push((id, unit.to_string()));
        Owing(id)
    }
}

impl Drop for Owing {
    fn drop(&mut self) {
        ENDS_OWED.lock().unwrap_or_else(|p| p.into_inner()).retain(|(id, _)| *id != self.0);
    }
}

/// Wait until nothing that owes its end is under way, or until `until`:
/// the units of those that still are then.
pub(crate) fn ends_owed_by(until: Instant) -> Vec<String> {
    loop {
        let owed: Vec<String> = ENDS_OWED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(_, unit)| unit.clone())
            .collect();
        if owed.is_empty() || Instant::now() >= until {
            return owed;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// What the log says of a unit still not ended `secs` s after the stop.
pub(crate) fn cut_at_stop(unit: &str, secs: u64) -> String {
    let lost = if unit.starts_with("flow:") {
        "(VEJAS_STOP_SECS): the message it runs is run again at the next start"
    } else if unit.starts_with("connector:") {
        "(VEJAS_STOP_SECS): a sink has the messages it has in hand again after the ack wait, and they may be written twice; \
         a source may lose the record it has in hand"
    } else if unit.starts_with("dlq:") {
        "(VEJAS_STOP_SECS): the audit does not say how many of its letters went"
    } else {
        "(VEJAS_STOP_SECS): no last snapshot, the next start replays what it acked since the snapshot before; \
         a unit without state has what it had in hand again after the ack wait"
    };
    format!("[vejas] {unit}: not ended {secs} s after the stop {lost}")
}

/// Wait until no attempt of `unit`, a detect unit, owes its last snapshot, for
/// VEJAS_STOP_SECS at most. On a reload, the attempt of the unit as it
/// was stops while this one starts: it takes its last snapshot, then releases
/// its lease. This one then restores that snapshot, reads its consumer where
/// it stands, and takes the key at once, where it would try again a second
/// later.
pub(crate) fn after_the_attempt_stopping(unit: &str) {
    let until = Instant::now() + stop_wait();
    while Instant::now() < until
        && ENDS_OWED.lock().unwrap_or_else(|p| p.into_inner()).iter().any(|(_, owed)| owed == unit)
    {
        thread::sleep(Duration::from_millis(20));
    }
}

/// How often the log says again that a unit still waits for the run it
/// replaces to end.
pub(crate) const STILL_WAITING_EVERY: Duration = Duration::from_secs(300);

/// Take out of the registry each unit that left the files and whose run has
/// ended, with what its health holds: what lists the units calls it first.
pub(crate) fn forget_removed(registry: &Registry) {
    registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).retain(|name, handle| {
        let gone = handle.removed.load(Ordering::SeqCst) && handle.exited.within(Duration::ZERO);
        if gone {
            health::forget(name);
            // one that was stopped before its file went had no run to end
            vejas_connector::left::removed(name);
        }
        !gone
    });
}

/// Put `handle` in the registry in place of the unit's handle before it,
/// which is stopped. The registry holds the unit's last handle, which a
/// stop, a reload and the removal of its file reach. The starts and stops
/// of units run one at a time ([`RELOADS`]).
pub(crate) fn replace(registry: &Registry, handle: &Arc<Handle>) {
    forget_removed(registry);
    let before = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(handle.spec.name.clone(), handle.clone());
    if let Some(before) = before {
        before.stop.store(true, Ordering::SeqCst);
    }
}

/// Start a unit. It returns at once: the unit's supervisor first waits, in
/// its own thread, for the runs it replaces to end
/// ([`after_the_runs_it_replaces`]).
pub(crate) fn start_proc(registry: &Registry, spec: Spec, root: &Path) {
    start_proc_at(registry, spec, root, None);
}

/// [`start_proc`], the unit loaded at `at` when given.
fn start_proc_at(registry: &Registry, spec: Spec, root: &Path, at: Option<Instant>) {
    let put_back = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&spec.name)
        .is_some_and(|before| before.removed.load(Ordering::SeqCst));
    if put_back {
        health::forget(&spec.name);
    }
    // a unit started again with the same file keeps its text and the moment it
    // was loaded
    let (loaded, text) = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&spec.name)
        .filter(|before| !before.removed.load(Ordering::SeqCst) && !before.stop.load(Ordering::SeqCst) && before.spec.file() == spec.file())
        .map(|before| (before.loaded, before.text.clone()))
        .unwrap_or_else(|| (load_moment(), OnceLock::new()));
    let handle = Arc::new(Handle {
        spec: spec.clone(),
        state: Mutex::new(ProcState {
            status: "starting".into(),
            restarts: 0,
            started_at: None,
            last_error: Default::default(),
            hold: None,
            consumer: None,
            place: None,
            reads: Vec::new(),
            configured: Vec::new(),
            waiting: None,
            rebuilding: Default::default(),
        }),
        stop: AtomicBool::new(false),
        removed: AtomicBool::new(false),
        acts: Arc::default(),
        exited: Exited::default(),
        version: Mutex::default(),
        loaded: at.unwrap_or(loaded),
        text,
    });
    // read after the scan took the file's time: a change in between is said to
    // wait. A read that fails is the supervisor's to say.
    let _ = handle.text();
    replace(registry, &handle);
    // The supervisors stopped so far that read the unit's durable consumer:
    // the run this one replaces, and that of a unit whose file was renamed
    // to this one's. Those stopped later are not: they wait on this one.
    let before: Vec<Arc<Handle>> = {
        let mut all = supervisors();
        let on = all.entry(reads(&spec)).or_default();
        let before = on.iter().filter(|other| other.stop.load(Ordering::SeqCst)).cloned().collect();
        on.push(handle.clone());
        before
    };
    let root = root.to_path_buf();
    let supervised = handle.clone();
    let exits = Exits(handle.clone());
    let spawned = thread::Builder::new().name(spec.name.clone()).spawn(move || {
        let exits = exits;
        after_the_runs_it_replaces(&handle, &before);
        // the removed run it was put back after has now said its last
        if put_back {
            health::forget(&handle.spec.name);
        }
        match spec.kind {
            Kind::Flow => supervise_vjs(handle, root),
            Kind::Connector => supervise_connector(handle, root),
            Kind::Detect => supervise_detect(handle, root),
        }
        // what it left and the stream let go of has its letter before the run
        // that takes its place reads; at a stop of the process, `last_look`
        if RUNNING.load(Ordering::SeqCst) {
            let unit = &exits.0;
            vejas_connector::left::run_ended(&unit.spec.name, unit.removed.load(Ordering::SeqCst));
        }
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] {}: cannot start its thread: {e}", supervised.spec.name);
        set_state(&supervised, |st| {
            st.status = "failed".into();
            st.last_error.say(Some(format!("cannot start its thread: {e}")));
        });
    }
}

/// Wait until every supervisor in `before` has exited: the runs that read
/// the unit's durable consumer and were stopped before it started. The
/// unit takes nothing meanwhile, its status says `waiting`, and the log
/// says so after a second, then every [`STILL_WAITING_EVERY`]. A stop of
/// the unit does not end the wait: a unit started after it waits for it,
/// and so for the runs before it too. The end of the process does.
pub(crate) fn after_the_runs_it_replaces(handle: &Handle, before: &[Arc<Handle>]) {
    let mut waits: Vec<&Arc<Handle>> = before.iter().collect();
    let left = |within: Duration| {
        if let Some(first) = waits.first() {
            first.exited.within(within);
        }
        waits.retain(|before| !before.exited.within(Duration::ZERO));
        waits.iter().map(|before| before.spec.name.as_str()).collect::<Vec<_>>().join(", ")
    };
    wait_out(handle, left, || RUNNING.load(Ordering::SeqCst));
}

/// Wait while `left`, which takes a time to wait at most, names runs that have
/// not ended, and `goes_on` says so.
fn wait_out(handle: &Handle, mut left: impl FnMut(Duration) -> String, goes_on: impl Fn() -> bool) {
    if left(Duration::ZERO).is_empty() {
        return;
    }
    let name = &handle.spec.name;
    set_state(handle, |st| {
        st.status = "waiting".into();
        st.waiting = Some(now_secs());
    });
    let began = Instant::now();
    let mut said: Option<Instant> = None;
    let has_ended = loop {
        let runs = left(Duration::from_millis(200));
        if runs.is_empty() || !goes_on() {
            break runs.is_empty();
        }
        match said {
            None if began.elapsed() >= Duration::from_secs(1) => {
                eprintln!("[vejas] {name}: waiting: the run it replaces has not ended ({runs}); it starts once that run ends");
                said = Some(Instant::now());
            }
            Some(at) if at.elapsed() >= STILL_WAITING_EVERY => {
                eprintln!("[vejas] {name}: waiting for {} s: the run it replaces has not ended ({runs})", began.elapsed().as_secs());
                said = Some(Instant::now());
            }
            _ => {}
        }
    };
    set_state(handle, |st| {
        st.waiting = None;
        if has_ended {
            st.status = "starting".into();
        }
    });
}

/// The place of a connector that keeps something, or of a rule with state, and the hold on it, which
/// lasts as long as its run: the run that had it before, under this name or a
/// former one, has ended, and given back its lease or its share. None when the
/// unit is to stop. The log says the place of a renamed one, once (`told`).
pub(crate) fn take_place(handle: &Handle, js: &bus::JetStream, told: &mut bool) -> Result<Option<(String, places::Hold)>, String> {
    let name = &handle.spec.name;
    let goes_on = || RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst);
    let Some(place) = places::FILES.place(js, name, goes_on)? else { return Ok(None) };
    let mut hold = None;
    let has_it = |within| {
        thread::sleep(within);
        places::Hold::take(&place.name, name).map_or_else(|unit| unit, |taken| {
            hold = Some(taken);
            String::new()
        })
    };
    wait_out(handle, has_it, goes_on);
    let Some(hold) = hold else { return Ok(None) };
    match place.after {
        Some(before) => eprintln!("[{name}] goes on where {before} stopped"),
        None if place.name != *name && !*told => eprintln!("[{name}] what it keeps on the bus is under {}, its place", place.name),
        None => {}
    }
    *told = true;
    set_state(handle, |st| st.place = Some(place.name.clone()));
    Ok(Some((place.name, hold)))
}

/// A unit refused at load: listed with why, and never run. The run it
/// replaces is stopped ([`replace`]).
pub(crate) fn refuse_proc(registry: &Registry, spec: Spec, why: String) {
    health::run_starts(&spec.name);
    let mut said = health::Supervision::default();
    said.say(Some(why));
    let handle = Arc::new(Handle {
        spec,
        state: Mutex::new(ProcState {
            status: "failed".into(),
            restarts: 0,
            started_at: None,
            last_error: said,
            hold: None,
            consumer: None,
            place: None,
            reads: Vec::new(),
            configured: Vec::new(),
            waiting: None,
            rebuilding: Default::default(),
        }),
        stop: AtomicBool::new(true),
        removed: AtomicBool::new(false),
        acts: Arc::default(),
        exited: Exited::already(),
        version: Mutex::default(),
        loaded: load_moment(),
        text: OnceLock::new(),
    });
    replace(registry, &handle);
}

/// The `SUBJECT` of a sink as its file writes it, or its driver's default
/// when the file sets none. None when only a run would tell.
fn written_subject(prog: &vjs::Program, driver: &dyn connectors::Driver) -> Option<String> {
    let default = || driver.default_subject().map(str::to_string);
    match prog.surface.iter().find(|e| e.name == "SUBJECT") {
        Some(written) if !written.value.is_null() => written.value.as_str().map(str::to_string),
        None if prog.names_set().contains("SUBJECT") => None,
        _ => default(),
    }
}

/// A lease's bucket made this far from the former one is another store's: the
/// servers of a NATS cluster may each give a slightly different time for one.
const ANOTHER_STORE_NANOS: i128 = 5_000_000_000;

/// Native connector instance: a manifest (`driver "..."` + literal config) run
/// by a compiled-in driver, restarted with backoff on error / file change.
pub(crate) fn supervise_connector(handle: Arc<Handle>, root: PathBuf) {
    let url = vejas_connector::bus_url!();
    let stream = vejas_connector::names::here().stream.clone();
    let subj_root = vejas_connector::names::here().root.clone();
    let mut delay = Duration::from_secs(1);
    let stop = Arc::new(AtomicBool::new(true));
    // the reason its manifest was last refused for, which the log says once
    let mut said = None;
    // the subject a sink has its consumer for
    let mut reads_from = None;
    // the log has the place of what it keeps
    let mut told = false;
    loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        health::run_starts(&handle.spec.name);
        let began = Instant::now();
        let mut refused = false;
        let attempt = contained(|| -> Result<(), String> {
            let src = handle.text()?;
            let prog = vjs::parse(&src)?;
            let driver_name = prog.driver.clone().ok_or("no `driver` declaration")?;
            for warning in credential_warnings(&prog) {
                eprintln!("[{}] {warning}", handle.spec.name);
            }
            // A public runtime opens no port but the console's (ADR-0041).
            if public::on() && driver_name == "http-in" {
                return Err("http-in does not start on a public runtime (VEJAS_PUBLIC): it would open a port of its own".into());
            }
            let driver = connectors::driver_for(&driver_name)
                .ok_or_else(|| unknown_driver(&driver_name))?;
            // A sink has its place from its load, whether or not it can start
            // yet (ADR-0047). The driver says what a bus that does not answer
            // has to say.
            if driver.kind().starts_with("sink") {
                if let Some(subject) = written_subject(&prog, &*driver).filter(|s| reads_from.as_ref() != Some(s)) {
                    let load = vejas_connector::durable::Load::of(handle.loaded, &src);
                    let name = &handle.spec.name;
                    if vejas_connector::take_place(&url, &stream, &subj_root, name, &subject, &load).is_ok() {
                        reads_from = Some(subject);
                    }
                }
            }
            // Resolve config by EVALUATING the manifest (so secret("…") in a
            // config value resolves to the real value, fail-closed). The
            // manifest's UPPERCASE variables are the driver's config.
            let mut cfg_engine =
                vjs::Engine::live(root.clone(), handle.spec.pkg.clone());
            let table = driver.settings();
            let config = connectors::manifest::read(&prog, &driver_name, table, &mut cfg_engine)?
                .map_err(|e| {
                    refused = true;
                    e
                })?;
            // what a sink asks while its system is down (ADR-0040)
            let health = if driver.kind().starts_with("sink") {
                connectors::answer::sink_health(&driver_name, &config)?
            } else {
                None
            };
            said = None;
            let keeps = driver.keeps() || cluster::is_singleton(driver.kind());
            let (place, hold) = match keeps.then(|| take_place(&handle, &bus::connect(&url)?.jetstream(), &mut told)).transpose()? {
                Some(None) => return Ok(()), // asked to stop meanwhile
                Some(Some((place, hold))) => (place, Some(hold)),
                None => (handle.spec.name.clone(), None),
            };
            let status = format!("running ({})", driver.kind());
            set_state(&handle, |st| {
                st.status = status.clone();
                st.started_at = Some(now_secs());
                st.last_error.say(None);
            });
            // wire this connector's stop flag to the shared running signal
            let running = stop.clone();
            running.store(true, Ordering::SeqCst);
            let ctx = connectors::Ctx {
                name: handle.spec.name.clone(),
                place,
                nats_url: url.clone(),
                stream: stream.clone(),
                subj_root: subj_root.clone(),
                config,
                running: running.clone(),
                host: Arc::new(UnitHost { manifest: review::sha256_hex(&src), ..UnitHost::of(&handle, &status) }),
                acts: handle.acts.clone(),
                health,
                durable_as: None,
                load: vejas_connector::durable::Load::of(handle.loaded, &src),
            };
            // Singleton sources run on exactly one instance (ADR-0020): stand by
            // until this instance holds the lease, then run. The lease is
            // released when it drops (after driver.run returns): instant handoff
            // on a graceful stop. If it is lost mid-run, the sidecar below clears
            // `running`, the driver returns, and the supervisor re-enters standby.
            // With no cluster declared the driver runs on while the lease is
            // taken again; `running` is cleared once another instance holds it.
            // In a cluster it never runs without the lease; with no bucket and
            // no cluster declared it starts unleased, the lease module says so,
            // and the lease is taken like a lost one.
            // what a lease not held is taken with
            let mut standing = None;
            let held = if cluster::is_singleton(driver.kind()) {
                let js = bus::connect(&url)?.jetstream();
                let key = connectors::dlq_unit_token(&ctx.place);
                set_state(&handle, |st| st.status = format!("standby ({})", driver.kind()));
                let h3 = handle.clone();
                let alive = move || RUNNING.load(Ordering::SeqCst) && !h3.stop.load(Ordering::SeqCst);
                let name = handle.spec.name.clone();
                let hear = |why: Option<&str>| health::trouble(&name, "lease", why);
                match lease::stand_by_source(&js, &key, "vejas", alive, hear) {
                    Some(lease::Singleton::Leased(held)) => {
                        set_state(&handle, |st| st.status = format!("running ({}, leader)", driver.kind()));
                        if !cluster::clustered() {
                            held.goes_on();
                            standing = Some((js, key));
                        }
                        Some(held)
                    }
                    Some(lease::Singleton::Unleased) => {
                        set_state(&handle, |st| st.status = format!("running ({})", driver.kind()));
                        standing = Some((js, key));
                        None
                    }
                    None => return Ok(()), // asked to stop while standing by
                }
            } else {
                None
            };
            // watch the handle's stop flag and the lease in a sidecar thread →
            // clears ctx.running. Also exits if `running` was cleared elsewhere,
            // so it doesn't outlive its attempt. It makes no call to the bus: a
            // thread of its own takes a lost lease again, so that a stop is
            // obeyed however long the bus takes to answer.
            // a run that started without its lease has none from the start
            let lost: Option<Box<dyn Fn() -> bool + Send>> = match &held {
                Some(held) => Some(Box::new(held.watcher())),
                None if standing.is_some() => Some(Box::new(|| true)),
                None => None,
            };
            // the lease, which its thread may replace; dropped, and so
            // released, once the driver has returned
            let held = Arc::new(Mutex::new(held));
            let slot = Arc::downgrade(&held);
            // set once the lease says that the unit must stop
            let gives_way = Arc::new(AtomicBool::new(false));
            let attempt_on = {
                let (h2, r2, slot) = (handle.clone(), running.clone(), slot.clone());
                move || {
                    RUNNING.load(Ordering::SeqCst)
                        && !h2.stop.load(Ordering::SeqCst)
                        && r2.load(Ordering::SeqCst)
                        && slot.strong_count() > 0
                }
            };
            if let Some(mut lost) = lost {
                let (on, gives_way, slot) = (attempt_on.clone(), gives_way.clone(), slot.clone());
                let bus_stream = bus::StreamConfig::bus(&stream, &subj_root);
                let name = handle.spec.name.clone();
                thread::spawn(move || {
                    while on() {
                        if lost() {
                            let next = standing.as_ref().and_then(|(js, key)| lease::again(js, key, "vejas", &on));
                            let Some(next) = next else {
                                gives_way.store(true, Ordering::SeqCst);
                                break;
                            };
                            // a lease that comes after the driver returned is dropped
                            let Some(slot) = slot.upgrade() else { break };
                            lost = Box::new(next.watcher());
                            let made = next.made();
                            let before = std::mem::replace(
                                &mut *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
                                Some(next),
                            );
                            // another bucket is another store: what the driver
                            // made as it started is gone, so it starts again,
                            // with the bus's stream there for what it still has
                            let former = before.and_then(|lease| lease.made());
                            if former.zip(made).is_some_and(|(former, made)| (made - former).abs() > ANOTHER_STORE_NANOS) {
                                if let Some((js, _)) = &standing {
                                    let _ = js.add_stream(&bus_stream);
                                    places::FILES.again(js);
                                }
                                eprintln!("[{name}] the bus came back without what it held: the source starts again");
                                gives_way.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                        thread::sleep(Duration::from_millis(200));
                    }
                });
            }
            let r2 = running.clone();
            thread::spawn(move || {
                while attempt_on() && !gives_way.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(200));
                }
                // once the driver has returned, the flag is the next run's
                if slot.strong_count() > 0 {
                    r2.store(false, Ordering::SeqCst);
                }
            });
            health::driver_runs(&handle.spec.name);
            let ran = driver.run(&ctx);
            drop(held);
            drop(hold);
            ran
        });
        stop.store(false, Ordering::SeqCst);
        match attempt {
            Ok(()) => {
                // Driver stopped. On shutdown/removal, finish. Otherwise a
                // singleton lost its lease mid-run — loop back to standby and
                // re-acquire rather than exiting the connector (ADR-0020).
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    break;
                }
                delay = Duration::from_secs(1);
                thread::sleep(Duration::from_millis(300));
            }
            Err(e) => {
                if !refused || said.as_ref() != Some(&e) {
                    eprintln!("[vejas] connector {}: {e}", handle.spec.name);
                    said = refused.then(|| e.clone());
                }
                // a run that ends while the bus is away ended for that, which
                // the unit says as long as it lasts and no longer
                if !refused && health::bus_away().is_none() {
                    health::attempt_failed(&handle.spec.name, &e);
                }
                set_state(&handle, |st| {
                    st.status = if refused { "failed" } else { "restarting" }.into();
                    st.restarts += 1;
                    st.last_error.say(Some(e));
                });
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    break;
                }
                delay = after_a_run(delay, began.elapsed());
                delay = next_delay(delay, sleep_unless_stopped(&handle, delay));
            }
        }
    }
    set_state(&handle, |st| st.status = "stopped".into());
}

/// Evict each flow's version that has waited long enough, and audit it
/// (ADR-0018). The table says which wait; the bucket is read again before the
/// delete.
fn evict_waiting(registry: &Registry, root: &Path, js: &bus::JetStream, store: &bus::Kv, waiting: &mut versions::Waiting) {
    let flows: Vec<Arc<Handle>> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.values().filter(|handle| matches!(handle.spec.kind, Kind::Flow)).cloned().collect()
    };
    // those whose version waits both for the text that runs and for the file
    let seen = flows.iter().filter_map(|handle| {
        let path = &handle.spec.path;
        versions::said_of(root, path).ok()?.1?;
        let waits = versions::said_over(root, path, &handle.text().ok()?).ok()?.1?;
        Some((unit_rel(root, path)?, waits.revision))
    });
    // and those whose file is gone
    let run = flows.iter().filter(|handle| !handle.stop.load(Ordering::SeqCst));
    let run: HashSet<String> = run.filter_map(|handle| unit_rel(root, &handle.spec.path)).collect();
    // a file that cannot be asked about is on the disk
    let on_disk = |file: &str| !matches!(root.join(file).try_exists(), Ok(false));
    // a unit here had that name then, or this lone instance loaded the file:
    // in a cluster another may run a file that is only missing here
    let clustered = cluster::clustered();
    let had = |file: &str, at: u64| {
        let unit = flow_proc_name(root, &root.join(file));
        let nanos = i64::try_from(at.saturating_mul(1_000_000_000)).unwrap_or(i64::MAX);
        vejas_connector::durable::now_called(&unit, Some(nanos)).is_some()
            || !clustered && flows.iter().any(|handle| handle.spec.name == unit)
    };
    let gone = versions::orphaned(versions::held_versions(), on_disk, &run, had);
    let after = versions::evict_after(clustered);
    let seen = seen.chain(gone.iter().cloned()).collect();
    for (file, revision) in waiting.due(seen, Instant::now(), after) {
        let unit = flow_proc_name(root, &root.join(&file));
        let is_gone = gone.iter().any(|(gone, _)| *gone == file);
        let runs = flows.iter().find(|handle| handle.spec.name == unit).and_then(|handle| handle.text().ok());
        let _one = EVICTING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        evict_one(root, js, store, &file, revision, runs, is_gone);
    }
}

/// Held from the delete of a version to its audit record, so that no value
/// written meanwhile is recorded between the two: a rollback reads an eviction
/// as the end of the promotes before it.
static EVICTING: Mutex<()> = Mutex::new(());

/// Evict the version `revision` of `file` and audit it, when it was made from
/// another file than the one there, and `runs`, the text of its flow, is that
/// file's. The caller holds [`EVICTING`].
fn evict_one(root: &Path, js: &bus::JetStream, store: &bus::Kv, file: &str, revision: u64, runs: Option<Arc<str>>, is_gone: bool) {
    let unit = flow_proc_name(root, &root.join(file));
    let on_file = match fs::read_to_string(root.join(file)) {
        Ok(text) => text,
        Err(_) if is_gone => String::new(),
        Err(_) => return,
    };
    let Ok((_, versions::Outcome::Stale { parent, baseline, revision: now }, _)) =
        versions::resolve_source_at(store, file, &on_file)
    else {
        return;
    };
    if !is_gone && !runs.is_some_and(|runs| versions::superseded(&parent, &runs, &on_file)) {
        return;
    }
    let baseline = (!is_gone).then_some(baseline.as_str());
    if now == revision && versions::evict(store, file, &unit, revision, &parent, baseline, now_secs()) {
        let (reason, why) = versions::evicted_as(baseline);
        let record = json!({
            "ts": now_secs(), "actor": "eviction",
            "unit": unit, "kind": "overlay-evicted", "reason": reason, "why": why,
            "file": file, "parent": parent, "baseline": baseline, "instance": lease::instance_id(),
        });
        if let Err(why) = connectors::to_audit(js, &unit, &record) {
            audit_unwritten(&unit, &record, &why);
        }
    }
}

/// Before a value is written to the file at `path`, on one instance: a version
/// that waits for that file, made from another, is evicted and recorded now,
/// not by the watch after the value. A bus that does not answer changes nothing.
pub(crate) fn evict_before_a_value(registry: &Registry, root: &Path, path: &Path) {
    if cluster::clustered() {
        return;
    }
    let _one = EVICTING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (Some(file), Ok((_, Some(waits)))) = (unit_rel(root, path), versions::said_of(root, path)) else { return };
    let url = vejas_connector::bus_url!();
    let Some(js) = bus::connect(&url).ok().map(|bus| bus.jetstream()) else { return };
    let Ok(store) = versions::open_store(&js) else { return };
    let flow = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&flow_proc_name(root, path)).cloned();
    evict_one(root, &js, &store, &file, waits.revision, flow.and_then(|flow| flow.text().ok()), false);
}

/// Watch VEJAS_VERSIONS for promotes/evictions, keep the table of what it
/// holds (`versions::effective`), and hot-reload the affected flow on every
/// instance (ADR-0021). The watch opens with what the bucket holds: an entry a
/// flow has read already starts nothing ([`Handle::told_of_version`]). A unit
/// reads the bucket itself as it starts, so a missed event self-heals. While
/// the bus is away the table stays as it was, and the watch that comes back
/// fills it again. The watch is opened again too when the bucket was deleted
/// and made again, which it does not see by itself for a while, or ever, and
/// when it hears nothing of a write that the bucket holds ([`Hearing`]).
pub(crate) fn version_watch(registry: Registry, root: PathBuf) {
    watch_versions(&vejas_connector::bus_url!(), registry, root);
}

/// [`version_watch`] of the bus at `url`.
pub(crate) fn watch_versions(url: &str, registry: Registry, root: PathBuf) {
    let mut former = None;
    let mut hearing = Hearing::default();
    let mut waiting = versions::Waiting::default();
    while RUNNING.load(Ordering::SeqCst) {
        let js = bus::connect(url).ok().map(|bus| bus.jetstream());
        let Some((js, store)) = js.and_then(|js| versions::open_store(&js).ok().map(|store| (js, store))) else {
            thread::sleep(Duration::from_secs(2));
            continue;
        };
        let (Ok(made), Ok(mut watch)) = (store.made(), store.watch_all()) else {
            thread::sleep(Duration::from_secs(2));
            continue;
        };
        // what the bucket held as the watch opened, until all of it came
        let mut filling = Some(versions::Entries::new());
        // a bucket made again holds nothing of what a flow read in the former
        let mut made_again = former.replace(made).is_some_and(|former| former != made);
        if made_again {
            // it counts its revisions from 1 again
            hearing = Hearing::default();
        }
        hearing.opened();
        let mut looked = Instant::now();
        let mut given_at = looked;
        while RUNNING.load(Ordering::SeqCst) {
            if looked.elapsed() >= Duration::from_secs(1) {
                looked = Instant::now();
                // another bucket under the name: not an answer that failed,
                // which the watch itself ends on
                if let Ok((now, last)) = store.made_and_last() {
                    if now != made {
                        break;
                    }
                    let heard = match filling {
                        None => hearing.look(last, |given| store.written_after(given)),
                        Some(_) => hearing.filling(given_at, looked, || store.empty()),
                    };
                    if let Heard::Deaf { say } = heard {
                        if say {
                            eprintln!(
                                "[vejas] versions: the watch of the published versions gives nothing of a write that the bus holds; it is opened again"
                            );
                        }
                        break;
                    }
                }
                evict_waiting(&registry, &root, &js, &store, &mut waiting);
            }
            // until the table is filled, an empty bucket is said at once: a
            // start waits for it
            let most = Duration::from_millis(if filling.is_some() { 10 } else { 500 });
            let change = match watch.next_change(most) {
                Ok(change) => change,
                Err(_) => break,
            };
            // all of it came with its last write, or with none when it holds
            // no write
            let all = match &change {
                Some(change) => change.pending == 0,
                None => filling.is_some() && store.empty() == Ok(true),
            };
            if let Some(change) = &change {
                hearing.gave(change.revision);
                given_at = Instant::now();
                let held = versions::held(change.put.then_some(change.value.as_slice()), change.revision);
                match &mut filling {
                    Some(entries) => {
                        entries.insert(change.key.clone(), held);
                    }
                    None => versions::saw(&change.key, held),
                }
            }
            if all {
                if let Some(entries) = filling.take() {
                    versions::filled(entries);
                    // a version may name what no file does
                    know_secrets(&root);
                }
            }
            // once the table holds the new bucket: its flows start again on it
            if made_again && filling.is_none() {
                made_again = false;
                restart_versioned(&registry, &root);
            }
            let Some(changed) = change else { continue };
            if changed.put && filling.is_none() {
                know_secrets(&root);
            }
            let (key, revision) = (changed.key, changed.revision);
            // An entry stored under a key of an earlier release, which came from
            // the flow's name: no flow reads it, so it is evicted once and
            // audited. The watch opens with what the bucket holds, so this
            // is the changeover (ADR-0021).
            if let Some(note) = versions::evict_foreign(&store, &key, now_secs()) {
                let unit = note["flow"].as_str().unwrap_or("versions").to_string();
                let mut record = json!({
                    "ts": now_secs(), "actor": "eviction", "unit": unit,
                    "kind": "overlay-evicted", "reason": "changeover",
                    "key": key, "parent": note["parent"],
                });
                // the entry is under the flow's name: its file is known when
                // one flow alone has that name
                if let [file] = flow_files(&registry, &root, &unit).as_slice() {
                    record["file"] = json!(file);
                }
                if let Err(why) = connectors::to_audit(&js, &unit, &record) {
                    audit_unwritten(&unit, &record, &why);
                }
                continue;
            }
            start_on_version(&registry, &root, &key, revision);
        }
        thread::sleep(Duration::from_secs(1)); // watch ended: reconnect
    }
}

/// The files, from the root, of the flows named `unit`.
fn flow_files(registry: &Registry, root: &Path, unit: &str) -> Vec<String> {
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    reg.values()
        .filter(|handle| matches!(handle.spec.kind, Kind::Flow) && handle.spec.name == unit)
        .filter_map(|handle| unit_rel(root, &handle.spec.path))
        .collect()
}

/// Start again each flow that read an entry of a bucket that is gone.
fn restart_versioned(registry: &Registry, root: &Path) {
    let names: Vec<String> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.values().filter(|handle| handle.read_an_entry()).map(|handle| handle.spec.name.clone()).collect()
    };
    for name in names {
        eprintln!("[vejas] the versions' bucket was made again → hot-reloading {name}");
        restart_unit(registry, root, &name);
    }
}

/// The flow whose file has the key `key` starts again on the entry at
/// `revision`, unless it read it or has yet to read: it then compares as its
/// read ends. Asked by what writes a version, at once, and by the watch of
/// the versions, for every change.
pub(crate) fn start_on_version(registry: &Registry, root: &Path, key: &str, revision: u64) {
    start_on_version_by(registry, root, key, revision, |name| {
        eprintln!("[vejas] version change for {name} → hot-reloading");
        // a load: a source that the version adds is read from now
        start_again(registry, root, name, Some(Instant::now()));
    });
}

/// [`start_on_version`], with the start given. Of two that ask for a version,
/// one starts the unit: the question is asked again in the turn of
/// [`RELOADS`] that starts it. No turn is taken where nothing is to start.
pub(crate) fn start_on_version_by(registry: &Registry, root: &Path, key: &str, revision: u64, start: impl FnOnce(&str)) {
    let due = || {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.values()
            .find(|handle| {
                matches!(handle.spec.kind, Kind::Flow)
                    && unit_rel(root, &handle.spec.path).is_some_and(|rel| versions::key_for(&rel) == key)
            })
            .filter(|handle| handle.told_of_version(revision))
            .map(|handle| handle.spec.name.clone())
    };
    if due().is_none() {
        return;
    }
    RELOADS.alone(|| {
        if let Some(name) = due() {
            start(&name);
        }
    });
}

/// Stop one unit and start it again (secret rotation, a promoted version),
/// when no reload and no other restart runs ([`RELOADS`]). It returns at once:
/// the unit starts once the run it replaces has ended ([`start_proc`]).
pub(crate) fn restart_unit(registry: &Registry, root: &Path, name: &str) -> bool {
    RELOADS.alone(|| start_again(registry, root, name, None))
}

/// [`restart_unit`], in a turn of [`RELOADS`] that the caller has. The unit
/// keeps its file and its text: only a reload takes another. One refused at
/// load stays so.
fn start_again(registry: &Registry, root: &Path, name: &str, at: Option<Instant>) -> bool {
    let spec = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let runs = |handle: &&Arc<Handle>| !handle.stop.load(Ordering::SeqCst) && !handle.removed.load(Ordering::SeqCst);
        reg.get(name).filter(runs).map(|handle| handle.spec.clone())
    };
    let Some(spec) = spec else { return false };
    start_proc_at(registry, spec, root, at);
    true
}

/// Of the units `specs`, those that read the same durable consumer as
/// another (`detect:pkg:x` and `detect:pkg_x` both read `detect_pkg_x`),
/// each with the name of one it shares it with. Neither is loaded: two units
/// on one durable would each take part of the other's messages, and a detect
/// unit with state deletes, at each start, the consumers that its durable
/// names and it does not read. Only units that read the bus count
/// ([`makes_consumer`]): a flow that only answers its api, a detect unit of
/// timers alone, or a source, reads no durable, and runs beside one whose name
/// gives the same. Their files are read only when two names give one durable.
pub(crate) fn durable_clashes(specs: &[Spec]) -> HashMap<String, String> {
    let mut by_durable: HashMap<String, Vec<&Spec>> = HashMap::new();
    for spec in specs {
        by_durable.entry(reads(spec)).or_default().push(spec);
    }
    let mut clashes = HashMap::new();
    for given in by_durable.values().filter(|given| given.len() > 1) {
        let names: Vec<&str> = given.iter().filter(|spec| makes_consumer(spec)).map(|spec| spec.name.as_str()).collect();
        for name in &names {
            if let Some(other) = names.iter().find(|other| *other != name) {
                clashes.insert(name.to_string(), other.to_string());
            }
        }
    }
    clashes
}

/// Whether the unit makes its durable consumer when it runs: a flow with a
/// `source`, a detect unit with a `.from()`, a sink. Read off its file as it is
/// now; a file that cannot be read, parsed or compiled makes none, as its unit
/// fails before it would.
pub(crate) fn makes_consumer(spec: &Spec) -> bool {
    let Ok(src) = fs::read_to_string(&spec.path) else {
        return false;
    };
    match spec.kind {
        Kind::Flow => vjs::parse(&src).is_ok_and(|prog| prog.source.is_some()),
        // compiled where a panic of the engine stops nothing but this answer
        Kind::Detect => matches!(caught(|| compile_detect(&src)), Ok(Ok(program)) if !program.sources().is_empty()),
        Kind::Connector => {
            let driver = vjs::parse(&src).ok().and_then(|prog| connectors::driver_for(prog.driver.as_deref()?));
            driver.is_some_and(|driver| driver.kind().starts_with("sink"))
        }
    }
}

/// The units of `specs` that are not loaded, each with why: those of a
/// refused package, and, of the others, those that read the durable consumer
/// of another (`durable_clashes`).
pub(crate) fn unloaded(specs: &[Spec], not_running: &HashMap<PathBuf, Result<bool, String>>) -> HashMap<String, String> {
    // packages/<pkg>/<flows|connectors|detects>/<file>
    let refusal = |spec: &Spec| not_running.get(spec.path.parent()?.parent()?)?.as_ref().err();
    // a path is taken apart only where a package does not run: the api
    // routes are read at each request
    let refused = if not_running.is_empty() { &[] } else { specs };
    let mut out: HashMap<String, String> =
        refused.iter().filter_map(|spec| Some((spec.name.clone(), refusal(spec)?.clone()))).collect();
    let others: Vec<Spec>;
    let specs = if out.is_empty() {
        specs
    } else {
        others = specs.iter().filter(|spec| !out.contains_key(&spec.name)).cloned().collect();
        &others
    };
    let twice = names_given_twice(specs);
    for (name, other) in durable_clashes(specs) {
        let Some(spec) = specs.iter().find(|spec| spec.name == name) else { continue };
        let why = format!(
            "not loaded: it reads the durable consumer {} as {other} does; rename one of the two files",
            reads(spec)
        );
        out.insert(name, why);
    }
    out.extend(twice);
    out
}

/// Of the units `specs`, those whose name two files give (a `:` in a file's
/// name does it), each with why: neither is loaded.
fn names_given_twice(specs: &[Spec]) -> Vec<(String, String)> {
    let mut by_name: HashMap<&str, Vec<String>> = HashMap::new();
    for spec in specs {
        by_name.entry(&spec.name).or_default().push(unit_path(spec));
    }
    by_name
        .into_iter()
        .filter(|(_, paths)| paths.len() > 1)
        .map(|(name, mut paths)| {
            paths.sort();
            let why = format!("not loaded: {} both give this name; rename one of the files", paths.join(" and "));
            (name.to_string(), why)
        })
        .collect()
}

/// A unit's file from the root, as its package and its folder say it.
fn unit_path(spec: &Spec) -> String {
    let part = |path: Option<&Path>| path.and_then(Path::file_name).unwrap_or_default().to_string_lossy().into_owned();
    let (dir, file) = (part(spec.path.parent()), part(Some(&spec.path)));
    if spec.pkg == ROOT_PACKAGE {
        format!("{dir}/{file}")
    } else {
        format!("packages/{}/{dir}/{file}", spec.pkg)
    }
}

/// The files that serve an api route or a tool: those of `vjs_files`, without
/// the ones whose name starts with `_`, those of a package that does not run
/// and those of the units not loaded (`unloaded`).
pub(crate) fn serving_files(root: &Path) -> Vec<(PathBuf, String)> {
    let not_running = packages_not_running(root);
    let all = scan_packages(root, &not_running);
    let refused = unloaded(&all, &not_running);
    let refused: HashSet<&Path> = if refused.is_empty() {
        HashSet::new()
    } else {
        all.iter().filter(|spec| refused.contains_key(&spec.name)).map(|spec| spec.path.as_path()).collect()
    };
    let mut files = vjs_files(root);
    files.retain(|(path, _)| {
        let name = path.as_os_str().as_encoded_bytes().rsplit(|b| *b == std::path::MAIN_SEPARATOR as u8).next();
        !name.is_some_and(|name| name.starts_with(b"_"))
            && !refused.contains(path.as_path())
            // flows/ or services/ of the root, or of a package
            && (not_running.is_empty()
                || !path.parent().and_then(Path::parent).is_some_and(|dir| not_running.contains_key(dir)))
    });
    files
}

/// What a reload answers: the units it found, those it started and those it
/// stopped.
pub(crate) type Counts = (usize, usize, usize);

/// The reloads of the units, and the restarts of one unit, run one at a time
/// in the process, whoever asks: the API, an MCP call, the control channel,
/// a promoted version or a secret set again. A reload asked while another
/// runs waits for it, and the reloads asked meanwhile then run as one: each
/// caller gets the answer of a reload that started after it asked.
pub(crate) struct Reloads {
    turns: Mutex<Turns>,
    /// Told when a turn ends.
    next: std::sync::Condvar,
}

pub(crate) struct Turns {
    /// A reload, or a restart of one unit, runs.
    busy: bool,
    /// The reloads started, and those ended.
    started: u64,
    ended: u64,
    /// What the last reload ended answered, or, when it failed, the message
    /// it failed with.
    answer: Result<Counts, String>,
    /// The callers waiting for their turn.
    pub(crate) waiting: usize,
}

pub(crate) static RELOADS: Reloads = Reloads::new();

impl Reloads {
    pub(crate) const fn new() -> Reloads {
        Reloads {
            turns: Mutex::new(Turns { busy: false, started: 0, ended: 0, answer: Ok((0, 0, 0)), waiting: 0 }),
            next: std::sync::Condvar::new(),
        }
    }

    pub(crate) fn turns(&self) -> std::sync::MutexGuard<'_, Turns> {
        self.turns.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Wait until a turn ends.
    fn wait<'a>(&self, mut turns: std::sync::MutexGuard<'a, Turns>) -> std::sync::MutexGuard<'a, Turns> {
        turns.waiting += 1;
        turns = self.next.wait(turns).unwrap_or_else(std::sync::PoisonError::into_inner);
        turns.waiting -= 1;
        turns
    }

    /// The turn ends: a caller waiting takes the next one.
    fn end_turn(&self, mut turns: std::sync::MutexGuard<'_, Turns>) {
        turns.busy = false;
        if turns.waiting > 0 {
            self.next.notify_all();
        }
    }

    /// Run `reload`, or wait for the reload that runs next: the answer of a
    /// reload that started after this call. A reload that fails fails each
    /// of its callers, with its message.
    pub(crate) fn reload(&self, reload: impl FnOnce() -> Counts) -> Counts {
        let mut turns = self.turns();
        // the first reload to start from now on
        let mine = turns.started + 1;
        while turns.ended < mine && turns.busy {
            turns = self.wait(turns);
        }
        if turns.ended >= mine {
            // it ran meanwhile: its answer, or that of a later one
            let answer = turns.answer.clone();
            drop(turns);
            return answer.unwrap_or_else(|text| {
                std::panic::resume_unwind(Box::new(format!("the reload this call waited for failed: {text}")))
            });
        }
        // nothing runs, and no reload started since this call: this one does
        turns.busy = true;
        turns.started += 1;
        drop(turns);
        let ran = caught(|| Ok(reload())).and_then(|counts| counts);
        let mut turns = self.turns();
        turns.ended = turns.started;
        turns.answer = ran.clone();
        self.end_turn(turns);
        ran.unwrap_or_else(|text| std::panic::resume_unwind(Box::new(text)))
    }

    /// Run `restart` alone: once no reload and no other restart runs.
    pub(crate) fn alone<T>(&self, restart: impl FnOnce() -> T) -> T {
        let mut turns = self.turns();
        while turns.busy {
            turns = self.wait(turns);
        }
        turns.busy = true;
        drop(turns);
        // the turn ends on every way out of `restart`, an unwinding one too
        struct Ends<'a>(&'a Reloads);
        impl Drop for Ends<'_> {
            fn drop(&mut self) {
                self.0.end_turn(self.0.turns());
            }
        }
        let _ends = Ends(self);
        restart()
    }
}

static RELOADED: AtomicU64 = AtomicU64::new(0);

/// How many reloads have begun: a unit that waits out a refused credential
/// ends its wait at one.
pub(crate) fn reloads() -> u64 {
    RELOADED.load(Ordering::SeqCst)
}

/// A reload, by whatever way it comes: the file of the API's clients is read
/// again (ADR-0049), then the units ([`reload_units`]), and the routes of a
/// client that no flow declares are said.
pub(crate) fn reload(registry: &Registry, root: &Path) -> Counts {
    reload_with_clients(registry, root).0
}

/// What a way of reloading answers (`POST /reload`, `vejas_reload`, the control
/// subject): the counts, and `api_clients` when there is a file of clients.
pub(crate) fn reload_answer(registry: &Registry, root: &Path) -> Value {
    let ((total, started, stopped), api_clients) = reload_with_clients(registry, root);
    let mut said = json!({"total": total, "started": started, "stopped": stopped});
    if let Some(of_the_file) = api_clients {
        said["api_clients"] = of_the_file;
    }
    if let Some(why) = configured::refused() {
        said["environment"] = json!({"error": why});
    }
    said
}

fn reload_with_clients(registry: &Registry, root: &Path) -> (Counts, Option<Value>) {
    // a certificate renewed on disk is taken at every reload
    crate::tls::look();
    // and no answer that was kept before is given again
    crate::connectors::kept::table().empty();
    // first, so that a client taken out of the file is refused at once
    let api_clients = api_clients_reload();
    let counts = RELOADS.reload(|| {
        // before the files are scanned
        configured::reload(root);
        configured::say_unread(root);
        reload_now(registry, root)
    });
    if api_clients.is_some() {
        say_undeclared(root);
    }
    (counts, api_clients)
}

/// Rescan the files and run the units they give ([`reload_now`]), one reload
/// at a time ([`Reloads`]). The clients and the environment are not read: the
/// start has read them.
pub(crate) fn reload_units(registry: &Registry, root: &Path) -> Counts {
    RELOADS.reload(|| reload_now(registry, root))
}

/// The units a reload would start, start again or stop, by name: where the
/// files are not what runs.
pub(crate) fn not_reloaded(registry: &Registry, root: &Path) -> Vec<String> {
    // with the values as the disk gives them now, which a reload would take
    let table = configured::on_disk(root);
    let (all, not_loaded) = configured::under(&table, || {
        let not_running = packages_not_running(root);
        let all = scan_packages(root, &not_running);
        let not_loaded = unloaded(&all, &not_running);
        (all, not_loaded)
    });
    // of two files that give one name, the last is kept, as a reload does
    let wanted: HashMap<String, Spec> = all.into_iter().map(|spec| (spec.name.clone(), spec)).collect();
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let runs_as_is = |spec: &&Spec| {
        reg.get(&spec.name).is_some_and(|handle| {
            // a unit refused runs nothing: it is as the files say once it is
            // stopped, whatever its file's time, which no reload takes
            let refused = not_loaded.contains_key(&spec.name);
            !handle.removed.load(Ordering::SeqCst)
                && handle.stop.load(Ordering::SeqCst) == refused
                && (refused || handle.spec.file() == spec.file() && !values_changed(handle, &table))
        })
    };
    let changed = wanted.values().filter(|spec| !runs_as_is(spec)).map(|spec| &spec.name);
    let gone = reg.iter().filter(|(name, handle)| !wanted.contains_key(*name) && !handle.removed.load(Ordering::SeqCst));
    let names: std::collections::BTreeSet<String> = changed.chain(gone.map(|(name, _)| name)).cloned().collect();
    names.into_iter().collect()
}

/// The files that writes under way are about to write, or have written and
/// not reloaded yet: they do not wait for a reload, theirs comes.
static WRITING: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The files of one write under way, in [`WRITING`] until it is dropped.
#[must_use = "held until the reload that follows the write has ended"]
pub(crate) struct Writing(Vec<PathBuf>);

impl Drop for Writing {
    fn drop(&mut self) {
        let mut writing = WRITING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for file in &self.0 {
            if let Some(at) = writing.iter().position(|held| held == file) {
                writing.swap_remove(at);
            }
        }
    }
}

/// Why nothing is written (409) while files changed on the disk wait for a
/// reload ([`not_reloaded`]): `stands` says of a unit's name whether it is in
/// the way of what would be written. Ten units at most by name. Else `files`,
/// those about to be written, are under way: the units of the files that other
/// writes hold stand in nobody's way.
pub(crate) fn refuse_unreloaded(
    registry: &Registry,
    root: &Path,
    files: Vec<PathBuf>,
    stands: impl Fn(&str) -> bool,
) -> Result<Writing, Refused> {
    unless_waiting(registry, root, files, stands).map_err(|names| {
        Refused(409, format!(
            "files changed on the disk that no reload took yet: {names}. Nothing was written: reload first \
             (POST /reload), then try again"
        ))
    })
}

/// The look of [`refuse_unreloaded`]: the [`Writing`], or the units in the way.
pub(crate) fn unless_waiting(
    registry: &Registry,
    root: &Path,
    files: Vec<PathBuf>,
    stands: impl Fn(&str) -> bool,
) -> Result<Writing, String> {
    // one turn for the look and the mark: no reload runs meanwhile
    let (names, writing) = RELOADS.alone(|| {
        let mut names = not_reloaded(registry, root);
        names.retain(|name| stands(name));
        let mut held = WRITING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !names.is_empty() && !held.is_empty() {
            let theirs = units_of(registry, root, &held);
            names.retain(|name| !theirs.contains(name));
        }
        if !names.is_empty() {
            return (names, None);
        }
        held.extend(files.iter().cloned());
        (names, Some(Writing(files)))
    });
    if let Some(writing) = writing {
        return Ok(writing);
    }
    let more = match names.len().saturating_sub(10) {
        0 => String::new(),
        n => format!(" and {n} more"),
    };
    Err(format!("{}{more}", names[..names.len().min(10)].join(", ")))
}

/// The units that a write of `files` replaces, so that they do not stand in its
/// way: those of the unit files. None of a package whose switch is not the one
/// loaded: the write's reload would put it on or off.
pub(crate) fn own_units(registry: &Registry, root: &Path, files: &[PathBuf]) -> HashSet<String> {
    let now = packages_not_running(root);
    let held = SWITCHES.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let loaded = held.get(root);
    let own: Vec<PathBuf> = files
        .iter()
        .filter(|file| file.file_name().is_none_or(|name| name != "package.vjs"))
        .filter(|file| {
            // packages/<pkg>/<flows|connectors|detects>/<file>
            let Some(dir) = file.parent().and_then(Path::parent) else { return true };
            now.get(dir) == loaded.and_then(|loaded| loaded.get(dir))
        })
        .cloned()
        .collect();
    drop(held);
    units_of(registry, root, &own)
}

/// The names of the units that `files` give, or gave when they were loaded: of
/// a `package.vjs`, those of its folder, on or off.
pub(crate) fn units_of(registry: &Registry, root: &Path, files: &[PathBuf]) -> HashSet<String> {
    let loaded: Vec<Spec> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.values().map(|handle| handle.spec.clone()).collect()
    };
    let all = loaded.into_iter().chain(scan_packages(root, &HashMap::new()));
    let switched = |spec: &Spec| {
        let dir = spec.path.parent().and_then(Path::parent);
        dir.is_some_and(|dir| files.contains(&dir.join("package.vjs")))
    };
    all.filter(|spec| files.contains(&spec.path) || switched(spec)).map(|spec| spec.name).collect()
}

/// What became of units just made or started again: those that run, those
/// that do not, each with why, and those that have not said yet.
pub(crate) struct Outcomes {
    pub(crate) started: Vec<String>,
    pub(crate) refused: Vec<Value>,
    pub(crate) starting: Vec<String>,
}

/// Wait for each of `units` to say whether it runs, `within` at most for them
/// all.
pub(crate) fn outcomes(registry: &Registry, mut units: Vec<String>, within: Duration) -> Outcomes {
    units.sort_unstable();
    let until = Instant::now() + within;
    let mut out = Outcomes { started: Vec::new(), refused: Vec::new(), starting: Vec::new() };
    let mut pause = Duration::from_millis(1);
    loop {
        units.retain(|name| {
            let handle = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(name).cloned();
            let Some(handle) = handle else { return true };
            let state = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            match state.status.as_str() {
                "starting" | "waiting" => return true,
                status @ ("failed" | "restarting" | "stopped") => {
                    let why = state.last_error.text().unwrap_or(status);
                    out.refused.push(json!({"unit": name, "reason": record::shown().text(why, false)}));
                }
                _ => out.started.push(name.clone()),
            }
            false
        });
        if units.is_empty() || Instant::now() >= until {
            out.starting = units;
            return out;
        }
        thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(50));
    }
}

/// What the answer of a write says once its reload is asked, when the unit of
/// the file at `path` does not run: `not_running` with why, or `starting` when
/// it has not said within 3 s. A file that gives no unit says nothing.
pub(crate) fn say_whether_it_runs(registry: &Registry, root: &Path, path: &Path, answer: &mut Value) {
    // of every package, one that is switched off too
    let Some(unit) = scan_packages(root, &HashMap::new()).into_iter().find(|spec| spec.path == path) else { return };
    let package = path.parent().and_then(Path::parent);
    if package.and_then(|dir| packages_not_running(root).remove(dir)) == Some(Ok(false)) {
        answer["not_running"] = json!({"unit": unit.name, "reason": "its package is switched off (ENABLED = false)"});
        return;
    }
    let Outcomes { refused, starting, .. } = outcomes(registry, vec![unit.name], Duration::from_secs(3));
    if let Some(refused) = refused.into_iter().next() {
        answer["not_running"] = refused;
    } else if !starting.is_empty() {
        answer["starting"] = true.into();
    }
}

/// Run the units the files give: a new unit, or one whose file changed,
/// starts, and a unit whose file is gone stops. It waits on no run: a unit
/// started takes nothing until the runs it replaces have ended
/// ([`after_the_runs_it_replaces`]).
pub(crate) fn reload_now(registry: &Registry, root: &Path) -> Counts {
    // the first load is the start of the process
    let first = RELOADED.fetch_add(1, Ordering::SeqCst) == 0;
    *LOADED.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(if first { *STARTED } else { Instant::now() });
    // before any unit starts: a reference that clashes resolves for none
    know_secrets(root);
    let not_running = packages_not_running(root);
    SWITCHES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(root.to_path_buf(), not_running.clone());
    let all = scan_packages(root, &not_running);
    let not_loaded = unloaded(&all, &not_running);
    // the files of a package that is switched off still give their units
    let given = scan_packages(root, &HashMap::new());
    // of each connector and rule, the digest of its text; and the connectors
    // that hold under a name shorter than their place: a lease, an MQTT session
    let (mut texts, mut alone) = (BTreeMap::new(), std::collections::BTreeSet::new());
    for spec in given.iter().filter(|spec| matches!(spec.kind, Kind::Connector | Kind::Detect)) {
        let Ok(src) = fs::read_to_string(&spec.path) else { continue };
        if spec.kind == Kind::Connector {
            let driver = vjs::parse(&src).ok().and_then(|prog| connectors::driver_for(prog.driver.as_deref()?));
            if driver.is_some_and(|driver| cluster::is_singleton(driver.kind()) || driver.kind() == "sink:mqtt") {
                alone.insert(spec.name.clone());
            }
        }
        texts.insert(spec.name.clone(), places::digest(&src));
    }
    vejas_connector::durable::units_given(given.into_iter().map(|spec| spec.name).collect());
    for why in not_running.values().filter_map(|state| state.as_ref().err()) {
        eprintln!("[vejas] {why}");
    }
    let mut wanted: HashMap<String, Spec> = HashMap::new();
    for spec in all {
        wanted.insert(spec.name.clone(), spec);
    }
    // a tool name refused serves none of the files that give it, and says so
    // once (ADR-0045)
    let refused: std::collections::BTreeSet<String> = tools_in(root, versions::on_file).1.into_values().collect();
    for why in refused {
        eprintln!("[vejas] {why}");
    }
    // Routes that another file keeps: a flow refuses its own as it starts
    // (`supervise_vjs`), so one whose answer changed starts again. A service
    // is no unit, and is named here.
    let routes = route_refusals(root).unwrap_or_default();
    for (path, why) in routes.iter().filter(|(path, _)| wanted.values().all(|spec| spec.path != **path)) {
        eprintln!("[vejas] {}: {why}", unit_rel(root, path).unwrap_or_default());
    }
    let mut started = 0;
    let mut stopped = 0;
    // of each unit: whether it is stopped, its file, the route refusal it
    // shows, and whether a value it holds changed
    let table = configured::current();
    let current: HashMap<String, (bool, (u64, u64), Option<String>, bool)> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, handle) in reg.iter() {
            if !wanted.contains_key(name) {
                handle.removed.store(true, Ordering::SeqCst);
                if !handle.stop.swap(true, Ordering::SeqCst) {
                    stopped += 1;
                }
            }
        }
        reg.iter()
            .map(|(n, h)| {
                let changed = values_changed(h, &table);
                let state = h.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let refused = state.last_error.text().filter(|why| why.starts_with("its route, ")).map(String::from);
                (n.clone(), (h.stop.load(Ordering::SeqCst), h.spec.file(), refused, changed))
            })
            .collect()
    };
    // Every run this reload replaces is told to stop before any unit starts:
    // a unit that starts waits for each run stopped before it that reads its
    // durable consumer, its own and that of a unit whose file was renamed
    // to its name.
    let mut refusals: Vec<(Spec, String)> = Vec::new();
    let mut starts: Vec<Spec> = Vec::new();
    for (name, spec) in &wanted {
        if let Some(why) = not_loaded.get(name) {
            let said = {
                let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                match reg.get(name) {
                    Some(handle) => {
                        if !handle.stop.swap(true, Ordering::SeqCst) {
                            stopped += 1;
                        }
                        handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last_error.text() == Some(why.as_str())
                    }
                    None => false,
                }
            };
            if !said {
                // a package's refusal is said above, once for the package
                if !not_running.values().any(|state| state.as_ref().err() == Some(why)) {
                    eprintln!("[vejas] {name}: {why}");
                }
                refusals.push((spec.clone(), why.clone()));
            }
            continue;
        }
        let restart = match current.get(name) {
            None => true,
            Some((true, ..)) => true,
            Some((false, old_file, refused, changed))
                if *old_file != spec.file() || refused.as_ref() != routes.get(&spec.path) || *changed =>
            {
                if let Some(handle) = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(name) {
                    handle.stop.store(true, Ordering::SeqCst);
                }
                stopped += 1;
                true
            }
            _ => false,
        };
        if restart {
            starts.push(spec.clone());
        }
    }
    for (spec, why) in refusals {
        refuse_proc(registry, spec, why);
    }
    // once the runs that it replaces are told to stop: none of them takes a
    // place of this load
    places::FILES.given(texts, alone);
    for spec in starts {
        start_proc(registry, spec, root);
        started += 1;
    }
    (wanted.len(), started, stopped)
}
