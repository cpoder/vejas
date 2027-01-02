//! The one door of the log: what the process writes on its standard error.
//! The `eprintln!` of the runtime and of this crate both end here, so that a
//! line goes through the masks of its process, whoever writes it.
//!
//! The runtime writes its lines as text, or each as one JSON object
//! ([`as_json`]), and its panics through the same door ([`report_panics`]).

use std::borrow::Cow;
use std::cell::Cell;
use std::io::Write as _;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type Mask = fn(&str) -> String;

static MASK: OnceLock<Mask> = OnceLock::new();

/// Set when each line of the log is written as a JSON object.
static JSON: OnceLock<()> = OnceLock::new();

/// What the name of a unit begins with.
pub const UNIT_KINDS: [&str; 4] = ["flow:", "connector:", "detect:", "service:"];

thread_local!(static MASKING: Cell<bool> = const { Cell::new(false) });

/// What is written for a line that the masks would have to read while they are
/// being read or renewed on the same thread: it would wait for itself.
const WITHHELD: &str = "[vejas] a line written while the masks were being read is withheld";

/// The masks of this process. The runtime sets them before its first line; a
/// bridge sets none, and its lines are written as they are.
pub fn mask_with(mask: Mask) {
    let _ = MASK.set(mask);
}

/// `text` as this process shows it: masked when a mask is set.
pub fn masked(text: &str) -> Cow<'_, str> {
    MASK.get().map_or(Cow::Borrowed(text), |mask| Cow::Owned(through(*mask, text)))
}

fn through(mask: Mask, text: &str) -> String {
    let masking = Masking::raise();
    if masking.0 == Some(true) {
        return WITHHELD.to_string();
    }
    mask(text)
}

/// The thread's flag, up while this lives, then as it was found, after a panic
/// too. A thread that is ending has no flag left, and nothing of the masks to
/// wait for.
struct Masking(Option<bool>);

impl Masking {
    fn raise() -> Masking {
        Masking(MASKING.try_with(|masking| masking.replace(true)).ok())
    }
}

impl Drop for Masking {
    fn drop(&mut self) {
        if let Some(found) = self.0 {
            let _ = MASKING.try_with(|masking| masking.set(found));
        }
    }
}

/// Run `renew`, the masks' own work: a line it writes is withheld, never
/// waited for.
pub fn masking<T>(renew: impl FnOnce() -> T) -> T {
    let _masking = Masking::raise();
    renew()
}

/// Whether `value`, of `VEJAS_LOG_FORMAT`, asks for a JSON object a line: the
/// variable takes `text`, which is also what it says unset, or `json`.
pub fn asks_json(value: Option<&std::ffi::OsStr>) -> Result<bool, String> {
    match value.map(|value| (value.to_str(), value)) {
        None | Some((Some("text"), _)) => Ok(false),
        Some((Some("json"), _)) => Ok(true),
        Some((_, value)) => Err(format!("VEJAS_LOG_FORMAT={value:?} is not a format of the log: `text` or `json`")),
    }
}

/// From now on each line of the log is one JSON object. The runtime alone says
/// so, before its first line.
pub fn as_json() {
    let _ = JSON.set(());
}

/// Write a line of the log.
pub fn line(args: std::fmt::Arguments) {
    write(None, shown(args));
}

/// Write a line that is `unit`'s and does not begin with its name, what the
/// command of a connector wrote for one: as text it is the line alone, and in
/// JSON its object has the unit.
pub fn line_of(unit: &str, args: std::fmt::Arguments) {
    write(Some(unit), shown(args));
}

fn shown(args: std::fmt::Arguments) -> String {
    match MASK.get() {
        Some(mask) => through(*mask, &args.to_string()),
        None => args.to_string(),
    }
}

/// Write a line as it is, also while the masks are renewed: for what the masks
/// say of themselves, which holds no value.
pub fn unmasked(args: std::fmt::Arguments) {
    write(None, args.to_string());
}

/// A masked line, in one write, so that no line is cut by another.
fn write(unit: Option<&str>, mut line: String) {
    let mut log = std::io::stderr().lock();
    // the time is taken while no other line can be written: the times of the
    // lines are in the order of the lines
    if JSON.get().is_some() {
        line = object(unit, &line, SystemTime::now());
    }
    line.push('\n');
    let _ = log.write_all(line.as_bytes());
}

/// The object of a masked line written at `at`. Its `unit` is the one given, or
/// the one whose name the line begins with, and its `message` what follows. A
/// line of the runtime's own has no unit.
fn object(unit: Option<&str>, line: &str, at: SystemTime) -> String {
    let (unit, message) = match unit {
        Some(unit) => (Some(unit), line),
        None => headed(line),
    };
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut time = crate::clock::iso8601_utc(since.as_secs());
    // the milliseconds go before the `Z`
    time.insert_str(time.len() - 1, &format!(".{:03}", since.subsec_millis()));
    let text = |text: &str| serde_json::Value::from(text).to_string();
    let unit = unit.map_or_else(String::new, |unit| format!(r#""unit":{},"#, text(unit)));
    format!(r#"{{"time":"{time}",{unit}"message":{}}}"#, text(message))
}

/// The unit whose name a line begins with, and what follows: `[flow:orders] …`,
/// or `[vejas] flow:orders: …` as the runtime says of a unit. Any other line is
/// kept whole, without the `[vejas] ` of the runtime's own: a list (`[1, 2]`)
/// is no name.
fn headed(line: &str) -> (Option<&str>, &str) {
    let named = |name: &str| !name.contains('\n') && UNIT_KINDS.iter().any(|kind| name.starts_with(kind));
    if let Some(rest) = line.strip_prefix("[vejas] ") {
        // a refused connector is said as `connector connector:name: why`
        let rest = rest.strip_prefix("connector ").filter(|name| name.starts_with("connector:")).unwrap_or(rest);
        return match rest.split_once(": ").filter(|(name, _)| named(name) && !name.contains(char::is_whitespace)) {
            Some((name, said)) => (Some(name), said),
            None => (None, rest),
        };
    }
    match line.strip_prefix('[').and_then(|rest| rest.split_once("] ")).filter(|(name, _)| named(name) && !name.contains(']')) {
        Some((name, said)) => (Some(name), said),
        None => (None, line),
    }
}

/// From now on a panic is one line of the log, masked: the thread's name, the
/// place, the message, and the trace when `RUST_BACKTRACE` asks for one. What
/// cannot be masked is withheld, and the line has the place.
pub fn report_panics() {
    std::panic::set_hook(Box::new(|panic| {
        let place = panic.location().map_or_else(|| "an unknown place".to_string(), ToString::to_string);
        let said = format!(
            "[vejas] thread '{}' panicked at {place}: {}",
            std::thread::current().name().unwrap_or("<unnamed>"),
            panic.payload_as_str().unwrap_or("a value that is no text"),
        );
        let trace = std::backtrace::Backtrace::capture();
        let trace = (trace.status() == std::backtrace::BacktraceStatus::Captured).then(|| trace.to_string());
        // a panic of the masks themselves: they are not asked about it
        let masking = MASKING.try_with(Cell::get).unwrap_or(false);
        let line = if masking { None } else { masked_apart(said, trace) };
        write(None, line.unwrap_or_else(|| format!("[vejas] a thread panicked at {place}: what it said cannot be masked and is withheld")));
    }));
}

/// How long the masks are given to read what a panic said.
const MASKED_WITHIN: Duration = Duration::from_secs(5);

/// What a panic said, masked by a thread of its own; `None` when the masks
/// cannot read it. On the thread that panicked, a panic of the masks would end
/// the process, and a lock of theirs that it holds would be waited for for ever.
fn masked_apart(said: String, trace: Option<String>) -> Option<String> {
    let (tell, told) = std::sync::mpsc::channel();
    let masks = move || {
        let mut line = shown(format_args!("{said}"));
        // a line of it at a time: the masks cut a long text
        for frame in trace.iter().flat_map(|trace| trace.lines()) {
            line.push('\n');
            line.push_str(&shown(format_args!("{frame}")));
        }
        let _ = tell.send(line);
    };
    std::thread::Builder::new().name("masks".into()).spawn(masks).ok()?;
    told.recv_timeout(MASKED_WITHIN).ok()
}

/// A log that takes no line until this is let go, for a test.
#[cfg(test)]
pub(crate) fn taking_no_line() -> std::io::StderrLock<'static> {
    std::io::stderr().lock()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mask_that_writes_a_line_does_not_wait_for_itself() {
        fn writes(text: &str) -> String {
            format!("{}|{text}", through(writes, "inner"))
        }
        assert_eq!(through(writes, "outer"), format!("{WITHHELD}|outer"));
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    #[test]
    fn a_line_written_while_the_masks_are_renewed_is_withheld() {
        // a renewal inside another one leaves the flag up
        let said = masking(|| {
            masking(|| ());
            through(str::to_uppercase, "inside")
        });
        assert_eq!(said, WITHHELD);
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    #[test]
    fn a_panic_inside_the_masks_leaves_the_flag_down() {
        assert!(std::panic::catch_unwind(|| masking(|| panic!("of the masks"))).is_err());
        assert_eq!(through(str::to_uppercase, "next"), "NEXT");
    }

    fn json(line: &str) -> serde_json::Value {
        let written = object(None, line, UNIX_EPOCH);
        assert!(!written.contains(['\n', '\r']), "{written:?}");
        serde_json::from_str(&written).unwrap()
    }

    #[test]
    fn a_line_is_one_object_with_its_unit_and_the_rest() {
        let long = "x".repeat(100_000);
        for (line, unit, message) in [
            ("[vejas] open files", None, "open files"),
            ("[flow:orders] said", Some("flow:orders"), "said"),
            ("[connector:pkg:orders] said", Some("connector:pkg:orders"), "said"),
            ("[detect:my rule] said", Some("detect:my rule"), "said"),
            ("[vejas] flow:pkg:orders: line 2: no: field", Some("flow:pkg:orders"), "line 2: no: field"),
            ("[vejas] connector connector:erp: unknown driver", Some("connector:erp"), "unknown driver"),
            ("[vejas] connector list: empty", None, "connector list: empty"),
            ("[vejas] refused: flow:orders: x", None, "refused: flow:orders: x"),
            ("[vejas] POST /flow:a: x", None, "POST /flow:a: x"),
            ("[vejas-mq] source", None, "[vejas-mq] source"),
            ("[bus] reconnecting", None, "[bus] reconnecting"),
            ("no head", None, "no head"),
            ("[1, 2] and more", None, "[1, 2] and more"),
            (r#"["flow:a"] x"#, None, r#"["flow:a"] x"#),
            ("[", None, "["),
            ("[flow:a]", None, "[flow:a]"),
            ("", None, ""),
            ("quotes \" and \\, line\r\nends, \t \u{0} \u{1b}[0m", None, "quotes \" and \\, line\r\nends, \t \u{0} \u{1b}[0m"),
            ("été 日本 \u{2028} \u{1f600}", None, "été 日本 \u{2028} \u{1f600}"),
            (&long, None, &long),
        ] {
            let read = json(line);
            assert_eq!(read["message"], message, "{line:?}");
            assert_eq!(read.get("unit").and_then(|unit| unit.as_str()), unit, "{line:?}");
        }
    }

    #[test]
    fn an_object_begins_with_the_time_in_milliseconds() {
        let at = UNIX_EPOCH + std::time::Duration::from_micros(951_782_400_007_900);
        assert_eq!(object(None, "[flow:a] b", at), r#"{"time":"2000-02-29T00:00:00.007Z","unit":"flow:a","message":"b"}"#);
        assert_eq!(object(Some("connector:c"), "[flow:a] b", at), r#"{"time":"2000-02-29T00:00:00.007Z","unit":"connector:c","message":"[flow:a] b"}"#);
    }

    #[test]
    fn the_format_is_text_or_json() {
        let of = |value: &str| asks_json(Some(std::ffi::OsStr::new(value)));
        assert_eq!((asks_json(None), of("text"), of("json")), (Ok(false), Ok(false), Ok(true)));
        for wrong in ["", "JSON", "json ", "logfmt"] {
            let why = of(wrong).unwrap_err();
            assert!(why.contains("`text` or `json`"), "{why}");
        }
    }

    /// The door is the process's: a process of its own writes the lines that
    /// [`the_lines_of_a_log_in_json`] reads.
    #[test]
    fn a_process_that_writes_json() {
        static HELD: std::sync::Mutex<()> = std::sync::Mutex::new(());
        fn hides(text: &str) -> String {
            let _held = HELD.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            assert!(!text.contains("breaks the masks"), "the masks broke");
            text.replace("Kr\"41\nz", "<secret>")
        }
        let Some(asked) = std::env::var_os("VEJAS_TEST_SAID_JSON") else { return };
        mask_with(hides);
        as_json();
        report_panics();
        line(format_args!("[flow:a] key Kr\"41\nz"));
        line_of("connector:b", format_args!("key Kr\"41\nz"));
        let orders = std::thread::Builder::new().name("orders".into());
        assert!(orders.spawn(|| panic!("key Kr\"41\nz\nin two lines")).unwrap().join().is_err());
        // the masks panic on a line, then on what a panic said
        assert!(std::thread::spawn(|| line(format_args!("breaks the masks"))).join().is_err());
        assert!(std::thread::spawn(|| panic!("breaks the masks")).join().is_err());
        line(format_args!("[flow:a] goes on"));
        // a thread that holds their lock panics: what it says waits for them
        if asked == "their lock" {
            let holds = || {
                let _held = HELD.lock();
                panic!("with their lock")
            };
            assert!(std::thread::spawn(holds).join().is_err());
        }
    }

    /// Its standard error is a socket of datagrams: each write is read alone.
    #[cfg(unix)]
    #[test]
    fn the_lines_of_a_log_in_json() {
        use std::os::{fd::OwnedFd, unix::net::UnixDatagram};
        let run = |asked: &str, trace: &str| {
            let (writes, stderr) = UnixDatagram::pair().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "said::tests::a_process_that_writes_json"])
                .env("VEJAS_TEST_SAID_JSON", asked)
                .env("RUST_BACKTRACE", trace)
                .env_remove("RUST_LIB_BACKTRACE")
                .stdout(std::process::Stdio::null())
                .stderr(OwnedFd::from(stderr))
                .status()
                .unwrap();
            writes.set_nonblocking(true).unwrap();
            let (mut log, mut buffer) = (Vec::new(), vec![0; 1 << 20]);
            while let Ok(read) = writes.recv(&mut buffer) {
                log.push(String::from_utf8(buffer[..read].to_vec()).unwrap());
            }
            assert!(status.success() && log.iter().all(|line| !line.contains("Kr")), "{log:?}");
            // one write a line, which is the whole object
            let object = |line: &String| serde_json::from_str(line.strip_suffix('\n')?).ok();
            log.iter().map(|line| object(line).unwrap_or_else(|| panic!("{log:?}"))).collect::<Vec<serde_json::Value>>()
        };
        let lines = run("their lock", "0");
        assert_eq!(lines.len(), 8, "{lines:?}");
        let said = |at: usize| (lines[at]["unit"].as_str(), lines[at]["message"].as_str().unwrap());
        assert_eq!(said(0), (Some("flow:a"), "key <secret>"));
        assert_eq!(said(1), (Some("connector:b"), "key <secret>"));
        let (unit, panic) = said(2);
        assert!(unit.is_none() && panic.starts_with("thread 'orders' panicked at ") && panic.contains("said.rs:"), "{panic}");
        assert!(panic.ends_with(": key <secret>\nin two lines"), "{panic}");
        // the place is said: of each panic of the masks, of the one that they
        // panic on, which ends nothing but its thread, and of the one with
        // their lock
        for at in [3, 4, 5, 7] {
            let (unit, message) = said(at);
            let place = message.strip_prefix("a thread panicked at ").unwrap_or_else(|| panic!("{message}"));
            assert!(unit.is_none() && place.contains("said.rs:"), "{message}");
            assert!(place.ends_with(": what it said cannot be masked and is withheld"), "{message}");
        }
        assert_eq!(said(6), (Some("flow:a"), "goes on"));
        // with a trace asked for, it is in the same line
        let traced = run("no lock", "1");
        let panic = traced[2]["message"].as_str().unwrap();
        assert!(panic.lines().count() > 4 && panic.contains("a_process_that_writes_json"), "{panic}");
        assert!(traced.len() == 7 && (3..7).all(|at| traced[at]["message"] == lines[at]["message"]), "{traced:?}");
    }

    #[test]
    fn every_line_of_the_crate_goes_through_the_door() {
        // written in two halves, so that this file is not one that names them
        let doors = [concat!("std::", "eprintln"), concat!("std", "err()")];
        let mut others = Vec::new();
        for entry in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src")).unwrap() {
            let path = entry.unwrap().path();
            let text = std::fs::read_to_string(&path).unwrap();
            if !path.ends_with("said.rs") && doors.iter().any(|door| text.contains(door)) {
                others.push(path);
            }
        }
        assert!(others.is_empty(), "{others:?} write beside said.rs");
    }
}
