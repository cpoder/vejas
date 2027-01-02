//! The command line. With no argument the binary is the runtime, and `main`
//! starts it. With arguments it runs the one command they name and ends, or
//! says what it did not understand. [`TABLE`] is what the commands are: it is
//! what [`parse`] reads, what the usage prints and where a misspelt name finds
//! the closest one.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

use vejas_connector::settings::letters_apart;
use crate::api::now_millis;
use crate::canary::envelope_given;
use crate::detects::check_detect;
use crate::configured::{self, Table};
use crate::units::{clean_root, pkg_of_path, project_of, vejas_root};
use crate::{machines, secrets, vjs, workspace};

/// What the arguments ask for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    VjsCheck(Vec<PathBuf>),
    VplCheck(Vec<PathBuf>),
    VjsRun { flow: PathBuf, input: PathBuf, received: Option<String> },
    VjsTest(PathBuf),
    Model { file: PathBuf, charset: Option<String> },
    Check(PathBuf),
    Cluster(machines::command::Asked),
    SecretPattern,
    Version,
    Help,
}

/// A command of the table.
struct Row {
    /// Its name, and its other writings.
    names: &'static [&'static str],
    /// Its arguments as the usage writes them, which is also what counts them:
    /// `<x>` is one, `<x>...` one or more, `[<x>]` one or none.
    arguments: &'static [&'static str],
    /// What it does, in one line.
    does: &'static str,
    of: Of,
}

/// How a row gives its command.
enum Of {
    /// From as many files as it takes.
    Files(fn(Vec<PathBuf>) -> Command),
    /// From its arguments, options among them, which a table of its own reads.
    Its(fn(&[OsString]) -> Result<Command, String>),
}
use Of::{Files, Its};

const TABLE: &[Row] = &[
    Row {
        names: &["check"],
        arguments: &["[<dir>]"],
        does: "checks a whole workspace, VEJAS_ROOT when no folder is given",
        of: Files(|mut dir| {
            let given = dir.pop().map(|dir| clean_root(&dir.to_string_lossy()));
            Command::Check(given.unwrap_or_else(vejas_root))
        }),
    },
    Row {
        names: &["vjs-check"],
        arguments: &["<file>..."],
        does: "checks each VejasScript file: ok, or the error",
        of: Files(Command::VjsCheck),
    },
    Row {
        names: &["vpl-check"],
        arguments: &["<file>..."],
        does: "checks each detect as its unit loads it: ok, or the refusal",
        of: Files(Command::VplCheck),
    },
    Row {
        names: &["vjs-run"],
        arguments: &["<file>", "<input.json>", "[<instant>]"],
        does: "runs a flow on an input, received at the instant or now, and prints its emits; its invokes are real calls",
        of: Files(|files| Command::VjsRun {
            flow: files[0].clone(),
            input: files[1].clone(),
            received: files.get(2).map(|at| at.to_string_lossy().into_owned()),
        }),
    },
    Row {
        names: &["vjs-test"],
        arguments: &["[<dir>]"],
        does: "runs the golden cases of a folder, tests/vjs when none is given",
        of: Files(|mut dir| Command::VjsTest(dir.pop().unwrap_or_else(|| "tests/vjs".into()))),
    },
    Row {
        names: &["model"],
        arguments: &["[--charset <name>]", "<file>"],
        does: "prints the model of a sample, an XML or a CSV, for read_xml or read_csv",
        of: Its(model_asked),
    },
    Row {
        names: &["cluster"],
        arguments: &["<command>..."],
        does: "prepares a cluster of three machines: `cluster --help` says how",
        of: Its(|given| machines::command::asked(given).map(Command::Cluster)),
    },
    Row {
        names: &["secret-pattern"],
        arguments: &[],
        does: "prints the pattern of the names whose values are masked",
        of: Files(|_| Command::SecretPattern),
    },
    Row { names: &["--version", "-V", "version"], arguments: &[], does: "prints the version", of: Files(|_| Command::Version) },
    Row { names: &["--help", "-h", "help"], arguments: &[], does: "prints this text", of: Files(|_| Command::Help) },
];

/// The arguments of `model`: its file, and the encoding of its bytes when one
/// is said.
fn model_asked(given: &[OsString]) -> Result<Command, String> {
    const COMMAND: &str = "vejas-runtime model [--charset <name>] <file>";
    let missing = || format!("an argument is missing: the command is `{COMMAND}`");
    let (mut file, mut charset) = (None, None);
    let mut given = given.iter();
    while let Some(argument) = given.next() {
        let told = argument.to_string_lossy();
        if argument == "--charset" {
            let name = given.next().ok_or_else(missing)?.to_string_lossy().into_owned();
            if charset.replace(name).is_some() {
                return Err(format!("`--charset` comes twice: the command is `{COMMAND}`"));
            }
        } else if argument.as_encoded_bytes().starts_with(b"-") {
            return Err(format!("`{told}` is no option of `model`: the command is `{COMMAND}`"));
        } else if file.replace(PathBuf::from(argument)).is_some() {
            return Err(format!("`{told}` is one argument too many: the command is `{COMMAND}`"));
        }
    }
    Ok(Command::Model { file: file.ok_or_else(missing)?, charset })
}

/// A command under a name, with its arguments.
fn written(name: &str, arguments: &[&str]) -> String {
    [&[name][..], arguments].concat().join(" ")
}

/// What the arguments after the program's name ask for: nothing when there is
/// none, one command, or else a line on what was not understood.
pub(crate) fn parse(arguments: &[OsString]) -> Result<Option<Command>, String> {
    let Some((name, given)) = arguments.split_first() else { return Ok(None) };
    if let Some(n) = arguments.iter().position(|a| a.is_empty()) {
        return Err(format!("argument {} of vejas-runtime is empty", n + 1));
    }
    let name = name.to_string_lossy();
    let Some(row) = TABLE.iter().find(|row| row.names.contains(&name.as_ref())) else {
        return Err(unknown(&name));
    };
    let of = match row.of {
        Files(of) => of,
        Its(read) => return read(given).map(Some),
    };
    let command = format!("vejas-runtime {}", written(&name, row.arguments));
    let least = row.arguments.iter().filter(|a| !a.starts_with('[')).count();
    let most = if row.arguments.iter().any(|a| a.ends_with("...")) { usize::MAX } else { row.arguments.len() };
    if let Some(option) = given.iter().find(|a| a.as_encoded_bytes().starts_with(b"-")) {
        return Err(format!("`{}` is no option of `{name}`: the command is `{command}`", option.to_string_lossy()));
    }
    if given.len() < least {
        return Err(format!("an argument is missing: the command is `{command}`"));
    }
    if let Some(more) = given.get(most) {
        return Err(format!("`{}` is one argument too many: the command is `{command}`", more.to_string_lossy()));
    }
    Ok(Some(of(given.iter().map(PathBuf::from).collect())))
}

/// The line on a name the table does not have, with the closest it has.
fn unknown(name: &str) -> String {
    let kind = if name.starts_with('-') { "option" } else { "command" };
    let meant = meant(name, TABLE.iter().flat_map(|row| row.names).copied());
    format!("{} is no {kind} of vejas-runtime{meant}", machines::command::quoted(name))
}

/// What ends the line on a name that is not one of `known`: the closest of them
/// within two letters. `-h` and `-V` are that close to every short word: they
/// are not offered.
pub(crate) fn meant<'a>(name: &str, known: impl Iterator<Item = &'a str>) -> String {
    let closest = known
        .filter(|known| known.len() > 2)
        .map(|known| (letters_apart(name, known), known))
        .filter(|(apart, _)| *apart <= 2)
        .min_by_key(|(apart, _)| *apart);
    closest.map(|(_, known)| format!("; did you mean `{known}`?")).unwrap_or_default()
}

/// The usage that follows the line on arguments that were not understood: that
/// of the command that has a table of its own, or the whole.
pub(crate) fn usage_after(arguments: &[OsString]) -> String {
    match arguments.first() {
        Some(name) if name == "cluster" => machines::command::usage(),
        _ => usage(),
    }
}

/// The usage: what no argument does, then each command on a line.
fn usage() -> String {
    let rows: Vec<(String, &str)> =
        TABLE.iter().map(|row| (written(&row.names.join(", "), row.arguments), row.does)).collect();
    let width = rows.iter().map(|(command, _)| command.len()).max().unwrap_or(0);
    let commands: String = rows.iter().map(|(command, does)| format!("  {command:width$}  {does}\n")).collect();
    format!(
        "usage: vejas-runtime [<command>]\n\n\
         With no argument, vejas-runtime starts the runtime. Its settings are environment\n\
         variables, which docs/book/src/reference/env-vars.md lists.\n\n\
         With a command, it runs that command and ends:\n\n{commands}"
    )
}

impl Command {
    /// Run the command. Gives the status the process ends with.
    pub(crate) fn run(self) -> i32 {
        match self {
            Command::VjsCheck(files) => return check(&files, check_script),
            // The embedded engine's own verdict (ADR-0031, point 8): the
            // refusal a running detect unit would give, and its warnings.
            Command::VplCheck(files) => return check(&files, |_, src| check_detect(src)),
            Command::VjsRun { flow, input, received } => return ended(vjs_run(&flow, &input, received.as_deref())),
            Command::VjsTest(dir) => return ended(vjs_test(&dir)),
            Command::Model { file, charset } => return ended(model(&file, charset.as_deref())),
            Command::Check(root) => return workspace::check(&root),
            Command::Cluster(asked) => return asked.run(),
            // The one pattern of credential names, which the panel masks with:
            // the admission lint (ADR-0017) reads it here.
            Command::SecretPattern => println!("{}", secrets::SECRET_KEY_PATTERN),
            Command::Version => println!("vejas-runtime {}", env!("CARGO_PKG_VERSION")),
            Command::Help => print!("{}", usage()),
        }
        0
    }
}

/// The status of a command that ended, or 1 once its error is said.
fn ended(run: Result<i32, String>) -> i32 {
    run.unwrap_or_else(|e| {
        eprintln!("{e}");
        1
    })
}

/// Check each file: its `ok` goes to stdout, its warnings and its error to
/// stderr. For one file they are as the check gives them; for several, each
/// line comes after its file's name.
fn check(files: &[PathBuf], verdict: fn(&Path, &str) -> Result<Vec<String>, String>) -> i32 {
    let said = |file: &Path, text: &str| match files {
        [_] => text.to_string(),
        _ => text.lines().map(|line| format!("{}: {line}", file.display())).collect::<Vec<_>>().join("\n"),
    };
    let mut status = 0;
    for file in files {
        match fs::read_to_string(file).map_err(|e| e.to_string()).and_then(|src| verdict(file, &src)) {
            Ok(warnings) => {
                for warning in &warnings {
                    eprintln!("{}", said(file, warning));
                }
                println!("{}", said(file, "ok"));
            }
            Err(e) => {
                eprintln!("{}", said(file, &e));
                status = 1;
            }
        }
    }
    status
}

/// The verdict on a script, and its warnings: that of every door that writes
/// one (`files::checked`), in the project the script is in.
fn check_script(file: &Path, src: &str) -> Result<Vec<String>, String> {
    workspace::checked_in_each(&project_of(file), file, src)
}

/// The text of a file, or why it cannot be read, with its name.
fn text_of(file: &Path) -> Result<String, String> {
    fs::read_to_string(file).map_err(|e| format!("{} cannot be read: {e}", file.display()))
}

/// The JSON a file holds, or why it gives none, with its name.
fn json_of(file: &Path) -> Result<Value, String> {
    serde_json::from_str(&text_of(file)?).map_err(|e| format!("{} is not JSON: {e}", file.display()))
}

/// Print the model of a sample on the standard output, and what the person has
/// to look at on the standard error.
fn model(file: &Path, charset: Option<&str>) -> Result<i32, String> {
    let bytes = fs::read(file).map_err(|e| format!("{} cannot be read: {e}", file.display()))?;
    let drawn = vjs::sample::model_of(&bytes, charset).map_err(|e| format!("{}: {e}", file.display()))?;
    print!("{}", drawn.model);
    eprint!("{}", drawn.notes);
    Ok(0)
}

/// What `run` does with the values of the project that `flow` is in, as a
/// runtime of this process reads them: `VEJAS_ENVIRONMENT` chooses the file,
/// and a variable wins over it.
fn with_values_of<T>(flow: &Path, run: impl FnOnce() -> T) -> T {
    configured::under(&Arc::new(Table::read(&project_of(flow))), run)
}

/// Run a flow on an input, live but for its emits and its answer, which are
/// printed.
fn vjs_run(flow: &Path, input: &Path, received: Option<&str>) -> Result<i32, String> {
    with_values_of(flow, || vjs_run_here(flow, input, received))
}

fn vjs_run_here(flow: &Path, input: &Path, received: Option<&str>) -> Result<i32, String> {
    let came = match received {
        Some(text) => vjs::instant_of(text).map_err(|why| format!("the instant {text:?}: {why}"))?,
        None => now_millis(),
    };
    let prog = vjs::parse(&text_of(flow)?).map_err(|e| format!("{}: {e}", flow.display()))?;
    let event = json_of(input)?;
    let mut engine = vjs::Engine::live(vejas_root(), pkg_of_path(&project_of(flow), flow));
    engine.arrived(Some(came));
    let ran = vjs::run(&prog, &event, &mut engine);
    // said when the moment was taken, so that the run can be made again
    if received.is_none() && engine.asked_received() {
        eprintln!("received() is {}", vjs::instant_text(came)?);
    }
    let ctx = ran?;
    for (n, (s, p)) in ctx.emits.iter().enumerate() {
        match ctx.options_of(n) {
            Some(options) => println!("emit {s} {p} {}", options.to_kept()),
            None => println!("emit {s} {p}"),
        }
    }
    if let Some(answer) = ctx.shown_answer() {
        println!("{}", answer_line(answer));
    }
    Ok(0)
}

/// An answer as `vjs-run` prints it, written as `respond` is: the status, the
/// body, and `{type, base64}` in that order where the flow gives a type.
fn answer_line(answer: Value) -> String {
    let mut line = format!("respond {} {}", answer["status"], answer["body"]);
    if let Some(kind) = answer.get("type") {
        let base64 = if answer["base64"] == true { r#","base64":true"# } else { "" };
        line += &format!(r#" {{"type":{kind}{base64}}}"#);
    }
    line
}

/// Run the golden cases of a folder, each `*.json` in it.
fn vjs_test(dir: &Path) -> Result<i32, String> {
    let (mut pass, mut fail) = (0, 0);
    for case in cases_of(dir)? {
        let name = case.file_stem().unwrap_or_default().to_string_lossy();
        match run_case(&case) {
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
    Ok(i32::from(fail > 0))
}

/// The cases of a folder, in the order of their names. None is an error.
fn cases_of(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let files: std::io::Result<Vec<PathBuf>> = fs::read_dir(dir).and_then(|all| all.map(|e| Ok(e?.path())).collect());
    let mut cases = files.map_err(|e| format!("{} cannot be read: {e}", dir.display()))?;
    cases.retain(|path| path.extension().is_some_and(|x| x == "json"));
    if cases.is_empty() {
        return Err(format!("no golden case in {}: a case is a .json file", dir.display()));
    }
    cases.sort();
    Ok(cases)
}

/// Whether a golden case holds. It is {"flow": path, "input": {...} |
/// "input_file": path, "envelope": {...} (optional: what a flow that reads
/// `envelope` is given), "received": instant (what `received()` gives: a
/// case whose flow reads it says it), "expect_emits": [{"subject": s, "payload": {...},
/// "options": {...}}], "expect_respond": {"status": n, "body": ..., "type": t,
/// "base64": true}} or {"expect_error": "substring"}. An emit that sets no
/// option lists none. "expect_respond" is compared when the case has it, whole,
/// `null` for a flow that answers nothing; a case that has it and no
/// "expect_emits" expects no emit.
pub(crate) fn run_case(case: &Path) -> Result<(), String> {
    let case = json_of(case)?;
    let flow = case["flow"].as_str().ok_or("the case names no \"flow\"")?;
    let input = match case["input_file"].as_str() {
        Some(file) => json_of(Path::new(file)).map_err(|e| format!("its \"input_file\": {e}"))?,
        None => case["input"].clone(),
    };
    let received = match case.get("received") {
        Some(at) => {
            let text = at.as_str().ok_or("its \"received\" is no text")?;
            Some(vjs::instant_of(text).map_err(|why| format!("its \"received\": {why}"))?)
        }
        None => None,
    };
    // a run that asked for it, which the case did not say
    let mut unsaid = false;
    let mut run = || fs::read_to_string(flow).map_err(|e| e.to_string()).and_then(|src| vjs::parse(&src)).and_then(|prog| {
        let mut engine = vjs::Engine::shadow(vejas_root(), pkg_of_path(&project_of(Path::new(flow)), Path::new(flow)));
        engine.arrived(received);
        let given = envelope_given(&prog, case.get("envelope"), true);
        let ran = vjs::run_with(&prog, &input, given, &mut engine).map(|ctx| {
            (Value::Array(ctx.shown_emits()), ctx.shown_answer().unwrap_or(Value::Null))
        });
        unsaid = received.is_none() && engine.asked_received();
        ran
    });
    let run = with_values_of(Path::new(flow), &mut run);
    if unsaid {
        return Err("the flow reads `received()`: say when its message arrived, \"received\": \"2027-01-01T00:39:12.123Z\"".into());
    }
    let answer = case.get("expect_respond");
    let none = Value::Array(Vec::new());
    let emits = match case.get("expect_emits") {
        None if answer.is_some() => &none,
        _ => &case["expect_emits"],
    };
    match (run, case["expect_error"].as_str()) {
        (Err(e), Some(want)) if e.contains(want) => Ok(()),
        (Err(e), Some(want)) => Err(format!("error mismatch: got {e:?}, want substring {want:?}")),
        (Err(e), None) => Err(format!("unexpected error: {e}")),
        (Ok(_), Some(want)) => Err(format!("expected error {want:?}, flow succeeded")),
        (Ok((got, _)), None) if got != *emits => Err(format!("emits mismatch\n     got:  {got}\n     want: {emits}")),
        (Ok((_, got)), None) => match answer {
            Some(want) if got != *want => Err(format!("answer mismatch\n     got:  {got}\n     want: {want}")),
            _ => Ok(()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `run_case` says of a case of a flow, with `expected` its fields.
    fn held(flow: &str, expected: Value) -> Result<(), String> {
        static CASES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = CASES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("vejas-case-{}-{n}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("flow.vjs"), flow).unwrap();
        let mut case = serde_json::json!({"flow": dir.join("flow.vjs").to_str().unwrap(), "input": {}});
        case.as_object_mut().unwrap().extend(expected.as_object().unwrap().clone());
        fs::write(dir.join("case.json"), case.to_string()).unwrap();
        let held = run_case(&dir.join("case.json"));
        fs::remove_dir_all(&dir).unwrap();
        held
    }

    #[test]
    fn a_golden_case_compares_the_answer_whole_when_it_has_one() {
        use serde_json::json;
        let flow = "api \"GET /x\"\nrespond 201, \"a;b\", {type: \"text/csv\"}\n";
        let answer = json!({"status": 201, "body": "a;b", "type": "text/csv; charset=utf-8"});
        assert_eq!(held(flow, json!({"expect_respond": answer})), Ok(()));
        assert_eq!(held(flow, json!({"expect_respond": answer, "expect_emits": []})), Ok(()));
        for (field, other) in [("status", json!(200)), ("body", json!("a")), ("type", json!("text/plain"))] {
            let mut want = answer.clone();
            want[field] = other;
            let mismatch = format!("answer mismatch\n     got:  {answer}\n     want: {want}");
            assert_eq!(held(flow, json!({"expect_respond": want})), Err(mismatch));
        }
        // compared whole: a case that leaves the type out does not hold
        assert!(held(flow, json!({"expect_respond": {"status": 201, "body": "a;b"}})).is_err());
        // `null` is a flow that answers nothing
        assert!(held(flow, json!({"expect_respond": null})).is_err());
        let quiet = "emit \"vx.a\", {}\n";
        let emits = json!([{"subject": "vx.a", "payload": {}}]);
        assert_eq!(held(quiet, json!({"expect_respond": null, "expect_emits": emits})), Ok(()));
        assert!(held(quiet, json!({"expect_respond": answer, "expect_emits": emits})).is_err());
        // an answer and no `expect_emits`: no emit is expected
        assert_eq!(
            held(quiet, json!({"expect_respond": null})),
            Err(format!("emits mismatch\n     got:  {emits}\n     want: []"))
        );
        // a case without it passes as before
        assert_eq!(held(flow, json!({"expect_emits": []})), Ok(()));
        // a run that fails shows no answer
        let fails = "respond 200, {}\nx = 1 / 0\n";
        assert_eq!(held(fails, json!({"expect_error": "cannot divide", "expect_respond": answer})), Ok(()));
    }

    #[test]
    fn an_answer_is_printed_as_respond_is_written() {
        use serde_json::json;
        assert_eq!(answer_line(json!({"status": 200, "body": {"id": 1}})), r#"respond 200 {"id":1}"#);
        assert_eq!(answer_line(json!({"status": 204, "body": null})), "respond 204 null");
        assert_eq!(
            answer_line(json!({"status": 200, "body": "id\r\n", "type": "text/csv; charset=utf-8"})),
            r#"respond 200 "id\r\n" {"type":"text/csv; charset=utf-8"}"#
        );
        assert_eq!(
            answer_line(json!({"status": 200, "body": "AAH/", "type": "application/pdf", "base64": true})),
            r#"respond 200 "AAH/" {"type":"application/pdf","base64":true}"#
        );
    }

    fn asked(arguments: &[&str]) -> Result<Option<Command>, String> {
        parse(&arguments.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn no_argument_is_the_runtime_and_nothing_else_is() {
        assert_eq!(asked(&[]), Ok(None));
        for writing in ["", " ", "-", "--", "serve", "start", "--port", "VJS-CHECK", "vjs-check a", "secret-pattern\n"] {
            assert!(asked(&[writing]).is_err(), "{writing:?}");
        }
    }

    #[test]
    fn each_writing_of_the_table_gives_its_command() {
        let files = |names: &[&str]| names.iter().map(PathBuf::from).collect::<Vec<_>>();
        for (writing, command) in [
            (&["vjs-check", "a"][..], Command::VjsCheck(files(&["a"]))),
            (&["vjs-check", "b", "a", "b"], Command::VjsCheck(files(&["b", "a", "b"]))),
            (&["vpl-check", "a"], Command::VplCheck(files(&["a"]))),
            (&["vpl-check", "a", "b"], Command::VplCheck(files(&["a", "b"]))),
            (&["vjs-run", "a", "b"], Command::VjsRun { flow: "a".into(), input: "b".into(), received: None }),
            (&["vjs-run", "a", "b", "c"], Command::VjsRun { flow: "a".into(), input: "b".into(), received: Some("c".into()) }),
            (&["vjs-test", "a"], Command::VjsTest("a".into())),
            (&["vjs-test"], Command::VjsTest("tests/vjs".into())),
            (&["model", "a"], Command::Model { file: "a".into(), charset: None }),
            (&["model", "--charset", "c", "a"], Command::Model { file: "a".into(), charset: Some("c".into()) }),
            (&["model", "a", "--charset", "c"], Command::Model { file: "a".into(), charset: Some("c".into()) }),
            (&["secret-pattern"], Command::SecretPattern),
            (&["--version"], Command::Version),
            (&["-V"], Command::Version),
            (&["version"], Command::Version),
            (&["--help"], Command::Help),
            (&["-h"], Command::Help),
            (&["help"], Command::Help),
        ] {
            assert_eq!(asked(writing), Ok(Some(command)), "{writing:?}");
        }
    }

    #[test]
    fn a_command_with_an_argument_missing_or_one_too_many_is_refused() {
        for (writing, line) in [
            (&["vjs-check"][..], "an argument is missing: the command is `vejas-runtime vjs-check <file>...`"),
            (&["vpl-check"], "an argument is missing: the command is `vejas-runtime vpl-check <file>...`"),
            (&["vjs-run"], "an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`"),
            (&["vjs-run", "a"], "an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`"),
            (&["vjs-run", "a", "b", "c", "d"], "`d` is one argument too many: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`"),
            (&["vjs-test", "a", "b"], "`b` is one argument too many: the command is `vejas-runtime vjs-test [<dir>]`"),
        ] {
            assert_eq!(asked(writing), Err(line.to_string()), "{writing:?}");
        }
        for name in ["secret-pattern", "--version", "-V", "version", "--help", "-h", "help"] {
            let line = format!("`vjs-test` is one argument too many: the command is `vejas-runtime {name}`");
            assert_eq!(asked(&[name, "vjs-test"]), Err(line));
        }
    }

    #[test]
    fn an_option_no_command_has_is_refused() {
        assert_eq!(asked(&["--port", "8686"]), Err("`--port` is no option of vejas-runtime".into()));
        let line = "`--help` is no option of `vjs-test`: the command is `vejas-runtime vjs-test [<dir>]`";
        assert_eq!(asked(&["vjs-test", "--help"]), Err(line.into()));
        assert!(asked(&["vjs-check", "a", "-q"]).is_err());
        assert_eq!(asked(&["vjs-check", "./-q"]), Ok(Some(Command::VjsCheck(vec!["./-q".into()]))));
    }

    #[test]
    fn model_takes_one_file_and_one_charset() {
        let command = "the command is `vejas-runtime model [--charset <name>] <file>`";
        for (writing, why) in [
            (&["model"][..], "an argument is missing"),
            (&["model", "--charset"], "an argument is missing"),
            (&["model", "--charset", "utf-8"], "an argument is missing"),
            (&["model", "a", "b"], "`b` is one argument too many"),
            (&["model", "-q", "a"], "`-q` is no option of `model`"),
            (&["model", "--charset", "a", "--charset", "b", "f"], "`--charset` comes twice"),
        ] {
            assert_eq!(asked(writing), Err(format!("{why}: {command}")), "{writing:?}");
        }
    }

    #[test]
    fn a_misspelt_name_is_told_the_closest_within_two_letters() {
        for (writing, closest) in [
            ("vjs-tset", "vjs-test"),
            ("vjs-tests", "vjs-test"),
            ("vps-check", "vjs-check"),
            ("vpl-chek", "vpl-check"),
            ("vjsrun", "vjs-run"),
            ("secret_pattern", "secret-pattern"),
            ("hlep", "help"),
        ] {
            let line = format!("`{writing}` is no command of vejas-runtime; did you mean `{closest}`?");
            assert_eq!(asked(&[writing, "tests/vjs"]), Err(line));
        }
        for (writing, closest) in [("--verison", "--version"), ("-help", "--help")] {
            let line = format!("`{writing}` is no option of vejas-runtime; did you mean `{closest}`?");
            assert_eq!(asked(&[writing]), Err(line));
        }
        // three letters away, or close to a name of two letters alone
        for writing in ["vjs", "vjs-t", "h", "serve"] {
            assert_eq!(asked(&[writing]), Err(format!("`{writing}` is no command of vejas-runtime")));
        }
        assert_eq!(asked(&["-x"]), Err("`-x` is no option of vejas-runtime".into()));
        assert_eq!(["", "vjs-test", "vjs-tset", "jvs-test!"].map(|word| letters_apart(word, "vjs-test")), [8, 0, 1, 2]);
    }

    #[test]
    fn an_empty_argument_is_refused_wherever_it_stands() {
        assert_eq!(asked(&[""]), Err("argument 1 of vejas-runtime is empty".into()));
        assert_eq!(asked(&["", "vjs-test"]), Err("argument 1 of vejas-runtime is empty".into()));
        assert_eq!(asked(&["vjs-test", ""]), Err("argument 2 of vejas-runtime is empty".into()));
        assert_eq!(asked(&["vjs-check", "a", ""]), Err("argument 3 of vejas-runtime is empty".into()));
    }

    #[cfg(unix)]
    #[test]
    fn a_name_that_is_no_utf8_is_a_file_as_any_other() {
        use std::os::unix::ffi::OsStringExt;
        let name = OsString::from_vec(b"\xff.vjs".to_vec());
        let checked = parse(&["vjs-check".into(), name.clone()]);
        assert_eq!(checked, Ok(Some(Command::VjsCheck(vec![name.clone().into()]))));
        assert_eq!(parse(&[name]), Err(format!("`{}` is no command of vejas-runtime", String::from_utf8_lossy(b"\xff.vjs"))));
    }

    #[test]
    fn the_usage_has_a_line_for_each_command_and_says_what_no_argument_does() {
        let usage = usage();
        for row in TABLE {
            let of_it = |line: &&str| row.names.iter().all(|name| line.contains(name)) && line.ends_with(row.does);
            assert_eq!(usage.lines().filter(of_it).count(), 1, "{:?} in:\n{usage}", row.names);
        }
        assert!(usage.contains("With no argument, vejas-runtime starts the runtime."), "{usage}");
        let settings = usage.split_whitespace().find(|word| word.ends_with(".md")).unwrap();
        assert!(Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(settings).exists(), "{settings}");
    }

    /// The book's page lists the commands of the table, in the usage's words,
    /// before its first section.
    #[test]
    fn the_book_lists_the_commands_of_the_table() {
        let book = include_str!("../../docs/book/src/reference/command-line.md").split("\n## ").next().unwrap();
        let listed: Vec<String> =
            book.lines().filter_map(|l| Some(l.strip_prefix("| `")?.split(" | ").next()?.replace('`', ""))).collect();
        let commands: Vec<String> = TABLE.iter().map(|row| written(&row.names.join(", "), row.arguments)).collect();
        assert_eq!(listed, commands, "docs/book/src/reference/command-line.md");
    }
}
