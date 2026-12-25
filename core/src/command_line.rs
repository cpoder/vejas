//! The command line. With no argument the binary is the runtime, and `main`
//! starts it. With arguments it runs the one command they name and ends, or
//! says what it did not understand. [`TABLE`] is what the commands are: it is
//! what [`parse`] reads, what the usage prints and where a misspelt name finds
//! the closest one.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::canary::envelope_given;
use crate::detects::check_detect;
use crate::flows::refuse_what_no_sink_carries;
use crate::units::{pkg_of_path, project_of, vejas_root};
use crate::{secrets, vjs};

/// What the arguments ask for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    VjsCheck(Vec<PathBuf>),
    VplCheck(Vec<PathBuf>),
    VjsRun { flow: PathBuf, input: PathBuf },
    VjsTest(PathBuf),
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
    /// The command, given as many arguments as it takes.
    of: fn(Vec<PathBuf>) -> Command,
}

const TABLE: &[Row] = &[
    Row {
        names: &["vjs-check"],
        arguments: &["<file>..."],
        does: "checks each VejasScript file: ok, or the error",
        of: Command::VjsCheck,
    },
    Row {
        names: &["vpl-check"],
        arguments: &["<file>..."],
        does: "checks each detect as its unit loads it: ok, or the refusal",
        of: Command::VplCheck,
    },
    Row {
        names: &["vjs-run"],
        arguments: &["<file>", "<input.json>"],
        does: "runs a flow on an input and prints its emits; its invokes are real calls",
        of: |files| Command::VjsRun { flow: files[0].clone(), input: files[1].clone() },
    },
    Row {
        names: &["vjs-test"],
        arguments: &["[<dir>]"],
        does: "runs the golden cases of a folder, tests/vjs when none is given",
        of: |mut dir| Command::VjsTest(dir.pop().unwrap_or_else(|| "tests/vjs".into())),
    },
    Row {
        names: &["secret-pattern"],
        arguments: &[],
        does: "prints the pattern of the names whose values are masked",
        of: |_| Command::SecretPattern,
    },
    Row { names: &["--version", "-V", "version"], arguments: &[], does: "prints the version", of: |_| Command::Version },
    Row { names: &["--help", "-h", "help"], arguments: &[], does: "prints this text", of: |_| Command::Help },
];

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
    Ok(Some((row.of)(given.iter().map(PathBuf::from).collect())))
}

/// The line on a name the table does not have, with the closest it has within
/// two letters. `-h` and `-V` are that close to every short word: they are not
/// offered.
fn unknown(name: &str) -> String {
    let kind = if name.starts_with('-') { "option" } else { "command" };
    let closest = TABLE
        .iter()
        .flat_map(|row| row.names)
        .filter(|known| known.len() > 2)
        .map(|known| (letters_apart(name, known), known))
        .filter(|(apart, _)| *apart <= 2)
        .min_by_key(|(apart, _)| *apart);
    let meant = closest.map(|(_, known)| format!("; did you mean `{known}`?")).unwrap_or_default();
    format!("`{name}` is no {kind} of vejas-runtime{meant}")
}

/// How many letters to add, take out or change to go from one word to the other.
fn letters_apart(from: &str, to: &str) -> usize {
    let to: Vec<char> = to.chars().collect();
    // the distances from what was read of `from` to each beginning of `to`
    let mut row: Vec<usize> = (0..=to.len()).collect();
    for (i, letter) in from.chars().enumerate() {
        let mut diagonal = std::mem::replace(&mut row[0], i + 1);
        for (j, other) in to.iter().enumerate() {
            let changed = diagonal + usize::from(letter != *other);
            diagonal = row[j + 1];
            row[j + 1] = changed.min(diagonal + 1).min(row[j] + 1);
        }
    }
    row[to.len()]
}

/// The usage: what no argument does, then each command on a line.
pub(crate) fn usage() -> String {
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
            Command::VjsRun { flow, input } => return ended(vjs_run(&flow, &input)),
            Command::VjsTest(dir) => return ended(vjs_test(&dir)),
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

/// The verdict on a script, and its warnings.
fn check_script(file: &Path, src: &str) -> Result<Vec<String>, String> {
    let prog = vjs::parse(src)?;
    let project = project_of(file);
    let pkg = pkg_of_path(&project, file);
    // the arguments of its invokes, against the services of its project
    let mut engine = vjs::Engine::shadow(project.clone(), pkg.clone());
    let problems = engine.check_invokes(&prog);
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    // what its emits set, against the sinks of its project (ADR-0043)
    refuse_what_no_sink_carries(&prog, &project, &pkg)?;
    let kept = engine.kept_constants(&prog);
    Ok([prog.warnings, kept].concat())
}

/// The text of a file, or why it cannot be read, with its name.
fn text_of(file: &Path) -> Result<String, String> {
    fs::read_to_string(file).map_err(|e| format!("{} cannot be read: {e}", file.display()))
}

/// The JSON a file holds, or why it gives none, with its name.
fn json_of(file: &Path) -> Result<Value, String> {
    serde_json::from_str(&text_of(file)?).map_err(|e| format!("{} is not JSON: {e}", file.display()))
}

/// Run a flow on an input, live but for its emits, which are printed.
fn vjs_run(flow: &Path, input: &Path) -> Result<i32, String> {
    let prog = vjs::parse(&text_of(flow)?).map_err(|e| format!("{}: {e}", flow.display()))?;
    let event = json_of(input)?;
    let ctx = vjs::run(&prog, &event, &mut vjs::Engine::live(vejas_root(), pkg_of_path(&project_of(flow), flow)))?;
    for (n, (s, p)) in ctx.emits.iter().enumerate() {
        match ctx.options_of(n) {
            Some(options) => println!("emit {s} {p} {}", options.to_kept()),
            None => println!("emit {s} {p}"),
        }
    }
    Ok(0)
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
/// `envelope` is given), "expect_emits": [{"subject": s, "payload": {...},
/// "options": {...}}]} or {"expect_error": "substring"}. An emit that sets no
/// option lists none.
fn run_case(case: &Path) -> Result<(), String> {
    let case = json_of(case)?;
    let flow = case["flow"].as_str().ok_or("the case names no \"flow\"")?;
    let input = match case["input_file"].as_str() {
        Some(file) => json_of(Path::new(file)).map_err(|e| format!("its \"input_file\": {e}"))?,
        None => case["input"].clone(),
    };
    let run = fs::read_to_string(flow).map_err(|e| e.to_string()).and_then(|src| vjs::parse(&src)).and_then(|prog| {
        let mut engine = vjs::Engine::shadow(vejas_root(), pkg_of_path(&project_of(Path::new(flow)), Path::new(flow)));
        let given = envelope_given(&prog, case.get("envelope"), true);
        vjs::run_with(&prog, &input, given, &mut engine).map(|ctx| Value::Array(ctx.shown_emits()))
    });
    match (run, case["expect_error"].as_str()) {
        (Err(e), Some(want)) if e.contains(want) => Ok(()),
        (Err(e), Some(want)) => Err(format!("error mismatch: got {e:?}, want substring {want:?}")),
        (Err(e), None) => Err(format!("unexpected error: {e}")),
        (Ok(_), Some(want)) => Err(format!("expected error {want:?}, flow succeeded")),
        (Ok(got), None) if got == case["expect_emits"] => Ok(()),
        (Ok(got), None) => {
            Err(format!("emits mismatch\n     got:  {got}\n     want: {}", case["expect_emits"]))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            (&["vjs-run", "a", "b"], Command::VjsRun { flow: "a".into(), input: "b".into() }),
            (&["vjs-test", "a"], Command::VjsTest("a".into())),
            (&["vjs-test"], Command::VjsTest("tests/vjs".into())),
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
            (&["vjs-run"], "an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json>`"),
            (&["vjs-run", "a"], "an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json>`"),
            (&["vjs-run", "a", "b", "c", "d"], "`c` is one argument too many: the command is `vejas-runtime vjs-run <file> <input.json>`"),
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
        assert_eq!(["", "vjs-test", "vjs-tset", "jvs-test!"].map(|word| letters_apart(word, "vjs-test")), [8, 0, 2, 3]);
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

    /// The book's page lists the commands of the table, in the usage's words.
    #[test]
    fn the_book_lists_the_commands_of_the_table() {
        let book = include_str!("../../docs/book/src/reference/command-line.md");
        let listed: Vec<String> =
            book.lines().filter_map(|l| Some(l.strip_prefix("| `")?.split(" | ").next()?.replace('`', ""))).collect();
        let commands: Vec<String> = TABLE.iter().map(|row| written(&row.names.join(", "), row.arguments)).collect();
        assert_eq!(listed, commands, "docs/book/src/reference/command-line.md");
    }
}
