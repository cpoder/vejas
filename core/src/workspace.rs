//! `vejas-runtime check [<dir>]`: a whole workspace read as the runtime would
//! load it, with no bus and no secret.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::access::api_clients_of_the_file;
use crate::api::{routes_of, ApiRoute};
use crate::connectors::driver_for;
use crate::files::{checked, checked_script, relative_to};
use crate::mcp::tools_in;
use crate::provision::unknown_driver;
use crate::tool_reach::{reach, Reach};
use crate::topology::vjs_files;
use crate::units::{is_aside, packages_not_running, scan_all, scan_packages, serving_files, unloaded};
use crate::configured::{self, Table};
use crate::{versions, vjs};

/// What reading a workspace found.
#[derive(Debug)]
struct Report {
    read: usize,
    refused: usize,
    /// `<file>:<line>: <reason>`, by file.
    problems: Vec<String>,
    warnings: Vec<String>,
    /// The `api` routes, `VERB /path`.
    declared: Vec<String>,
    /// `tool <name>: reads`, or `acts:` and why (ADR-0045).
    tools: Vec<String>,
}

/// Run the command: the problems and the count on stdout, the warnings on
/// stderr. 0 with nothing refused, 1 with something, 2 for a folder that
/// cannot be read.
pub(crate) fn check(root: &Path) -> i32 {
    let mut report = match read(root) {
        Ok(report) => report,
        Err(why) => {
            eprintln!("{why}");
            return 2;
        }
    };
    for warning in &report.warnings {
        eprintln!("{warning}");
    }
    // the routes of the API's clients that no flow declares (ADR-0049)
    match api_clients_of_the_file() {
        Some(Ok(clients)) => clients.undeclared(&report.declared).iter().for_each(|line| eprintln!("{line}")),
        // refused, as the start would refuse it
        Some(Err(why)) => {
            report.refused += 1;
            report.problems.push(why);
        }
        None => {}
    }
    for line in report.problems.iter().chain(&report.tools) {
        println!("{}", vejas_connector::said::masked(line));
    }
    println!("{} files read, {} refused", report.read, report.refused);
    i32::from(report.refused > 0)
}

fn read(root: &Path) -> Result<Report, String> {
    let files = files_of(root)?;
    let environments = environments(root)?;
    let found: Vec<Found> =
        environments.tables.iter().map(|table| configured::under(table, || read_under(root, &files))).collect();

    let mut refused: BTreeMap<PathBuf, Vec<String>> = BTreeMap::new();
    for (file, why) in &environments.refused {
        let (place, why) = placed(root, file, why);
        refused.entry(file.clone()).or_default().push(format!("{place}: {why}"));
    }
    let all = |each: fn(&Found) -> Vec<(PathBuf, String)>| {
        environments.told(found.iter().map(each).collect())
    };
    let disabled: Vec<&PathBuf> = found.iter().flat_map(|found| &found.disabled).collect();
    for ((file, why), said_in) in all(|found| found.refused.clone()) {
        let off = disabled.iter().any(|dir| file.starts_with(dir));
        let mark = if off { " (its package is disabled)" } else { "" };
        let (place, why) = placed(root, &file, &why);
        refused.entry(file).or_default().push(format!("{place}: {said_in}{why}{mark}"));
    }
    let mut warnings: Vec<String> = all(|found| found.warnings.clone())
        .into_iter()
        .map(|((file, warning), said_in)| {
            let (place, warning) = placed(root, &file, &warning);
            format!("{place}: {said_in}{warning}")
        })
        .collect();
    warnings.extend(environments.unread(&files));
    // one line each, the same in every environment or not
    let lines = |each: fn(&Found) -> Vec<String>| {
        let mut out: Vec<String> = Vec::new();
        for line in found.iter().flat_map(each) {
            if !out.contains(&line) {
                out.push(line);
            }
        }
        out
    };
    Ok(Report {
        read: files.len() + environments.files,
        refused: refused.len(),
        problems: refused.into_values().flatten().collect(),
        warnings,
        declared: lines(|found| found.declared.clone()),
        tools: lines(|found| found.tools.clone()),
    })
}

/// What a project gives read under one environment.
struct Found {
    refused: Vec<(PathBuf, String)>,
    warnings: Vec<(PathBuf, String)>,
    declared: Vec<String>,
    tools: Vec<String>,
    /// The folders of the packages that are switched off.
    disabled: Vec<PathBuf>,
}

/// `files` read with the table that stands on this thread.
fn read_under(root: &Path, files: &BTreeSet<PathBuf>) -> Found {
    let mut refused = Vec::new();
    let mut warnings = Vec::new();
    let mut refuse = |file: &Path, why: String| refused.push((file.to_path_buf(), why));
    for file in files {
        let src = match fs::read_to_string(file) {
            Ok(src) => src,
            Err(e) => {
                refuse(file, format!("cannot be read: {e}"));
                continue;
            }
        };
        let script = file.extension().is_some_and(|ext| ext == "vjs");
        match checked(root, file, &src) {
            Ok(said) => warnings.extend(said.into_iter().map(|warning| (file.clone(), warning))),
            // one line a problem: a script's come one a line, another's say
            // one over several
            Err(why) if script => why.lines().for_each(|why| refuse(file, why.to_string())),
            Err(why) => refuse(file, why.lines().map(str::trim).collect::<Vec<_>>().join(" ")),
        }
        let Some(prog) = script.then(|| vjs::parse(&src).ok()).flatten() else { continue };
        // what a connector's unit says as it starts, of a driver it has not
        if file.parent().is_some_and(|dir| dir.ends_with("connectors")) {
            match prog.driver.as_deref() {
                None => refuse(file, "no `driver` declaration".into()),
                Some(driver) if driver_for(driver).is_none() => refuse(file, unknown_driver(driver)),
                Some(_) => {}
            }
        }
        let mut engine = vjs::Engine::shadow(root.to_path_buf(), crate::units::pkg_of_path(root, file));
        engine.unanswered_invokes(&prog).into_iter().for_each(|why| refuse(file, why));
    }
    // the units that are not loaded, and the routes that another file keeps
    let units = scan_all(root);
    let not_running = packages_not_running(root);
    for (name, why) in unloaded(&units, &not_running) {
        units.iter().filter(|unit| unit.name == name).for_each(|unit| refuse(&unit.path, why.clone()));
    }
    let (served, routes) = routes_of(&serving_files(root), versions::on_file);
    routes.into_iter().for_each(|(file, why)| refuse(&file, why));

    let disabled = not_running.into_iter().filter(|(_, state)| *state == Ok(false)).map(|(dir, _)| dir).collect();
    let declared = served.iter().map(ApiRoute::declared).collect();
    Found { refused, warnings, declared, tools: tool_lines(root), disabled }
}

/// The environments of a project, as `check` reads it: each file of
/// `environments/`, with nothing of this process. A project that has none is
/// read once, with no value.
struct Environments {
    tables: Vec<Arc<Table>>,
    /// The files that cannot be read as meant, each with why.
    refused: Vec<(PathBuf, String)>,
    /// How many files `environments/` holds.
    files: usize,
}

fn environments(root: &Path) -> Result<Environments, String> {
    let mut there = listed(&root.join(configured::FOLDER))?;
    there.retain(|path| path.extension().is_some_and(|ext| ext == "json"));
    there.sort();
    let (mut tables, mut refused) = (Vec::new(), Vec::new());
    for path in &there {
        let name = path.file_stem().and_then(|name| name.to_str()).filter(|name| configured::is_name(name));
        let Some(name) = name else {
            let why = "the name of an environment is letters, digits, `_` and `-`";
            refused.push((path.clone(), why.to_string()));
            continue;
        };
        let table = Table::of(root, Some(name), BTreeMap::new());
        match table.unreadable() {
            Some(why) => {
                let file = format!("{}: ", configured::file_of(name));
                refused.push((path.clone(), why.strip_prefix(&file).unwrap_or(&why).to_string()));
            }
            None => tables.push(table),
        }
    }
    // with one environment alone, its file says which it is
    if tables.len() > 1 {
        tables = tables.into_iter().map(Table::briefly).collect();
    }
    if there.is_empty() {
        tables.push(Table::of(root, None, BTreeMap::new()));
    }
    Ok(Environments { tables: tables.into_iter().map(Arc::new).collect(), refused, files: there.len() })
}

impl Environments {
    /// Each finding once, in the order it was found, with the words that name
    /// the environments that give it, none when all do.
    fn told<T: Clone + PartialEq>(&self, each: Vec<Vec<T>>) -> Vec<(T, String)> {
        let mut told: Vec<(T, Vec<usize>)> = Vec::new();
        for (n, found) in each.into_iter().enumerate() {
            for finding in found {
                match told.iter_mut().find(|(told, _)| *told == finding) {
                    Some((_, by)) if by.last() == Some(&n) => {}
                    Some((_, by)) => by.push(n),
                    None => told.push((finding, vec![n])),
                }
            }
        }
        let said_in = |by: Vec<usize>| {
            if by.len() == self.tables.len() {
                return String::new();
            }
            let files: Vec<String> = by.iter().map(|&n| configured::file_of(self.tables[n].name())).collect();
            format!("in {}: ", configured::listed(&files))
        };
        told.into_iter().map(|(finding, by)| (finding, said_in(by))).collect()
    }

    /// A warning for each value that no script of the project reads: a name
    /// that points at a document reads all that is in it.
    fn unread(&self, files: &BTreeSet<PathBuf>) -> Vec<String> {
        let mut warnings = Vec::new();
        if self.files == 0 {
            return warnings;
        }
        let scripts = files.iter().filter(|file| file.extension().is_some_and(|ext| ext == "vjs"));
        let read: BTreeSet<String> = scripts
            .filter_map(|file| fs::read_to_string(file).ok())
            .flat_map(|src| configured::names_read(&src))
            .collect();
        for table in &self.tables {
            let unread = |name: &String| {
                let below = |read: &String| name.strip_prefix(read.as_str()).is_some_and(|rest| rest.starts_with('/'));
                !read.iter().any(|read| read == name || below(read))
            };
            let file = configured::file_of(table.name());
            let unread = table.given_names().into_iter().filter(unread);
            warnings.extend(unread.map(|name| format!("{file}: nothing reads {name}")));
        }
        warnings
    }
}

/// [`checked`] of one script, as `check` reads it: under each environment of
/// its project, each problem and warning once.
pub(crate) fn checked_in_each(root: &Path, path: &Path, src: &str) -> Result<Vec<String>, String> {
    let environments = environments(root)?;
    let found = environments.tables.iter().map(|table| configured::under(table, || checked_script(root, path, src)));
    let (mut warnings, mut problems) = (Vec::new(), Vec::new());
    for found in found {
        let (warned, why) = match found {
            Ok(warned) => (warned, String::new()),
            Err(why) => (Vec::new(), why),
        };
        warnings.push(warned);
        problems.push(why.lines().map(String::from).collect::<Vec<_>>());
    }
    let lines = |each| environments.told(each).into_iter().map(|(line, said_in)| format!("{said_in}{line}"));
    let refused = environments.refused.iter().map(|(file, why)| format!("{}: {why}", relative_to(root, file)));
    let problems: Vec<String> = refused.chain(lines(problems)).collect();
    match problems.is_empty() {
        true => Ok(lines(warnings).collect()),
        false => Err(problems.join("\n")),
    }
}

/// One line for each tool: whether it only reads (ADR-0045).
pub(crate) fn tool_lines(root: &Path) -> Vec<String> {
    let lines = tools_in(root, versions::on_file).0.into_iter().filter_map(|(name, file, _)| {
        let path = Path::new(&file);
        let tool = versions::on_file(path).ok()?;
        Some(match reach(root, path, &tool.src).1 {
            Reach::Reads => format!("tool {name}: reads"),
            Reach::Acts(why) => format!("tool {name}: acts: {why}"),
        })
    });
    lines.collect()
}

/// Where a problem is, `<file>:<line>` with the file from the root or `<file>`
/// alone when the reason has no line, and the reason without it.
fn placed(root: &Path, file: &Path, why: &str) -> (String, String) {
    let file = relative_to(root, file);
    let numbered = |text: &str, ends: char| {
        let (n, rest) = text.split_once(ends)?;
        n.parse::<u32>().ok().map(|n| (n, rest.trim_start().to_string()))
    };
    if let Some((line, why)) = why.strip_prefix("line ").and_then(|rest| numbered(rest, ':')) {
        return (format!("{file}:{line}"), why);
    }
    // the engine of the detects: `3:1: error[..] ..`, or `.. Line 3, column 19: ..`
    if let Some((line, rest)) = numbered(why, ':') {
        if let Some((_, why)) = numbered(&rest, ':') {
            return (format!("{file}:{line}"), why);
        }
    }
    let named = why.split_once("Line ").and_then(|(_, rest)| numbered(rest, ','));
    // and serde_json: `.. at line 2 column 0`
    let json = why.strip_prefix("invalid JSON: ").and_then(|why| numbered(why.rsplit_once(" at line ")?.1, ' '));
    match named.or(json) {
        Some((line, _)) => (format!("{file}:{line}"), why.to_string()),
        None => (file, why.to_string()),
    }
}

/// Each file the runtime would read under `root`: those of its units, those of
/// the services and `package.vjs` that no list of units holds, and the JSON
/// beside them. An error for a folder that cannot be listed.
fn files_of(root: &Path) -> Result<BTreeSet<PathBuf>, String> {
    fs::read_dir(root).map_err(|e| format!("{} cannot be read: {e}", root.display()))?;
    let mut bases = vec![root.to_path_buf()];
    bases.extend(listed(&root.join("packages"))?.into_iter().filter(|dir| dir.is_dir() && !is_aside(dir)));
    let mut files = BTreeSet::new();
    for base in &bases {
        files.extend(Some(base.join("package.vjs")).filter(|manifest| manifest.exists()));
        for dir in ["flows", "services", "connectors", "detects"] {
            let dir = base.join(dir);
            let mut beside = listed(&dir)?;
            beside.extend(listed(&dir.join("fixtures"))?);
            files.extend(beside.into_iter().filter(|path| path.extension().is_some_and(|ext| ext == "json")));
        }
    }
    // every package's units, one that is switched off too
    files.extend(scan_packages(root, &HashMap::new()).into_iter().map(|unit| unit.path));
    let services = vjs_files(root).into_iter().map(|(path, _)| path);
    files.extend(services.filter(|path| path.parent().is_some_and(|dir| dir.ends_with("services"))));
    Ok(files)
}

/// What a folder holds, nothing for one that is not there.
fn listed(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let unread = |e: std::io::Error| format!("{} cannot be read: {e}", dir.display());
    match fs::read_dir(dir) {
        Ok(entries) => entries.map(|entry| entry.map(|entry| entry.path()).map_err(unread)).collect(),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(unread(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace(name: &str, files: &[(&str, &str)]) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vejas-check-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        for (file, src) in files {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, src).unwrap();
        }
        root
    }

    #[test]
    fn each_file_is_read_and_each_problem_has_a_line_with_its_file() {
        let root = workspace(
            "files",
            &[
                ("flows/a.vjs", "source \"vx.a\"\nemit \"vx.b\", invoke gone()\n"),
                ("flows/b.vjs", "source \"vx.c\"\nx = (\n"),
                ("flows/fixtures/a.json", "{"),
                ("connectors/c.vjs", "driver \"nope\"\n"),
                ("packages/off/package.vjs", "ENABLED = false\n"),
                ("packages/off/flows/d.vjs", "y = \n"),
                ("services/fine.vjs", "y = 1\n"),
            ],
        );
        let report = read(&root).unwrap();
        assert_eq!((report.read, report.refused), (7, 5), "{report:#?}");
        let starts = [
            "connectors/c.vjs: unknown driver \"nope\"",
            "flows/a.vjs: invoke gone: unknown service \"default:gone\"",
            "flows/b.vjs:3: ",
            "flows/fixtures/a.json:1: invalid JSON: ",
            "packages/off/flows/d.vjs:2: ",
        ];
        assert_eq!(report.problems.len(), starts.len(), "{report:#?}");
        for (problem, start) in report.problems.iter().zip(starts) {
            assert!(problem.starts_with(start), "{problem}");
        }
        assert!(report.problems[4].ends_with(" (its package is disabled)"));
        let _ = fs::remove_dir_all(&root);
    }

    fn detect(topic: &str) -> String {
        let bus = "connector Bus = nats (\n    url: \"-\"\n)\nevent A:\n    x: int\n";
        format!("{bus}stream S = A\n    .from(Bus, topic: \"{topic}\")\n    .emit()\n")
    }

    #[test]
    fn what_only_shows_when_the_units_are_read_together_is_refused() {
        let flow = |api: &str| format!("api \"GET {api}\"\nrespond 200, {{}}\n");
        let root = workspace(
            "together",
            &[
                ("flows/one.vjs", &flow("/x/{id}")),
                ("flows/two.vjs", &flow("/x/{n}")),
                ("flows/caller.vjs", "source \"vx.a\"\no = invoke shop:hidden()\n"),
                ("packages/shop/package.vjs", "EXPORTS = []\n"),
                ("packages/shop/services/hidden.vjs", "y = 1\n"),
                ("packages/shop/detects/x.vpl", "stream S = A\n  .nope(1)\n"),
                ("detects/shop_y.vpl", &detect("vx.d")),
                ("packages/shop/detects/y.vpl", &detect("vx.e")),
            ],
        );
        let report = read(&root).unwrap();
        let text = report.problems.join("\n");
        for wanted in [
            "flows/two.vjs: its route, GET /x/{n}, is that of flow:one",
            "flows/caller.vjs: invoke shop:hidden: service shop:hidden is not exported by package \"shop\"",
            "detects/shop_y.vpl: not loaded: it reads the durable consumer detect_shop_y as detect:shop:y does",
            "packages/shop/detects/y.vpl: not loaded: ",
            "packages/shop/detects/x.vpl:2: VPL does not parse: Line 2, column 4: unknown stream operation hint: ",
        ] {
            assert!(text.contains(wanted), "{wanted}\n{text}");
        }
        assert_eq!(report.refused, 5, "{text}");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_package_with_the_roots_name_is_refused_and_the_roots_units_stand() {
        let flow = "source \"vx.a\"\nemit \"vx.b\", {n: 1}\n";
        let root = workspace("root-name", &[("flows/route.vjs", flow), ("packages/default/flows/route.vjs", flow)]);
        let report = read(&root).unwrap();
        assert_eq!(
            report.problems,
            ["packages/default/flows/route.vjs: packages/default: its units would have the names of the root's; rename the folder"]
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_folder_that_cannot_be_read_is_no_workspace() {
        let root = workspace("unread", &[("flows", "a file where the flows are")]);
        assert!(read(&root).unwrap_err().contains("flows cannot be read: "));
        assert!(read(&root.join("none")).unwrap_err().contains("none cannot be read: "));
        assert_eq!(check(&root.join("none")), 2);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn each_environment_is_read_and_a_problem_names_those_that_give_it() {
        let flow = "URL = config(\"erp/url\")\nSITE = config(\"erp/site\")\nsource \"vx.a\"\nemit \"vx.b\", {u: URL, s: SITE}\n";
        let root = workspace(
            "environments",
            &[
                ("flows/a.vjs", flow),
                ("flows/b.vjs", "TAGS = config(\"tags\")\nsource \"vx.c\"\nemit \"vx.d\", {t: TAGS}\n"),
                ("flows/c.vjs", "GONE = config(\"gone\")\nsource \"vx.e\"\nemit \"vx.f\", {g: GONE}\n"),
                ("environments/default.json", r#"{"erp": {"url": "u", "site": "s", "old": 1}, "tags": ["a"]}"#),
                ("environments/prod.json", r#"{"erp": {"site": "s"}, "tags": {"x": 1, "y": {"z": null}}}"#),
                ("environments/test.json", r#"{"erp": {"site": "s", "urls": 2}}"#),
                ("environments/notes.txt", "not an environment"),
            ],
        );
        let report = read(&root).unwrap();
        assert_eq!(
            report.problems,
            [
                "flows/a.vjs:1: in environments/prod.json and environments/test.json: config(\"erp/url\") has no value",
                "flows/b.vjs:1: in environments/test.json: config(\"tags\") has no value",
                "flows/c.vjs:1: config(\"gone\") has no value",
            ]
        );
        assert_eq!((report.read, report.refused), (6, 3), "{report:#?}");
        // a name that points at a document reads all that is in it, a list is one value
        assert_eq!(
            report.warnings,
            ["environments/default.json: nothing reads erp/old", "environments/test.json: nothing reads erp/urls"]
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn an_environment_that_does_not_read_is_refused_and_nothing_is_read_under_it() {
        let root = workspace(
            "broken",
            &[
                ("flows/a.vjs", "URL = config(\"url\")\nsource \"vx.a\"\nemit \"vx.b\", {u: URL}\n"),
                ("environments/default.json", r#"{"url": "u"}"#),
                ("environments/prod.json", "{\n  \"url\": "),
                ("environments/qa.json", "[]"),
                ("environments/two words.json", "{}"),
            ],
        );
        let report = read(&root).unwrap();
        let starts = [
            "environments/prod.json:2: invalid JSON: ",
            "environments/qa.json: it holds one document",
            "environments/two words.json: the name of an environment is ",
        ];
        assert_eq!(report.problems.len(), starts.len(), "{report:#?}");
        for (problem, start) in report.problems.iter().zip(starts) {
            assert!(problem.starts_with(start), "{problem}");
        }
        assert_eq!((report.read, report.refused), (5, 3), "{report:#?}");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn with_one_environment_or_none_a_missing_value_says_its_file() {
        let flow = "URL = config(\"url\")\nsource \"vx.a\"\nemit \"vx.b\", {u: URL}\n";
        let none = workspace("none", &[("flows/a.vjs", flow)]);
        let report = read(&none).unwrap();
        assert_eq!(report.problems, ["flows/a.vjs:1: config(\"url\") has no value: environments/default.json is not there"]);
        assert_eq!((report.read, report.warnings.len()), (1, 0));
        let one = workspace("one", &[("flows/a.vjs", flow), ("environments/prod.json", "{}")]);
        assert_eq!(read(&one).unwrap().problems, ["flows/a.vjs:1: config(\"url\") has no value in environments/prod.json"]);
        let _ = fs::remove_dir_all(&none);
        let _ = fs::remove_dir_all(&one);
    }

    #[test]
    fn nothing_of_the_process_takes_part() {
        let flow = "URL = config(\"url\")\nsource \"vx.a\"\nemit \"vx.b\", {u: URL}\n";
        let root = workspace("process", &[("flows/a.vjs", flow), ("environments/test.json", r#"{"url": "u"}"#)]);
        // the table of this thread stands for the process's
        let set = BTreeMap::from([(format!("VEJAS_CONFIG_{}", "URL"), "v".to_string())]);
        let process = Arc::new(Table::of(&root, Some("prod"), set));
        assert_eq!(configured::under(&process, || read(&root)).unwrap().problems, Vec::<String>::new());
        fs::write(root.join("environments/test.json"), "{}").unwrap();
        let problems = configured::under(&process, || read(&root)).unwrap().problems;
        assert_eq!(problems, ["flows/a.vjs:1: config(\"url\") has no value in environments/test.json"]);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn one_script_is_checked_under_each_environment_of_its_project() {
        let flow = "URL = config(\"url\")\nsource \"vx.a\"\nemit \"vx.b\", {u: URL}\n";
        let root = workspace(
            "script",
            &[("connectors/c.vjs", flow), ("environments/a.json", r#"{"url": "u"}"#), ("environments/b.json", "{}")],
        );
        let path = root.join("connectors/c.vjs");
        assert_eq!(crate::units::project_of(&path), root.canonicalize().unwrap());
        let why = checked_in_each(&root, &path, flow).unwrap_err();
        assert_eq!(why, "in environments/b.json: line 1: config(\"url\") has no value");
        fs::write(root.join("environments/b.json"), r#"{"url": "w"}"#).unwrap();
        assert_eq!(checked_in_each(&root, &path, flow), Ok(Vec::new()));
        let _ = fs::remove_dir_all(&root);
    }
}
