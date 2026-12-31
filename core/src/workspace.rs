//! `vejas-runtime check [<dir>]`: a whole workspace read as the runtime would
//! load it, with no bus and no secret.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::access::api_clients_of_the_file;
use crate::api::{routes_of, ApiRoute};
use crate::connectors::driver_for;
use crate::files::{checked, relative_to};
use crate::mcp::tools_in;
use crate::provision::unknown_driver;
use crate::tool_reach::{reach, Reach};
use crate::topology::vjs_files;
use crate::units::{is_aside, packages_not_running, scan_all, scan_packages, serving_files, unloaded};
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
    let mut refused: BTreeMap<PathBuf, Vec<String>> = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut refuse = |file: &Path, why: String| {
        let whys = refused.entry(file.to_path_buf()).or_default();
        if !whys.contains(&why) {
            whys.push(why);
        }
    };
    for file in &files {
        let src = match fs::read_to_string(file) {
            Ok(src) => src,
            Err(e) => {
                refuse(file, format!("cannot be read: {e}"));
                continue;
            }
        };
        let script = file.extension().is_some_and(|ext| ext == "vjs");
        match checked(root, file, &src) {
            Ok(said) => warnings.extend(said.iter().map(|warning| line_of(root, file, warning))),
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

    let disabled: Vec<&PathBuf> =
        not_running.iter().filter(|(_, state)| **state == Ok(false)).map(|(dir, _)| dir).collect();
    let problems = refused.iter().flat_map(|(file, whys)| {
        let off = disabled.iter().any(|dir| file.starts_with(dir));
        let mark = if off { " (its package is disabled)" } else { "" };
        whys.iter().map(move |why| format!("{}{mark}", line_of(root, file, why)))
    });
    let declared = served.iter().map(ApiRoute::declared).collect();
    let tools = tool_lines(root);
    Ok(Report { declared, read: files.len(), problems: problems.collect(), refused: refused.len(), warnings, tools })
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

/// `<file>:<line>: <reason>`, the file from the root; with no line in the
/// reason, `<file>: <reason>`.
fn line_of(root: &Path, file: &Path, why: &str) -> String {
    let file = relative_to(root, file);
    let numbered = |text: &str, ends: char| {
        let (n, rest) = text.split_once(ends)?;
        n.parse::<u32>().ok().map(|n| (n, rest.trim_start().to_string()))
    };
    if let Some((line, why)) = why.strip_prefix("line ").and_then(|rest| numbered(rest, ':')) {
        return format!("{file}:{line}: {why}");
    }
    // the engine of the detects: `3:1: error[..] ..`, or `.. Line 3, column 19: ..`
    if let Some((line, rest)) = numbered(why, ':') {
        if let Some((_, why)) = numbered(&rest, ':') {
            return format!("{file}:{line}: {why}");
        }
    }
    let named = why.split_once("Line ").and_then(|(_, rest)| numbered(rest, ','));
    // and serde_json: `.. at line 2 column 0`
    let json = why.strip_prefix("invalid JSON: ").and_then(|why| numbered(why.rsplit_once(" at line ")?.1, ' '));
    match named.or(json) {
        Some((line, _)) => format!("{file}:{line}: {why}"),
        None => format!("{file}: {why}"),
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
}
