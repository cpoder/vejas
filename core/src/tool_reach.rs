//! What a tool reaches, and whether it only reads (ADR-0045): its source and
//! the files of every service it can call, taken once, and the verdict read
//! from them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

use crate::configured::{self, Table};
use crate::units::pkg_of_path;
use crate::vjs::{self, Block, Expr, Program, Stmt};

/// The files a tool was checked on, each read once, by their paths from the
/// root, and the values of the environment they were read with.
#[derive(Debug, Default)]
pub(crate) struct Snapshot {
    files: BTreeMap<PathBuf, Arc<str>>,
    /// What was looked for and was not there: a package without a manifest.
    absent: BTreeSet<PathBuf>,
    /// The environment of the check: `config` is read from it, at the check
    /// and at each run on these files.
    table: Option<Arc<Table>>,
}

impl Snapshot {
    /// SHA-256 over each path and its content, in the order of the paths, then
    /// over each name the files read with `config` and its value.
    #[cfg_attr(not(test), allow(dead_code))] // an approval is bound to it
    pub(crate) fn sha(&self) -> String {
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        for (path, text) in &self.files {
            hash.update(path.as_os_str().as_encoded_bytes());
            hash.update(format!("\0{}\0", text.len()).as_bytes());
            hash.update(text.as_bytes());
        }
        if let Some(table) = &self.table {
            let names: BTreeSet<String> = self.files.values().flat_map(|text| configured::names_read(text)).collect();
            for name in names {
                match table.value(&name) {
                    Ok((value, _)) => {
                        let value = configured::in_order(&value).to_string();
                        hash.update(format!("{name}\0{}\0{value}", value.len()).as_bytes());
                    }
                    Err(_) => hash.update(format!("{name}\0none\0").as_bytes()),
                }
            }
        }
        hash.finish().as_ref().iter().map(|b| format!("{b:02x}")).collect()
    }

    /// `run` with the values of the environment these files were checked on,
    /// on the calling thread alone.
    pub(crate) fn under<T>(&self, run: impl FnOnce() -> T) -> T {
        match &self.table {
            Some(table) => configured::under(table, run),
            None => run(),
        }
    }

    /// Each file checked with the SHA-256 of its text, in the order of the
    /// paths.
    pub(crate) fn hashes(&self) -> Vec<(String, String)> {
        let hash = |(path, text): (&PathBuf, &Arc<str>)| (path.display().to_string(), crate::review::sha256_hex(text));
        self.files.iter().map(hash).collect()
    }

    fn get(&self, path: &Path) -> std::io::Result<Arc<str>> {
        match self.files.get(path) {
            Some(text) => Ok(text.clone()),
            None if self.absent.contains(path) => Err(ErrorKind::NotFound.into()),
            None => Err(Error::new(ErrorKind::Unsupported, "not among the files checked")),
        }
    }
}

/// Where an engine reads the files of services and packages.
#[derive(Default)]
pub(crate) enum Files {
    #[default]
    Disk,
    /// From the disk, once each, kept for the runs that follow the check.
    Gathering(Snapshot),
    /// From what was checked, and never the disk.
    Checked(Arc<Snapshot>),
}

impl Files {
    pub(crate) fn read(&mut self, root: &Path, path: &Path) -> std::io::Result<Arc<str>> {
        let from_root = path.strip_prefix(root).unwrap_or(path);
        match self {
            Files::Disk => std::fs::read_to_string(path).map(Arc::from),
            Files::Checked(snapshot) => snapshot.get(from_root),
            Files::Gathering(snapshot) => match snapshot.get(from_root) {
                Err(e) if e.kind() == ErrorKind::Unsupported => {
                    let read = std::fs::read_to_string(path).map(Arc::<str>::from);
                    match &read {
                        Ok(text) => drop(snapshot.files.insert(from_root.to_path_buf(), text.clone())),
                        Err(e) if e.kind() == ErrorKind::NotFound => drop(snapshot.absent.insert(from_root.to_path_buf())),
                        Err(_) => {}
                    }
                    read
                }
                known => known,
            },
        }
    }
}

/// Whether a run can change anything.
#[derive(Debug, PartialEq)]
pub(crate) enum Reach {
    Reads,
    /// The first thing found that acts, with its file and line.
    Acts(String),
}

/// What the tool at `path`, whose running source is `src`, reaches. Every
/// service it can call is walked, whatever the verdict, so that the snapshot
/// holds them all.
pub(crate) fn reach(root: &Path, path: &Path, src: &str) -> (Snapshot, Reach) {
    let file = path.strip_prefix(root).unwrap_or(path);
    let mut snapshot = Snapshot { table: Some(configured::current()), ..Snapshot::default() };
    snapshot.files.insert(file.to_path_buf(), src.into());
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(root, path));
    engine.files = Files::Gathering(snapshot);
    let mut walk = Walk { engine, stack: Vec::new(), seen: HashMap::new(), found: None };
    let file = file.display().to_string();
    match vjs::parse(src) {
        Ok(prog) => walk.block(&file, &prog.stmts),
        Err(why) => walk.found = Some(format!("{file}: cannot be read: {why}")),
    }
    let snapshot = match walk.engine.files {
        Files::Gathering(snapshot) => snapshot,
        _ => Snapshot::default(),
    };
    (snapshot, walk.found.map_or(Reach::Reads, Reach::Acts))
}

struct Walk {
    engine: vjs::Engine,
    /// The services being walked, the outermost first.
    stack: Vec<String>,
    /// Each service walked, and the most services that were above it.
    seen: HashMap<String, usize>,
    found: Option<String>,
}

impl Walk {
    fn found(&mut self, file: &str, line: u32, what: impl FnOnce() -> String) {
        self.found.get_or_insert_with(|| format!("{file}:{line}: {}", what()));
    }

    // As on `Program::writes_bus`: the matches name every variant (no `_`), so
    // that a new statement or expression does not compile until it is judged
    // here. A new primitive with an effect is classified here too, and in the
    // engine of a tool that reads (`vjs.rs`, `Calls::Reads`), which refuses it
    // during the run.
    fn block(&mut self, file: &str, block: &Block) {
        for (line, stmt) in block.numbered() {
            match stmt {
                Stmt::Assign(_, e) => self.expr(file, line, e),
                Stmt::If(arms, otherwise) => {
                    for (i, (condition, (start, _), body)) in arms.iter().enumerate() {
                        let line = if i == 0 { line } else { self.line_at(file, *start) };
                        self.expr(file, line, condition);
                        self.block(file, body);
                    }
                    if let Some(body) = otherwise {
                        self.block(file, body);
                    }
                }
                Stmt::For(_, over, body, _) => {
                    self.expr(file, line, over);
                    self.block(file, body);
                }
                Stmt::Emit(subject, payload, options, _) => {
                    self.found(file, line, || "emits".into());
                    for e in [subject, payload].into_iter().chain(options) {
                        self.expr(file, line, e);
                    }
                }
                Stmt::Respond(status, body, sent_as) => {
                    self.expr(file, line, status);
                    self.expr(file, line, body);
                    if let Some(sent_as) = sent_as {
                        self.expr(file, line, sent_as.part());
                    }
                }
                // a mark that later runs read
                Stmt::Remember(key, window) => {
                    self.found(file, line, || "remembers".into());
                    self.expr(file, line, key);
                    self.expr(file, line, window);
                }
                Stmt::InvokeMerge(name, args) => {
                    for (_, e) in args {
                        self.expr(file, line, e);
                    }
                    self.call(file, line, name);
                }
                Stmt::Try(body, _, handler) => {
                    self.block(file, body);
                    self.block(file, handler);
                }
            }
        }
    }

    /// The line of what starts at the byte `start` of a file that was read.
    fn line_at(&self, file: &str, start: usize) -> u32 {
        let Files::Gathering(read) = &self.engine.files else { return 0 };
        let text = read.files.get(Path::new(file)).and_then(|text| text.get(..start)).unwrap_or("");
        text.bytes().filter(|b| *b == b'\n').count() as u32 + 1
    }

    fn expr(&mut self, file: &str, line: u32, e: &Expr) {
        let mut calls = Vec::new();
        vjs::each_expr(e, &mut |e| match e {
            Expr::Invoke(name, _) => calls.push(name),
            Expr::Lit(_)
            | Expr::FString(_)
            | Expr::Var(_)
            | Expr::Doc(_)
            | Expr::Array(_)
            | Expr::Field(..)
            | Expr::Index(..)
            | Expr::Projection(_)
            | Expr::Filter(..)
            // the builtins are pure, or read what a run reads
            | Expr::Call(..)
            | Expr::Shaped(..)
            | Expr::Unary(..)
            | Expr::Bin(..) => {}
        });
        for name in calls {
            self.call(file, line, name);
        }
    }

    fn call(&mut self, file: &str, line: u32, name: &str) {
        let unread = |why: String| format!("calls {name}, which cannot be read: {why}");
        let (pkg, svc) = match self.engine.resolve(name) {
            Ok(found) => found,
            Err(why) => return self.found(file, line, || unread(why)),
        };
        let key = format!("{pkg}:{svc}");
        if self.stack.contains(&key) {
            return self.found(file, line, || "calls itself again".into());
        }
        if self.stack.len() >= vjs::INVOKE_DEPTH {
            return self.found(file, line, || "calls too deep".into());
        }
        // Under more services than before, what it calls can be too deep.
        let above = self.stack.len();
        if self.seen.get(&key).is_some_and(|most| above <= *most) {
            return;
        }
        self.seen.insert(key.clone(), above);
        let (path, prog) = match self.engine.program_of(&pkg, &svc) {
            Ok(read) => read,
            Err(why) => return self.found(file, line, || unread(why)),
        };
        if prog.driver.is_some() {
            return match reads_claim(&prog) {
                Some(Ok(())) => {}
                Some(Err(why)) => self.found(file, line, || format!("calls {name}, whose {why}")),
                None => self.found(file, line, || format!("calls {name}, which does not declare READS = true")),
            };
        }
        self.stack.push(key);
        let caller = std::mem::replace(&mut self.engine.caller_pkg, pkg);
        self.block(&path, &prog.stmts);
        self.engine.caller_pkg = caller;
        self.stack.pop();
    }
}

/// The request headers by which some systems take another method than the
/// request's.
const METHOD_HEADERS: [&str; 3] = ["x-http-method-override", "x-http-method", "x-method-override"];

/// What the `READS = true` of a declaration is worth, read in its text: None
/// when it claims nothing, else why the claim does not hold.
pub(crate) fn reads_claim(prog: &Program) -> Option<Result<(), String>> {
    // the value of a name that is written once, at the top of the file
    let once = |name: &str| match prog.sets(name) {
        1 => prog.stmts.iter().find_map(|stmt| match stmt {
            Stmt::Assign(path, value) if path.len() == 1 && path[0] == name => Some(value),
            _ => None,
        }),
        _ => None,
    };
    let claims = prog.sets("READS") > 0 && !matches!(once("READS"), Some(Expr::Lit(Value::Bool(false))));
    claims.then(|| {
        let refused = |why: String| Err(format!("READS = true does not hold: {why}"));
        if !matches!(once("READS"), Some(Expr::Lit(Value::Bool(true)))) {
            return refused("READS is not written once, at the top of the file, as true".into());
        }
        // the server refuses a write in the transaction, whatever the SQL says
        if prog.driver.as_deref() == Some("sql-rpc") {
            return Ok(());
        }
        match once("METHOD") {
            Some(Expr::Lit(Value::String(method))) if method == "GET" || method == "HEAD" => {}
            Some(Expr::Lit(Value::String(method))) => return refused(format!("METHOD is {method}")),
            _ => return refused(r#"METHOD is not written once, at the top of the file, as "GET" or "HEAD""#.into()),
        }
        if prog.sets("HEADERS") == 0 {
            return Ok(());
        }
        let names: Vec<&String> = match once("HEADERS") {
            Some(Expr::Doc(fields)) => fields.iter().map(|(name, _)| name).collect(),
            Some(Expr::Lit(Value::Object(fields))) => fields.keys().collect(),
            _ => return refused("HEADERS is not one table written with literal names".into()),
        };
        // some servers read `_` as `-` in a header's name
        let overrides = |name: &str| METHOD_HEADERS.contains(&name.trim().replace('_', "-").to_ascii_lowercase().as_str());
        match names.iter().find(|name| overrides(name)) {
            Some(name) => refused(format!("HEADERS has {name}")),
            None => Ok(()),
        }
    })
}

#[cfg(test)]
mod tests;
