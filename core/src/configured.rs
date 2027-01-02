//! The values that the environment of a machine gives to the constants of its
//! files: `config("erp/url")`. An environment is one file,
//! `environments/<name>.json` under the root, `VEJAS_ENVIRONMENT` naming it
//! (`default` when unset), with nothing under it. The variables of the process
//! are laid over the file's document: `VEJAS_CONFIG_ERP` gives the document
//! `erp`, `VEJAS_CONFIG_ERP_URL` the value `erp/url`, and of two the one with
//! the more precise name wins.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use serde_json::value::RawValue;
use serde_json::{Map, Value};

use crate::members::Members;

/// The folder of the files, under the root.
pub(crate) const FOLDER: &str = "environments";
/// What begins the name of a variable that gives a value.
const VARIABLE: &str = "VEJAS_CONFIG_";
/// How deep a document nests, at most.
const DEPTH: usize = 64;

/// What a value is made of.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Origin {
    /// The environment's file, by its path from the root, when something of
    /// the value is its own.
    pub(crate) file: Option<String>,
    /// The variables of the process that gave a part of it, by name.
    pub(crate) variables: Vec<String>,
}

impl Origin {
    /// Where the value is changed: the file, then the variables.
    pub(crate) fn places(&self) -> Vec<String> {
        self.file.iter().chain(&self.variables).cloned().collect()
    }
}

/// The parts that a value is made of, as it is put together.
#[derive(Default)]
struct Made {
    file: bool,
    variables: BTreeSet<String>,
}

impl Made {
    /// A part that `variable` gives, or the file where there is none.
    fn of(&mut self, variable: Option<&str>) {
        match variable {
            Some(variable) => {
                self.variables.insert(variable.to_string());
            }
            None => self.file = true,
        }
    }
}

/// Why the chosen file gives nothing.
#[derive(Clone, Debug, PartialEq)]
enum Unread {
    /// It is not there.
    Absent,
    /// It cannot be read as meant.
    Broken(String),
}

/// `value` with the keys of its objects in their order.
pub(crate) fn in_order(value: &Value) -> Value {
    match value {
        Value::Object(document) => {
            let mut keys: Vec<&String> = document.keys().collect();
            keys.sort_unstable();
            Value::Object(keys.into_iter().map(|key| (key.clone(), in_order(&document[key]))).collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(in_order).collect()),
        value => value.clone(),
    }
}

/// The values of one environment, as its file and the variables give them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Table {
    name: String,
    /// `VEJAS_ENVIRONMENT` names it: its file has to be there.
    chosen: bool,
    document: Result<Map<String, Value>, Unread>,
    /// The other environments that read, for what a missing name says.
    others: BTreeMap<String, Map<String, Value>>,
    /// The names of the files that are there.
    there: Vec<String>,
    /// The project has the folder.
    folder: bool,
    variables: BTreeMap<String, String>,
    /// A missing name is said without the file: the caller says which
    /// environments miss it.
    brief: bool,
}

/// The name of an environment: a file's name.
pub(crate) fn is_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The name of a value: names of files' keys, `/` between them.
fn is_value_name(name: &str) -> bool {
    name.split('/').all(is_name)
}

/// The path from the root of the file of the environment `name`.
pub(crate) fn file_of(name: &str) -> String {
    format!("{FOLDER}/{name}.json")
}

/// The variable that gives the value `name`, made as a secret's is.
fn variable_of(name: &str) -> String {
    let norm = name.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' });
    format!("{VARIABLE}{}", norm.collect::<String>())
}

/// The value at `name` of a document, None for none: `null` is no value.
fn at<'a>(document: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    let mut parts = name.split('/');
    let first = document.get(parts.next()?)?;
    parts.try_fold(first, |value, part| value.as_object()?.get(part)).filter(|value| !value.is_null())
}

/// `a`, `a and b`, `a, b and c`.
pub(crate) fn listed(names: &[String]) -> String {
    match names {
        [all @ .., last] if !all.is_empty() => format!("{} and {last}", all.join(", ")),
        _ => names.concat(),
    }
}

/// Whether `text`, under `key`, reads as a credential, as a script's text
/// does (ADR-0017). A plain word under such a name is a word of a
/// configuration.
fn credential(key: &str, text: &str) -> bool {
    !text.is_empty()
        && (text.contains("PRIVATE KEY-----")
            || crate::secrets::names_a_credential(key) && !crate::files::plain_word(text))
}

fn refused_credential(place: &str, name: &str) -> String {
    format!(
        "{place} {name} reads as a credential, and a file never holds one: write secret(\"{name}\") in the file that uses it"
    )
}

/// One value of a file's document as written: a key written twice, a key with
/// a `/` and a credential are refused, each with its name.
fn read_value(file: &str, name: &str, key: &str, text: &str, depth: usize) -> Result<Value, String> {
    if depth > DEPTH {
        return Err(format!("{file}: nested more than {DEPTH} deep at {name}"));
    }
    let invalid = |e: serde_json::Error| format!("{file}: invalid JSON: {e}");
    let below = |part: &str| if name.is_empty() { part.to_string() } else { format!("{name}/{part}") };
    match text.trim_start().as_bytes().first() {
        Some(b'{') => {
            let Members(members) = serde_json::from_str::<Members<Box<RawValue>>>(text).map_err(invalid)?;
            let mut out = Map::new();
            for (part, raw) in members {
                if part.contains('/') {
                    return Err(format!(
                        "{file}: the key \"{part}\" holds a `/`: write it nested, a document in a document"
                    ));
                }
                let value = read_value(file, &below(&part), &part, raw.get(), depth + 1)?;
                if out.insert(part.clone(), value).is_some() {
                    return Err(format!("{file}: the key \"{}\" is written twice", below(&part)));
                }
            }
            Ok(Value::Object(out))
        }
        Some(b'[') => {
            let items = serde_json::from_str::<Vec<Box<RawValue>>>(text).map_err(invalid)?;
            let items = items.iter().enumerate();
            let items = items.map(|(n, raw)| read_value(file, &below(&n.to_string()), key, raw.get(), depth + 1));
            items.collect::<Result<_, _>>().map(Value::Array)
        }
        _ => {
            let value: Value = serde_json::from_str(text).map_err(invalid)?;
            match value.as_str() {
                Some(text) if credential(key, text) => Err(refused_credential(&format!("{file}:"), name)),
                _ => Ok(value),
            }
        }
    }
}

/// The document of a file's text.
fn read_document(file: &str, text: &str) -> Result<Map<String, Value>, String> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    // the whole text first: one document, and nothing after it
    let whole: &RawValue = serde_json::from_str(text).map_err(|e| format!("{file}: invalid JSON: {e}"))?;
    match read_value(file, "", "", whole.get(), 0)? {
        Value::Object(document) => Ok(document),
        _ => Err(format!("{file}: it holds one document, as {{\"erp\": {{\"url\": \"https://...\"}}}}")),
    }
}

fn read_file(root: &Path, name: &str) -> Result<Map<String, Value>, Unread> {
    let file = file_of(name);
    match std::fs::read_to_string(root.join(&file)) {
        Ok(text) => read_document(&file, &text).map_err(Unread::Broken),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Unread::Absent),
        Err(e) => Err(Unread::Broken(format!("{file}: cannot be read: {e}"))),
    }
}

impl Table {
    /// The environment that `VEJAS_ENVIRONMENT` chooses, of the project
    /// `root`, with the variables of the process.
    pub(crate) fn read(root: &Path) -> Table {
        let set = std::env::var_os("VEJAS_ENVIRONMENT").map(|set| set.to_string_lossy().into_owned());
        let variables = std::env::vars_os().filter_map(|(name, value)| {
            let name = name.into_string().ok().filter(|name| name.starts_with(VARIABLE))?;
            Some((name, value.into_string().ok()?))
        });
        Table::of(root, set.as_deref(), variables.collect())
    }

    /// [`Table::read`], with the choice and the variables given. An empty
    /// choice is none, and so is an empty or blank variable.
    pub(crate) fn of(root: &Path, set: Option<&str>, mut variables: BTreeMap<String, String>) -> Table {
        variables.retain(|_, value| vejas_connector::environment::given(Some(value.as_str())).is_some());
        let set = set.filter(|set| !set.is_empty());
        let folder = root.join(FOLDER).is_dir();
        let name = set.unwrap_or("default").to_string();
        let mut there: Vec<String> = std::fs::read_dir(root.join(FOLDER))
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|entry| {
                let file = entry.file_name().into_string().ok()?;
                file.strip_suffix(".json").filter(|name| is_name(name)).map(String::from)
            })
            .collect();
        there.sort_unstable();
        let others = there.iter().filter(|other| **other != name);
        let others = others.filter_map(|other| Some((other.clone(), read_file(root, other).ok()?)));
        let others = others.collect();
        let document = if is_name(&name) {
            read_file(root, &name)
        } else {
            Err(Unread::Broken(format!(
                "VEJAS_ENVIRONMENT is the name of a file of {FOLDER}/: letters, digits, `_` and `-`"
            )))
        };
        Table { name, chosen: set.is_some(), document, others, there, folder, variables, brief: false }
    }

    /// This table with `text` as its environment's file: why the file is
    /// refused, if it is.
    pub(crate) fn with_text(&self, name: &str, text: &str) -> Result<Table, String> {
        let mut table = self.clone();
        table.document = Ok(read_document(&file_of(name), text)?);
        Ok(table)
    }

    /// This table, saying of a name without a value that it has none and no
    /// more.
    pub(crate) fn briefly(mut self) -> Table {
        self.brief = true;
        self
    }

    /// The names of the values that the file gives, each by the names of the
    /// documents that lead to it. A list is one value, `null` and an empty
    /// document are none.
    pub(crate) fn given_names(&self) -> Vec<String> {
        fn names(above: &str, document: &Map<String, Value>, out: &mut Vec<String>) {
            for (key, value) in document {
                let name = if above.is_empty() { key.clone() } else { format!("{above}/{key}") };
                match value {
                    Value::Object(below) => names(&name, below, out),
                    Value::Null => {}
                    _ => out.push(name),
                }
            }
        }
        let mut out = Vec::new();
        if let Ok(document) = &self.document {
            names("", document, &mut out);
        }
        out
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Why the environment cannot be read as meant: a file that is broken, or
    /// one that `VEJAS_ENVIRONMENT` names and is not there.
    pub(crate) fn unreadable(&self) -> Option<String> {
        match &self.document {
            Ok(_) => None,
            Err(Unread::Broken(why)) => Some(why.clone()),
            Err(Unread::Absent) => self.chosen.then(|| self.not_there()),
        }
    }

    fn not_there(&self) -> String {
        let there = match self.there.as_slice() {
            [] => "there is none".to_string(),
            there => format!("there are: {}", there.join(", ")),
        };
        format!("{} is not there, and VEJAS_ENVIRONMENT names it ({there})", file_of(&self.name))
    }

    /// The value of `name` and where it comes from, or why it has none.
    pub(crate) fn value(&self, name: &str) -> Result<(Value, Origin), String> {
        let asked = format!("config(\"{name}\")");
        if !is_value_name(name) {
            return Err(format!("{asked}: a name is letters, digits, `_` and `-`, separated by `/`"));
        }
        let file = file_of(&self.name);
        let document = match &self.document {
            Ok(document) => Some(document),
            Err(Unread::Absent) if !self.chosen => None,
            Err(Unread::Absent) => return Err(self.not_there()),
            Err(Unread::Broken(why)) => return Err(format!("{asked} has no value: {why}")),
        };
        // down from the root to the name: where a variable gives what is met
        // on the way, it takes the place of what the file holds
        let mut held: Option<Cow<Value>> = None;
        // the variable that gave what is held, None for the file
        let mut by: Option<String> = None;
        let ends = name.match_indices('/').map(|(end, _)| end).chain([name.len()]);
        for (depth, (end, part)) in ends.zip(name.split('/')).enumerate() {
            held = match held {
                None if depth == 0 => document.and_then(|document| document.get(part)).map(Cow::Borrowed),
                None => None,
                Some(Cow::Borrowed(value)) => value.as_object().and_then(|value| value.get(part)).map(Cow::Borrowed),
                Some(Cow::Owned(mut value)) => {
                    value.as_object_mut().and_then(|value| value.remove(part)).map(Cow::Owned)
                }
            };
            let above = &name[..end];
            let variable = variable_of(above);
            let Some(text) = self.variables.get(&variable) else { continue };
            // above the name asked, a variable gives a document or nothing
            if end < name.len() && !held.as_deref().is_some_and(Value::is_object) {
                continue;
            }
            let from = by.as_deref().unwrap_or(&file);
            held = Some(Cow::Owned(self.of_variable(above, &variable, text, held.as_deref(), from)?));
            by = Some(variable);
        }
        if let Some(value) = held.filter(|value| !value.is_null()) {
            let mut value = value.into_owned();
            let mut made = Made::default();
            self.lay(name, &mut value, by.as_deref(), &mut made)?;
            let file = made.file.then_some(file);
            return Ok((value, Origin { file, variables: made.variables.into_iter().collect() }));
        }
        if let Some(variable) = by {
            return Err(format!("{asked} has no value in {variable}"));
        }
        if self.document.is_err() {
            return Err(format!("{asked} has no value: {file} is not there"));
        }
        if self.brief {
            return Err(format!("{asked} has no value"));
        }
        let give: Vec<String> = self
            .others
            .iter()
            .filter(|(_, document)| at(document, name).is_some())
            .map(|(other, _)| format!("{other}.json"))
            .collect();
        let give = match give.len() {
            0 => String::new(),
            1 => format!(" ({} gives one)", listed(&give)),
            _ => format!(" ({} give one)", listed(&give)),
        };
        Err(format!("{asked} has no value in {file}{give}"))
    }

    /// The variables of the names inside `value`, the value of `name` that
    /// `by` gave, each over what is held there, and what it is then made of.
    /// A list is one value.
    fn lay(&self, name: &str, value: &mut Value, by: Option<&str>, made: &mut Made) -> Result<(), String> {
        let document = match value {
            Value::Object(document) if !document.is_empty() => document,
            _ => {
                made.of(by);
                return Ok(());
            }
        };
        for (key, value) in document {
            // a key that is no name is asked by no `config`
            if !is_name(key) {
                made.of(by);
                continue;
            }
            let name = format!("{name}/{key}");
            let variable = variable_of(&name);
            match self.variables.get(&variable) {
                Some(text) => {
                    let from = by.map_or_else(|| file_of(&self.name), String::from);
                    *value = self.of_variable(&name, &variable, text, Some(value), &from)?;
                    self.lay(&name, value, Some(&variable), made)?;
                }
                None => self.lay(&name, value, by, made)?,
            }
        }
        Ok(())
    }

    /// What a variable gives under `name`: its text, or where `from` holds
    /// another kind there, the JSON of that kind.
    fn of_variable(
        &self,
        name: &str,
        variable: &str,
        text: &str,
        held: Option<&Value>,
        from: &str,
    ) -> Result<Value, String> {
        let kind = match held {
            Some(Value::Number(_)) => Some("a number"),
            Some(Value::Bool(_)) => Some("true or false"),
            Some(Value::Array(_)) => Some("a list"),
            Some(Value::Object(_)) => Some("a document"),
            _ => None,
        };
        let key = name.rsplit('/').next().unwrap_or(name);
        let Some(kind) = kind else {
            if credential(key, text) {
                return Err(refused_credential(&format!("{variable}:"), name));
            }
            return Ok(Value::String(text.to_string()));
        };
        let refused = || format!("{variable} is not {kind}, which {from} has under {name}");
        let value = read_value(variable, name, key, text, 0).map_err(|why| {
            // what a variable holds is never said: why a credential is
            // refused holds none of it
            if why.contains("reads as a credential") {
                why
            } else {
                refused()
            }
        })?;
        if std::mem::discriminant(&value) != std::mem::discriminant(held.unwrap_or(&Value::Null)) {
            return Err(refused());
        }
        Ok(value)
    }

    /// The variables that a `config` of `name` reads: those of the documents
    /// above it that give what is met on the way, its own, and those of the
    /// names inside it.
    fn read_by(&self, name: &str, out: &mut BTreeSet<String>) {
        let mut held = self.document.as_ref().ok().map(|document| Value::Object(document.clone()));
        let ends = name.match_indices('/').map(|(end, _)| end).chain([name.len()]);
        for (end, part) in ends.zip(name.split('/')) {
            held = held.and_then(|mut value| value.as_object_mut()?.remove(part));
            if end == name.len() || held.as_ref().is_some_and(Value::is_object) {
                self.take(&name[..end], &mut held, out);
            }
        }
        if let Some(value) = &mut held {
            self.read_below(name, value, out);
        }
    }

    /// Where `name` has a variable: it is read, and what it gives takes the
    /// place of what is held, if it reads.
    fn take(&self, name: &str, held: &mut Option<Value>, out: &mut BTreeSet<String>) {
        let variable = variable_of(name);
        let Some(text) = self.variables.get(&variable) else { return };
        if let Ok(value) = self.of_variable(name, &variable, text, held.as_ref(), "") {
            *held = Some(value);
        }
        out.insert(variable);
    }

    /// The variables of the names inside `value`, the value of `name`.
    fn read_below(&self, name: &str, value: &mut Value, out: &mut BTreeSet<String>) {
        for (key, value) in value.as_object_mut().into_iter().flatten().filter(|(key, _)| is_name(key)) {
            let name = format!("{name}/{key}");
            let mut held = Some(value.take());
            self.take(&name, &mut held, out);
            if let Some(mut held) = held {
                self.read_below(&name, &mut held, out);
            }
        }
    }

    /// What the log says of the variables that no `config` of `names` reads,
    /// by their names alone. None where each is read, and for a table that
    /// cannot be read as meant.
    fn unread(&self, names: &BTreeSet<String>) -> Option<String> {
        if self.unreadable().is_some() {
            return None;
        }
        let mut read = BTreeSet::new();
        for name in names.iter().filter(|name| is_value_name(name)) {
            self.read_by(name, &mut read);
        }
        let unread: Vec<String> = self.variables.keys().filter(|variable| !read.contains(*variable)).cloned().collect();
        (!unread.is_empty()).then(|| format!("environment {}: no file reads {}", self.name, listed(&unread)))
    }

    /// What the log of a start says, None for a project that has neither the
    /// folder nor the variable.
    pub(crate) fn said_at_start(&self) -> Option<String> {
        if !self.spoken_of() {
            return None;
        }
        let said = match (self.unreadable(), &self.document) {
            (Some(why), _) => why,
            (None, Ok(_)) => {
                let n = self.given_names().len();
                let s = if n == 1 { "" } else { "s" };
                format!("{n} value{s}, {}", file_of(&self.name))
            }
            (None, Err(_)) => format!("{} is not there", file_of(&self.name)),
        };
        Some(format!("environment {}: {said}", self.name))
    }

    /// Whether the project has the folder or the process names an environment:
    /// else nothing is said of one.
    fn spoken_of(&self) -> bool {
        self.chosen || self.folder
    }

    /// The first eight characters of a SHA-256 of what the table gives: the
    /// file's document with its keys in order, then the variables by name.
    fn digest(&self) -> String {
        let document = in_order(&Value::Object(self.document.clone().unwrap_or_default()));
        let given = serde_json::to_vec(&(document, &self.variables)).unwrap_or_default();
        let sum = ring::digest::digest(&ring::digest::SHA256, &given);
        sum.as_ref().iter().take(4).map(|byte| format!("{byte:02x}")).collect()
    }

    /// How many values there are: those of the file, and those that a
    /// variable gives under a name that the file has not, neither as a value
    /// nor as a document of values.
    fn count(&self) -> usize {
        let names = self.given_names();
        let values: HashSet<String> = names.iter().map(|name| variable_of(name)).collect();
        let documents = names.iter().flat_map(|name| name.match_indices('/').map(|(end, _)| variable_of(&name[..end])));
        let documents: HashSet<String> = documents.collect();
        let new = |variable: &&String| !values.contains(*variable) && !documents.contains(*variable);
        values.len() + self.variables.keys().filter(new).count()
    }

    /// The table that runs after `read` was read over `self`, with why it was
    /// not taken: one that cannot be read as meant leaves a readable one, and
    /// so does a file that was read and is no longer there.
    fn then(self: &Arc<Table>, read: Table) -> (Arc<Table>, Option<String>) {
        let gone = self.document.is_ok() && !read.chosen && read.document == Err(Unread::Absent);
        if gone {
            let file = file_of(&self.name);
            let why = format!("{file} is no longer there: the values that it gave still run");
            return (self.clone(), Some(why));
        }
        match read.unreadable() {
            Some(why) if self.unreadable().is_none() => (self.clone(), Some(why)),
            why => (Arc::new(read), why),
        }
    }
}

/// The table of the process, None until something asks for it.
static RUNNING: RwLock<Option<Arc<Table>>> = RwLock::new(None);
/// Why the last reading at a reload was not taken as meant.
static REFUSED: RwLock<Option<String>> = RwLock::new(None);

thread_local! {
    /// The table that stands in place of the process's, on this thread alone.
    static UNDER: RefCell<Option<Arc<Table>>> = const { RefCell::new(None) };
}

fn given() -> Option<Arc<Table>> {
    UNDER.with(|under| under.borrow().clone())
}

/// What `run` does with `table` in place of the process's, on the calling
/// thread alone.
pub(crate) fn under<T>(table: &Arc<Table>, run: impl FnOnce() -> T) -> T {
    struct Back(Option<Arc<Table>>);
    impl Drop for Back {
        fn drop(&mut self) {
            UNDER.with(|under| *under.borrow_mut() = self.0.take());
        }
    }
    let _back = Back(UNDER.with(|under| under.borrow_mut().replace(table.clone())));
    run()
}

fn root() -> PathBuf {
    crate::units::vejas_root()
}

/// The table that a parse reads.
pub(crate) fn current() -> Arc<Table> {
    if let Some(table) = given() {
        return table;
    }
    if let Some(table) = RUNNING.read().unwrap_or_else(PoisonError::into_inner).as_ref() {
        return table.clone();
    }
    let read = Arc::new(Table::read(&root()));
    RUNNING.write().unwrap_or_else(PoisonError::into_inner).get_or_insert(read).clone()
}

/// What the files of `root` would give at a reload: the table as the disk has
/// it, or the one that runs when the disk's cannot be read as meant.
pub(crate) fn on_disk(root: &Path) -> Arc<Table> {
    if let Some(table) = given() {
        return table;
    }
    current().then(Table::read(root)).0
}

/// Read the table of `root` again, at the start and at each reload. One that
/// cannot be read as meant leaves the former in place, and is said.
pub(crate) fn reload(root: &Path) {
    if given().is_some() {
        return;
    }
    let read = Table::read(root);
    let mut running = RUNNING.write().unwrap_or_else(PoisonError::into_inner);
    let (table, refused) = match running.as_ref() {
        Some(former) => former.then(read),
        None => {
            let why = read.unreadable();
            (Arc::new(read), why)
        }
    };
    if let Some(why) = &refused {
        eprintln!("[vejas] environment {}: {why}", table.name);
    }
    *running = Some(table);
    *REFUSED.write().unwrap_or_else(PoisonError::into_inner) = refused;
}

/// What the log last said of the variables that no file reads.
static UNREAD: Mutex<Option<String>> = Mutex::new(None);

/// Say which variables no file of `root` reads, at the start, and at a reload
/// when what there is to say has changed.
pub(crate) fn say_unread(root: &Path) {
    let table = current();
    let line = match table.variables.is_empty() {
        true => None,
        false => table.unread(&crate::units::names_loaded(root)),
    };
    let mut said = UNREAD.lock().unwrap_or_else(PoisonError::into_inner);
    if *said != line {
        if let Some(line) = &line {
            eprintln!("[vejas] {line}");
        }
        *said = line;
    }
}

/// Why the last reload did not take the environment as meant.
pub(crate) fn refused() -> Option<String> {
    REFUSED.read().unwrap_or_else(PoisonError::into_inner).clone()
}

/// What `/topology` and `/metrics` say of the environment that runs: its
/// name and what it gives, never a value.
#[derive(Debug, PartialEq)]
pub(crate) struct Said {
    pub(crate) name: String,
    pub(crate) file: String,
    pub(crate) names: usize,
    pub(crate) digest: String,
    /// Why the last reading was not taken.
    pub(crate) error: Option<String>,
}

/// None for a project that has neither the folder nor the variable.
pub(crate) fn said() -> Option<Said> {
    let table = current();
    let error = given().map_or_else(refused, |_| None).or_else(|| table.unreadable());
    if !table.spoken_of() && error.is_none() {
        return None;
    }
    let file = file_of(&table.name);
    Some(Said { name: table.name.clone(), file, names: table.count(), digest: table.digest(), error })
}

/// The names that a script reads with `config`, each once: what its unit
/// starts again for.
pub(crate) fn names_read(src: &str) -> Vec<String> {
    if !src.contains("config") {
        return Vec::new();
    }
    let mut seen = HashSet::new();
    let mut names = crate::vjs::config_names(src);
    names.retain(|name| seen.insert(name.clone()));
    names
}

#[cfg(test)]
#[path = "configured_tests.rs"]
mod tests;
