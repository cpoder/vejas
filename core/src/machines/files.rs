//! What goes from a machine of a cluster to a new one: the files that are the
//! same on every machine, as one text. [`read`] makes it where they are.
//! [`Files::of`] takes it where they go: whatever it says, a path is written only
//! if it is one of those, in the folder of the new machine.
//!
//! The text is {"files": [{"path", "mode", "data"}]}, the data in base64. An
//! entry without data is a folder.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde_json::{json, Value};

use super::exchange::LONGEST;
use super::folder::{owned, CLUSTER_FILE, CONTAINERS_FILE, SECRET, SETTINGS_FILE, SHARED, WORKSPACE_FOLDER};
use super::here::New;

/// What an invitation sends at most.
const MOST: u64 = 64 << 20;

/// The files of a machine, on their way.
pub(crate) struct Sent {
    pub(crate) text: Vec<u8>,
    /// How many files, and their bytes.
    pub(crate) files: usize,
    pub(crate) bytes: u64,
}

/// A file or a folder of the machine, its path from there.
struct Found {
    path: String,
    mode: u32,
    /// None for a folder.
    size: Option<u64>,
}

/// What a new machine gets of the folder `dir`: the shared files, and all that
/// its workspace has, hidden files and empty folders too.
pub(crate) fn read(dir: &Path) -> Result<Sent, String> {
    let mut found = Vec::new();
    for path in SHARED.into_iter().chain([WORKSPACE_FOLDER]) {
        look(dir, path.into(), &mut found)?;
    }
    not_too_much(&found)?;
    let mut text = String::from("{\"files\":[");
    for one in &mut found {
        let entry = json!({"path": one.path, "mode": one.mode}).to_string();
        let data = match one.size {
            None => None,
            Some(_) => match fs::read(dir.join(&one.path)) {
                Ok(data) => Some(data),
                // it was there a moment ago
                Err(e) if e.kind() == ErrorKind::NotFound && !SHARED.contains(&one.path.as_str()) => {
                    one.size = None;
                    continue;
                }
                Err(e) => return Err(not_read(&one.path, &e)),
            },
        };
        if !text.ends_with('[') {
            text.push(',');
        }
        text.push_str(entry.trim_end_matches('}'));
        if let Some(data) = data {
            one.size = Some(data.len() as u64);
            text.push_str(",\"data\":\"");
            STANDARD.encode_string(data, &mut text);
            text.push('"');
        }
        text.push('}');
    }
    text.push_str("]}");
    let bytes = not_too_much(&found)?;
    if text.len() > LONGEST {
        return Err(format!("`{WORKSPACE_FOLDER}/` has {} files and folders, more than an invitation sends", found.len()));
    }
    let files = found.iter().filter(|one| one.size.is_some()).count();
    Ok(Sent { text: text.into(), files, bytes })
}

/// Note what is at `path`, and all that is in it. A link does not go: what it
/// leads to may be anywhere. What goes away between the list of its folder and
/// this look is left out, as in [`read`].
fn look(dir: &Path, path: String, found: &mut Vec<Found>) -> Result<(), String> {
    let at = dir.join(&path);
    // a shared file and the workspace itself are at the top: they must be there
    let listed = path.contains('/');
    let is = match fs::symlink_metadata(&at) {
        Ok(is) => is,
        Err(e) if e.kind() == ErrorKind::NotFound && listed => return Ok(()),
        Err(e) => return Err(not_read(&path, &e)),
    };
    let (mode, shown) = (is.mode() & 0o777, shown(&path));
    if is.is_file() {
        found.push(Found { path, mode, size: Some(is.len()) });
        return Ok(());
    }
    if !is.is_dir() || SHARED.contains(&path.as_str()) {
        let what = if is.is_symlink() { "a symbolic link" } else { "not a file" };
        return Err(format!("`{shown}` is {what}, which a new machine cannot be sent: put the file itself there, or take it away"));
    }
    let names = fs::read_dir(&at).and_then(|all| all.map(|entry| Ok(entry?.file_name())).collect::<Result<Vec<_>, _>>());
    let mut names = match names {
        Ok(names) => names,
        Err(e) if e.kind() == ErrorKind::NotFound && listed => return Ok(()),
        Err(e) => return Err(not_read(&path, &e)),
    };
    names.sort();
    found.push(Found { path: path.clone(), mode, size: None });
    for name in names {
        let Some(name) = name.to_str() else {
            return Err(format!("the name of `{shown}/{}` is not text (UTF-8), so it cannot be sent: change it", name.to_string_lossy().escape_debug()));
        };
        look(dir, format!("{path}/{name}"), found)?;
    }
    Ok(())
}

/// The bytes of the files, or a line on what takes the room when they are more
/// than an invitation sends.
fn not_too_much(found: &[Found]) -> Result<u64, String> {
    let bytes = found.iter().filter_map(|one| one.size).sum();
    if bytes <= MOST {
        return Ok(bytes);
    }
    let mut top: BTreeMap<String, u64> = BTreeMap::new();
    for one in found.iter().filter(|one| one.path.starts_with(WORKSPACE_FOLDER)) {
        let entry: Vec<&str> = one.path.split('/').take(2).collect();
        *top.entry(entry.join("/")).or_default() += one.size.unwrap_or(0);
    }
    let mut top: Vec<(String, u64)> = top.into_iter().filter(|(_, bytes)| *bytes > 0).collect();
    top.sort_by_key(|(_, bytes)| Reverse(*bytes));
    let largest: Vec<String> = top.iter().take(3).map(|(path, bytes)| format!("`{}` {}", shown(path), size(*bytes))).collect();
    Err(format!(
        "the files to send are {}, and an invitation sends {} at most. The largest: {}. \
         Take out of `{WORKSPACE_FOLDER}/` what the runtime does not read",
        size(bytes),
        size(MOST),
        largest.join(", ")
    ))
}

/// "212 files, 1.2 MiB".
pub(crate) fn counted(files: usize, bytes: u64) -> String {
    format!("{files} files, {}", size(bytes))
}

fn size(bytes: u64) -> String {
    match bytes {
        0..1024 => format!("{bytes} bytes"),
        1024..0x10_0000 => format!("{} KiB", bytes >> 10),
        _ => format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20)),
    }
}

fn not_read(path: &str, e: &std::io::Error) -> String {
    format!("`{}` cannot be read, so nothing is sent: {e}", shown(path))
}

/// A path as a line can print it.
fn shown(path: &str) -> String {
    path.escape_debug().to_string()
}

/// The files that came, each at a path that a new machine writes.
pub(crate) struct Files(Vec<Came>);

struct Came {
    path: String,
    mode: u32,
    /// None for a folder.
    data: Option<Vec<u8>>,
}

impl Files {
    /// What the text of the other machine has. The error names what is wrong.
    pub(crate) fn of(text: &[u8]) -> Result<Files, String> {
        let all: Value = serde_json::from_slice(text).unwrap_or_default();
        let read = |entry: &Value| {
            let data = match entry.get("data") {
                Some(data) => Some(STANDARD.decode(data.as_str()?).ok()?),
                None => None,
            };
            Some(Came { path: entry["path"].as_str()?.into(), mode: u32::try_from(entry["mode"].as_u64()?).ok()?, data })
        };
        let came: Option<Vec<Came>> = all["files"].as_array().and_then(|all| all.iter().map(read).collect());
        let came = came.ok_or("what the other machine sent is not a list of files")?;
        if let Some(one) = came.iter().find(|one| !is_ours(&one.path, one.data.is_none())) {
            return Err(format!("the other machine sent `{}`, which a new machine does not write", shown(&one.path)));
        }
        let files = Files(came);
        SHARED.iter().try_for_each(|path| files.text(path).map(|_| ()))?;
        Ok(files)
    }

    /// The text of a file that is not in the workspace.
    pub(crate) fn text(&self, path: &str) -> Result<&str, String> {
        let data = self.0.iter().find(|one| one.path == path).and_then(|one| one.data.as_deref());
        data.and_then(|data| std::str::from_utf8(data).ok()).ok_or_else(|| format!("the other machine did not send a text `{path}`"))
    }

    /// Write them all, each with the mode it had. Those that hold passwords are
    /// for their owner alone, whatever they were.
    pub(crate) fn write(&self, new: &New) -> Result<(), String> {
        for Came { path, mode, data } in &self.0 {
            let Some(data) = data else {
                new.make(path)?;
                // its owner writes in it
                new.allow(path, mode & 0o777 | 0o700)?;
                continue;
            };
            let mode = if [CLUSTER_FILE, SETTINGS_FILE].contains(&path.as_str()) { SECRET } else { mode & 0o777 | 0o400 };
            match path == CONTAINERS_FILE {
                true => new.write(path, SECRET, owned(self.text(path)?, new.owner()?).as_bytes())?,
                false => new.write(path, SECRET, data)?,
            }
            new.allow(path, mode)?;
        }
        Ok(())
    }

    /// "212 files, 1.2 MiB".
    pub(crate) fn counted(&self) -> String {
        let files = || self.0.iter().filter_map(|one| one.data.as_ref());
        counted(files().count(), files().map(|data| data.len() as u64).sum())
    }
}

/// Whether a new machine writes what came at `path`: a shared file, at the top
/// of its folder, or what is in the workspace. Each name of a path is one of a
/// file, so that none leaves the folder: not `..`, nor nothing, as before the
/// `/` that begins an absolute one.
fn is_ours(path: &str, folder: bool) -> bool {
    let names: Vec<&str> = path.split('/').collect();
    let inside = names.iter().all(|name| !["", ".", ".."].contains(name) && !name.contains('\0'));
    inside
        && match names[..] {
            [top] if top == WORKSPACE_FOLDER => folder,
            [top] => !folder && SHARED.contains(&top),
            [top, ..] => top == WORKSPACE_FOLDER,
            [] => false,
        }
}

#[cfg(test)]
#[path = "../tests/machines/files.rs"]
mod tests;
