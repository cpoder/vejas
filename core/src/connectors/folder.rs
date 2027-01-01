//! A folder of files, as `file-poll` reads it and `file-out` writes it: its
//! URL, what may be a name in it, the event of one file, and the operations,
//! behind [`Folder`], so that another kind of folder can come beside the one
//! of this machine.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use vejas_connector::clock::iso8601_utc;
use vejas_connector::settings::{setting, Kind, Setting};

use super::{body, Config};
use crate::vjs::charsets::{decode, encode, Charset};

pub(super) const URL: Setting = Setting {
    name: "URL",
    kind: Kind::Text { default: None },
    needed: true,
    about: "the folder: file:///data/in",
};
pub(super) const BODY: Setting = Setting {
    name: "BODY",
    kind: Kind::OneOf { among: &["text", "json", "base64"], default: None },
    needed: true,
    about: "what `body` holds of the file: its text, its JSON document, or the base64 of its bytes",
};
pub(super) const CHARSET: Setting = setting(
    "CHARSET",
    Kind::Text { default: None },
    "the encoding of the file with BODY = \"text\", as decode() and encode() name it; utf-8 when unset",
);

/// The folder that `url` names: what stands after `file://` is the path, as it
/// is written.
pub(super) fn path_of(url: &str) -> Result<PathBuf, String> {
    let Some(rest) = url.strip_prefix("file://") else {
        return Err("URL is a folder of this machine: file:///data/in".into());
    };
    let path = rest.strip_prefix("localhost").filter(|path| path.starts_with('/')).unwrap_or(rest);
    if !path.starts_with('/') {
        return Err("URL has no host, and its path is absolute: three slashes, as in file:///data/in".into());
    }
    if path.contains(['?', '#']) {
        return Err("URL takes no query and no fragment: it is file:// and the path".into());
    }
    let escaped = path.as_bytes().windows(3).any(|w| w[0] == b'%' && w[1].is_ascii_hexdigit() && w[2].is_ascii_hexdigit());
    if escaped {
        return Err("URL is read as it is written, with no percent escapes: write the character itself".into());
    }
    Ok(PathBuf::from(path))
}

/// Whether `name` is one name in a folder: it leads nowhere else.
pub(super) fn one_name(name: &OsStr) -> bool {
    let bytes = name.as_bytes();
    !matches!(bytes, b"" | b"." | b"..") && !bytes.contains(&b'/') && !bytes.contains(&0)
}

/// A place in a folder: a name, in the folder itself or in one folder of it.
#[derive(Clone, Copy)]
pub(super) struct At<'a>(pub Option<&'a OsStr>, pub &'a OsStr);

impl<'a> At<'a> {
    pub(super) fn top(name: &'a (impl AsRef<OsStr> + ?Sized)) -> At<'a> {
        At(None, name.as_ref())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Entry {
    File,
    Folder,
    /// A link, a pipe, a socket, a device.
    Other,
}

/// What a folder says of one of its names, without following a link.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Seen {
    pub entry: Entry,
    pub size: u64,
    /// When it was last written, in nanoseconds since 1970.
    pub modified: i64,
}

impl Seen {
    fn of(metadata: &fs::Metadata) -> Seen {
        let entry = if metadata.is_file() {
            Entry::File
        } else if metadata.is_dir() {
            Entry::Folder
        } else {
            Entry::Other
        };
        let modified = metadata.mtime().saturating_mul(1_000_000_000).saturating_add(metadata.mtime_nsec());
        Seen { entry, size: metadata.len(), modified }
    }
}

/// One folder. A name given to it is one name ([`one_name`]), and a folder of
/// it that a name goes through is a folder and no link: nothing it does
/// reaches past it.
pub(super) trait Folder: Send + Sync {
    /// The names in it, in no order.
    fn list(&self) -> io::Result<Vec<OsString>>;
    /// None when there is nothing of that name.
    fn look(&self, at: At) -> io::Result<Option<Seen>>;
    /// A regular file of it, to read, and what it is as it is opened. A link
    /// is not followed.
    fn open(&self, name: &OsStr) -> io::Result<(Box<dyn Read>, Seen)>;
    /// A new file of it with `bytes`, on the disk when this returns. It fails
    /// when the name is taken.
    fn write_new(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()>;
    /// Give a file another name. What had that name is replaced.
    fn rename(&self, from: At, to: At) -> io::Result<()>;
    fn remove(&self, at: At) -> io::Result<()>;
    /// Make a folder in it, unless it is there.
    fn make_folder(&self, name: &OsStr) -> io::Result<()>;
    /// Whether a folder in it is on another file system, where no file can be
    /// moved to. False when there is none.
    fn apart(&self, name: &OsStr) -> io::Result<bool>;
    /// Have the disk keep the names of the folder as they are.
    fn sync(&self) -> io::Result<()>;
}

/// A folder of this machine.
pub(super) struct Local(pub PathBuf);

impl Local {
    fn path(&self, at: At) -> io::Result<PathBuf> {
        let refused = |name: &OsStr| io::Error::new(io::ErrorKind::InvalidInput, format!("{name:?} is no name in a folder"));
        let mut path = self.0.clone();
        if let Some(folder) = at.0 {
            if !one_name(folder) {
                return Err(refused(folder));
            }
            path.push(folder);
            match fs::symlink_metadata(&path) {
                Ok(metadata) if !metadata.is_dir() => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotADirectory,
                        format!("{folder:?} is no folder: a link is not followed"),
                    ))
                }
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        if !one_name(at.1) {
            return Err(refused(at.1));
        }
        path.push(at.1);
        Ok(path)
    }
}

fn nothing_there<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl Folder for Local {
    fn list(&self) -> io::Result<Vec<OsString>> {
        fs::read_dir(&self.0)?.map(|entry| entry.map(|entry| entry.file_name())).collect()
    }

    fn look(&self, at: At) -> io::Result<Option<Seen>> {
        Ok(nothing_there(fs::symlink_metadata(self.path(at)?))?.map(|metadata| Seen::of(&metadata)))
    }

    fn open(&self, name: &OsStr) -> io::Result<(Box<dyn Read>, Seen)> {
        // O_NONBLOCK: a pipe that took the file's place does not hold the open
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.path(At::top(name))?)?;
        let seen = Seen::of(&file.metadata()?);
        if seen.entry != Entry::File {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no regular file"));
        }
        Ok((Box::new(file), seen))
    }

    fn write_new(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(At::top(name))?;
        let mut file = fs::OpenOptions::new().write(true).create_new(true).custom_flags(libc::O_NOFOLLOW).open(&path)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        if written.is_err() {
            // a part of the file is of no use, and takes room on a full disk
            let _ = fs::remove_file(&path);
        }
        written
    }

    fn rename(&self, from: At, to: At) -> io::Result<()> {
        fs::rename(self.path(from)?, self.path(to)?)
    }

    fn remove(&self, at: At) -> io::Result<()> {
        fs::remove_file(self.path(at)?)
    }

    fn make_folder(&self, name: &OsStr) -> io::Result<()> {
        let path = self.path(At::top(name))?;
        match fs::create_dir(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && fs::symlink_metadata(&path)?.is_dir() => Ok(()),
            made => made,
        }
    }

    fn apart(&self, name: &OsStr) -> io::Result<bool> {
        let path = self.path(At::top(name))?;
        match nothing_there(fs::symlink_metadata(path))? {
            Some(inner) if inner.is_dir() => other_file_system(&self.0, &inner),
            _ => Ok(false),
        }
    }

    fn sync(&self) -> io::Result<()> {
        fs::File::open(&self.0)?.sync_all()
    }
}

fn other_file_system(folder: &Path, inner: &fs::Metadata) -> io::Result<bool> {
    Ok(fs::metadata(folder)?.dev() != inner.dev())
}

/// The first 32 hex digits of the sha256 of `bytes`.
pub(super) fn digest(bytes: &[u8]) -> String {
    let hash = ring::digest::digest(&ring::digest::SHA256, bytes);
    hash.as_ref().iter().take(16).map(|byte| format!("{byte:02x}")).collect()
}

/// Whether a file can be made in the folder, by making one and removing it.
pub(super) fn writable(folder: &dyn Folder) -> Result<(), String> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let name = OsString::from(format!(".vejas-{}-{nanos}", std::process::id()));
    folder
        .write_new(&name, b"")
        .and_then(|()| folder.remove(At::top(&name)))
        .map_err(|e| format!("the folder cannot be written: {e}"))
}

/// What is said of a folder to move files to that is on another file system.
pub(super) fn on_another_file_system(name: &str) -> String {
    format!(
        "the folder {name:?} is on another file system than the one that is read: a file is moved there by renaming it, \
         which cannot cross file systems, and a copy can be cut short"
    )
}

/// How the content of a file stands in `body`.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Way {
    Text(Charset),
    Json,
    Base64,
}

impl Way {
    pub(super) fn of(config: &Config) -> Result<Way, String> {
        let way = config.need("BODY")?;
        let charset = config.str("CHARSET");
        if way != "text" && charset.is_some() {
            return Err(format!("CHARSET goes with BODY = \"text\", and BODY is {way:?}"));
        }
        Ok(match way.as_str() {
            "json" => Way::Json,
            "base64" => Way::Base64,
            _ => {
                let name = charset.unwrap_or_else(|| "utf-8".into());
                Way::Text(Charset::named(&name).ok_or_else(|| {
                    format!("CHARSET {name:?} is no encoding that decode() and encode() know, as utf-8 or windows-1252")
                })?)
            }
        })
    }

    /// `body`, of the bytes of a file.
    pub(super) fn body_of(self, bytes: &[u8]) -> Result<Value, String> {
        match self {
            Way::Text(charset) => decode(bytes, charset, &mut |_| Ok(()))?
                .map(Value::String)
                .map_err(|why| why.told(charset, false)),
            Way::Json => {
                let bytes = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
                serde_json::from_slice(bytes).map_err(|why| format!("BODY is \"json\", and the file is no JSON: {why}"))
            }
            Way::Base64 => Ok(base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes).into()),
        }
    }

    /// The bytes of the file that `body` says.
    pub(super) fn bytes_of(self, body: &Value) -> Result<Vec<u8>, String> {
        match self {
            Way::Json => serde_json::to_vec(body).map_err(|why| why.to_string()),
            Way::Base64 => body::bytes("base64", "body", body),
            Way::Text(charset) => {
                let Value::String(text) = body else {
                    return Err("BODY is \"text\", and body is no text".into());
                };
                encode(text, charset, &mut |_| Ok(()))?
                    .map_err(|(c, at)| format!("CHARSET has no character U+{:04X}, here character {at} of body", u32::from(c)))
            }
        }
    }
}

/// A time as the event says it, to the millisecond.
fn time_shown(nanos: i64) -> String {
    let nanos = u64::try_from(nanos).unwrap_or(0);
    let seconds = iso8601_utc(nanos / 1_000_000_000);
    format!("{}.{:03}Z", seconds.trim_end_matches('Z'), nanos % 1_000_000_000 / 1_000_000)
}

/// The event of one file, as `file-poll` publishes it.
pub(super) fn event(name: &str, seen: Seen, body: Value) -> Vec<u8> {
    json!({"name": name, "size": seen.size, "modified": time_shown(seen.modified), "body": body}).to_string().into_bytes()
}

/// The name and the body of an event, as `file-out` reads it; the rest of it
/// is not looked at.
pub(super) fn read_event(data: &[u8]) -> Result<(String, Value), String> {
    let mut event: Value = serde_json::from_slice(data).map_err(|_| "the message is no JSON".to_string())?;
    let name = match event.get("name") {
        Some(Value::String(name)) => name.clone(),
        Some(_) => return Err("the message's name is no text".into()),
        None => return Err("the message has no name".into()),
    };
    let body = event.as_object_mut().and_then(|event| event.remove("body")).ok_or("the message has no body")?;
    Ok((name, body))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// A folder of a test's own, removed with it.
    pub(crate) struct Temp(pub PathBuf);

    impl Temp {
        pub(crate) fn new() -> Temp {
            Temp::under(&std::env::temp_dir())
        }

        pub(crate) fn under(base: &Path) -> Temp {
            static MADE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let nth = MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = base.join(format!("vejas-files-{}-{nth}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Temp(path)
        }

        pub(crate) fn url(&self) -> String {
            format!("file://{}", self.0.display())
        }

        pub(crate) fn write(&self, name: &str, bytes: impl AsRef<[u8]>) {
            fs::write(self.0.join(name), bytes).unwrap();
        }

        pub(crate) fn read(&self, name: &str) -> Option<Vec<u8>> {
            fs::read(self.0.join(name)).ok()
        }

        /// Every name in it, sorted.
        pub(crate) fn names(&self) -> Vec<String> {
            let mut names: Vec<String> =
                Local(self.0.clone()).list().unwrap().into_iter().map(|name| name.to_string_lossy().into_owned()).collect();
            names.sort();
            names
        }
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_url_is_file_and_an_absolute_path_as_written() {
        assert_eq!(path_of("file:///data/in").unwrap(), Path::new("/data/in"));
        assert_eq!(path_of("file://localhost/data/in").unwrap(), Path::new("/data/in"));
        assert_eq!(path_of("file:///data/100% in/é").unwrap(), Path::new("/data/100% in/é"));
        for (url, says) in [
            ("file://data/in", "three slashes"),
            ("file://localhost", "three slashes"),
            ("file://user:secret@host/in", "three slashes"),
            ("file://", "three slashes"),
            ("/data/in", "file:///data/in"),
            ("sftp://u@h/in", "file:///data/in"),
            ("file:///in?x=1", "no query"),
            ("file:///in#a", "no fragment"),
            ("file:///my%20in", "write the character itself"),
        ] {
            let why = path_of(url).unwrap_err();
            assert!(why.contains(says) && !why.contains("secret"), "{url}: {why}");
        }
    }

    #[test]
    fn no_name_leads_out_of_the_folder() {
        let (temp, outside) = (Temp::new(), Temp::new());
        outside.write("kept", "kept");
        fs::create_dir(temp.0.join("in")).unwrap();
        let folder = Local(temp.0.join("in"));
        temp.write("in/a", "a");
        for name in ["", ".", "..", "../x", "a/b", "/etc/passwd", "a\0b"] {
            let name = OsStr::new(name);
            assert!(!one_name(name), "{name:?}");
            assert!(folder.look(At::top(name)).is_err(), "{name:?}");
            assert!(folder.open(name).is_err(), "{name:?}");
            assert!(folder.write_new(name, b"x").is_err(), "{name:?}");
            assert!(folder.remove(At::top(name)).is_err(), "{name:?}");
            assert!(folder.make_folder(name).is_err(), "{name:?}");
            assert!(folder.rename(At::top("a"), At::top(name)).is_err(), "{name:?}");
            assert!(folder.rename(At(Some(name), OsStr::new("a")), At::top("b")).is_err(), "{name:?}");
        }
        // a link is neither read, nor written through, nor gone into
        std::os::unix::fs::symlink(outside.0.join("kept"), temp.0.join("in/link")).unwrap();
        std::os::unix::fs::symlink(&outside.0, temp.0.join("in/done")).unwrap();
        assert_eq!(folder.look(At::top("link")).unwrap().unwrap().entry, Entry::Other);
        assert!(folder.open(OsStr::new("link")).is_err());
        assert!(folder.write_new(OsStr::new("link"), b"x").is_err());
        assert!(folder.make_folder(OsStr::new("done")).is_err());
        assert!(folder.rename(At::top("a"), At(Some(OsStr::new("done")), OsStr::new("a"))).is_err());
        assert!(folder.look(At(Some(OsStr::new("done")), OsStr::new("kept"))).is_err());
        assert_eq!(outside.names(), ["kept"]);
        assert_eq!(outside.read("kept").unwrap(), b"kept");
    }

    #[test]
    fn a_folder_on_another_file_system_is_told_apart() {
        let temp = Temp::new();
        fs::create_dir(temp.0.join("done")).unwrap();
        assert!(!Local(temp.0.clone()).apart(OsStr::new("done")).unwrap());
        assert!(!Local(temp.0.clone()).apart(OsStr::new("missing")).unwrap());
        let shm = Path::new("/dev/shm");
        let device = |path: &Path| fs::metadata(path).map(|m| m.dev()).ok();
        if device(shm).is_none() || device(shm) == device(&temp.0) {
            eprintln!("skipped: /dev/shm and the temporary folder are on the same file system, or one is missing");
            return;
        }
        let far = Temp::under(shm);
        assert!(other_file_system(&temp.0, &fs::metadata(&far.0).unwrap()).unwrap());
        // what the rename across them says is what this is read from
        temp.write("a", "a");
        let why = fs::rename(temp.0.join("a"), far.0.join("a")).unwrap_err();
        assert_eq!(why.raw_os_error(), Some(libc::EXDEV));
    }

    #[test]
    fn body_says_the_file_as_the_setting_says() {
        let text = Way::Text(Charset::Utf8);
        assert_eq!(text.body_of("\u{feff}é;1\r\n".as_bytes()).unwrap(), json!("é;1\r\n"));
        assert_eq!(text.bytes_of(&json!("é;1\r\n")).unwrap(), "é;1\r\n".as_bytes());
        assert!(text.body_of(b"\xff").unwrap_err().contains("utf-8"));
        assert!(text.bytes_of(&json!(1)).is_err());
        let latin = Way::Text(Charset::Latin1);
        assert_eq!(latin.body_of(b"caf\xe9").unwrap(), json!("café"));
        assert_eq!(latin.bytes_of(&json!("café")).unwrap(), b"caf\xe9");
        assert!(latin.bytes_of(&json!("1 €")).unwrap_err().contains("U+20AC"));
        assert_eq!(Way::Json.body_of(b"\xef\xbb\xbf{\"a\": 1}\n").unwrap(), json!({"a": 1}));
        assert!(Way::Json.body_of(b"a;b").unwrap_err().contains("no JSON"));
        assert_eq!(Way::Json.bytes_of(&json!({"a": 1})).unwrap(), br#"{"a":1}"#);
        assert_eq!(Way::Base64.body_of(&[0, 255, 254]).unwrap(), json!("AP/+"));
        assert_eq!(Way::Base64.bytes_of(&json!("AP/+")).unwrap(), [0, 255, 254]);
        assert!(Way::Base64.bytes_of(&json!("**")).is_err());
        let way = |settings: Value| Way::of(&Config(settings.as_object().unwrap().clone()));
        assert_eq!(way(json!({"BODY": "text"})), Ok(Way::Text(Charset::Utf8)));
        assert_eq!(way(json!({"BODY": "text", "CHARSET": "Windows-1252"})), Ok(Way::Text(Charset::Windows1252)));
        assert!(way(json!({"BODY": "text", "CHARSET": "ebcdic"})).is_err());
        assert!(way(json!({"BODY": "json", "CHARSET": "utf-8"})).is_err());
        assert!(way(json!({})).is_err());
    }

    #[test]
    fn the_event_of_a_file_is_read_back() {
        let seen = Seen { entry: Entry::File, size: 3, modified: 1_798_798_500_123_456_789 };
        let bytes = event("a \"b\".csv", seen, json!("x;y"));
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value, json!({"name": "a \"b\".csv", "size": 3, "modified": "2027-01-01T10:15:00.123Z", "body": "x;y"}));
        assert_eq!(read_event(&bytes).unwrap(), ("a \"b\".csv".to_string(), json!("x;y")));
        assert_eq!(read_event(br#"{"name": "n", "body": null}"#).unwrap().1, Value::Null);
        for (message, says) in [
            ("a;b", "no JSON"),
            ("[1]", "no name"),
            (r#"{"body": 1}"#, "no name"),
            (r#"{"name": 1, "body": 1}"#, "no text"),
            (r#"{"name": "n"}"#, "no body"),
        ] {
            assert!(read_event(message.as_bytes()).unwrap_err().contains(says), "{message}");
        }
    }
}
