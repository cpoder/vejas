//! What a command of the cluster does to the machine that it runs on: it looks
//! whether its address and its ports can serve, and puts a folder in place.

use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{ErrorKind, Write as _};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::os::unix::fs::{fchown, DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use ring::rand::{SecureRandom as _, SystemRandom};

use super::folder::{CLUSTER_FILE, MACHINE_FOLDER, TOP, WORKSPACE_FOLDER};

/// `N` bytes that nobody can guess.
pub(crate) fn random<const N: usize>() -> Result<[u8; N], String> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| "this machine gives no random bytes")?;
    Ok(bytes)
}

/// What is free, in bytes, on the disk that `dir` is on or will be on.
pub(crate) fn free(dir: &Path) -> Result<u64, String> {
    let there = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
    let there = there.ancestors().find(|folder| folder.exists()).unwrap_or(Path::new("/"));
    let disk = nix::sys::statvfs::statvfs(there).map_err(|e| format!("how much is free on the disk of {} cannot be read: {e}", shown(dir)))?;
    #[allow(clippy::unnecessary_cast, reason = "the two are narrower on some systems")]
    Ok((disk.blocks_available() as u64).saturating_mul(disk.fragment_size() as u64))
}

/// Whether `address` can be that of a machine: the wildcard and the groups are
/// refused.
pub(crate) fn of_one_machine(address: IpAddr) -> Result<(), String> {
    match address.is_unspecified() || address.is_multicast() {
        true => Err(format!("{address} is not the address of one machine: give the one that the others reach this one at")),
        false => Ok(()),
    }
}

/// Whether `address` is one that the internet does not reach: the private
/// networks, those of a provider or of a VPN (100.64/10), the machine itself.
pub(crate) fn private(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            v4.is_private() || v4.is_loopback() || v4.is_link_local() || (a == 100 && (64..128).contains(&b))
        }
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            v6.is_loopback() || first & 0xfe00 == 0xfc00 || first & 0xffc0 == 0xfe80
        }
    }
}

/// Listen on each port of `address` for a moment: the error says which one
/// cannot be. Beside each port, what a person can do when a program has it.
pub(crate) fn can_listen(address: IpAddr, ports: &[(u16, &str)]) -> Result<(), String> {
    let mut held = Vec::new();
    for &(port, otherwise) in ports {
        let at = SocketAddr::new(address, port);
        held.push(TcpListener::bind(at).map_err(|e| match e.kind() {
            ErrorKind::AddrNotAvailable => format!(
                "{address} is not an address of this machine: `ip address` lists them. A container needs `--network host`"
            ),
            ErrorKind::AddrInUse => format!("a program listens on {at} already{otherwise}"),
            _ => format!("{at} cannot be listened on: {e}"),
        })?);
    }
    Ok(())
}

/// A folder's files on their way: they are written in a folder of their own,
/// inside the one they are for, since that one may be a disk of its own (a
/// container's volume). [`New::in_place`] then moves them. Dropped before
/// that, it leaves nothing.
pub(crate) struct New {
    dir: PathBuf,
    /// `dir` was not there.
    made: bool,
    new: PathBuf,
}

/// Its name in the folder. What a command that was cut has left there is
/// written again from nothing.
const NEW: &str = ".cluster.new";
/// Its name once it has everything. From there on, what a command that is cut
/// has not moved yet is moved by the next one ([`New::begin`]).
const WHOLE: &str = ".cluster.whole";

/// Each [`New`] that is not in place yet, and the folder that was made for it.
/// Whoever changes one of them holds this.
static UNFINISHED: Mutex<Vec<(PathBuf, Option<PathBuf>)>> = Mutex::new(Vec::new());

fn unfinished() -> MutexGuard<'static, Vec<(PathBuf, Option<PathBuf>)>> {
    UNFINISHED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A folder is in place: the command has done what it was run for.
static DONE: AtomicBool = AtomicBool::new(false);

/// The command is asked to stop: what it was moving is in place, what it was
/// writing is removed, and it writes nothing more. The program ends after this.
/// Gives whether the folder is in place.
pub(crate) fn stopped() -> bool {
    let unfinished = unfinished();
    for (new, made) in unfinished.iter() {
        removed(new, made.as_deref());
    }
    std::mem::forget(unfinished);
    DONE.load(Ordering::SeqCst)
}

/// Remove the folder `new`, and the one that was `made` for it if it is empty.
fn removed(new: &Path, made: Option<&Path>) {
    let _ = fs::remove_dir_all(new);
    if let Some(dir) = made {
        let _ = fs::remove_dir(dir);
    }
}

impl New {
    /// Begin a folder in `dir`, which is made when it is not there. It is
    /// refused when it has one of the names that it is to be `given`: nothing
    /// that is there is written over.
    pub(crate) fn begin(dir: &Path, given: &[&str]) -> Result<New, String> {
        let shown = shown(dir);
        if there(&dir.join(WHOLE)) {
            moved(&dir.join(WHOLE), dir)?;
            return Err(format!(
                "a command that was cut had the files of a machine ready in {shown}: they are in place now. \
                 Next, in that folder: docker compose up -d"
            ));
        }
        if let Some(name) = [CLUSTER_FILE, MACHINE_FOLDER].iter().find(|name| there(&dir.join(name))) {
            return Err(format!("{shown} is a machine's already, it has `{name}`: give another one with --dir"));
        }
        if let Some(name) = given.iter().find(|name| there(&dir.join(name))) {
            let kind = if *name == WORKSPACE_FOLDER { "folder" } else { "file" };
            return Err(format!("{shown} has a {kind} `{name}`, which stays as it is: give another one with --dir"));
        }
        let (new, made) = (dir.join(NEW), !there(dir));
        let mut unfinished = unfinished();
        unfinished.push((new.clone(), made.then(|| dir.to_path_buf())));
        let begun = fs::create_dir_all(dir)
            .and_then(|()| if there(&new) { fs::remove_dir_all(&new) } else { Ok(()) })
            .and_then(|()| folder(&new, 0o700));
        // the one that is dropped takes it
        drop(unfinished);
        let new = New { dir: dir.to_path_buf(), made, new };
        begun.map_err(|e| format!("{shown} cannot be written in: {e}"))?;
        Ok(new)
    }

    /// The user and the group whose files these are.
    pub(crate) fn owner(&self) -> Result<(u32, u32), String> {
        let of = fs::metadata(&self.new).map_err(|e| self.not_written("", e))?;
        Ok((of.uid(), of.gid()))
    }

    /// An empty folder at `path`. What is the machine's own is its owner's
    /// alone to enter.
    pub(crate) fn make(&self, path: &str) -> Result<(), String> {
        let _mine = unfinished();
        self.folder(path)
    }

    fn folder(&self, path: &str) -> Result<(), String> {
        let mode = if Path::new(path).starts_with(MACHINE_FOLDER) { 0o700 } else { 0o755 };
        folder(&self.new.join(path), mode).map_err(|e| self.not_written(path, e))
    }

    /// Write a file, which has its `mode` from the moment it is made, less what
    /// the umask takes.
    pub(crate) fn write(&self, path: &str, mode: u32, bytes: &[u8]) -> Result<(), String> {
        let _mine = unfinished();
        if let Some((folder, _)) = path.rsplit_once('/') {
            self.folder(folder)?;
        }
        let write = || {
            let mut file = OpenOptions::new().write(true).create_new(true).mode(mode).open(self.new.join(path))?;
            file.write_all(bytes)
        };
        write().map_err(|e| self.not_written(path, e))
    }

    /// Give the file or the folder at `path` this `mode`, whatever the umask.
    pub(crate) fn allow(&self, path: &str, mode: u32) -> Result<(), String> {
        fs::set_permissions(self.new.join(path), Permissions::from_mode(mode)).map_err(|e| self.not_written(path, e))
    }

    fn not_written(&self, path: &str, e: std::io::Error) -> String {
        not_written(&self.dir.join(path), &e)
    }

    /// Move everything to where it goes. A `workspace/` that is there stays as
    /// it is: gives whether one was. Cut at any moment, it leaves nothing in
    /// place, or what the next command in this folder ends.
    pub(crate) fn in_place(self) -> Result<bool, String> {
        synced(&self.new).map_err(|e| self.not_written("", e))?;
        // a command that is asked to stop waits for the moves
        let _mine = unfinished();
        let whole = self.whole()?;
        let kept = moved(&whole, &self.dir).inspect_err(|_| {
            let _ = fs::rename(&whole, &self.new);
        });
        DONE.store(kept.is_ok(), Ordering::SeqCst);
        kept
    }

    /// Give the folder the name that says it has everything.
    fn whole(&self) -> Result<PathBuf, String> {
        let whole = self.dir.join(WHOLE);
        fs::rename(&self.new, &whole).map_err(|e| self.not_written("", e))?;
        Ok(whole)
    }
}

/// Move what the folder `whole` has to its place in `dir`; gives whether a
/// `workspace/` was there, which stays as it is. The file that says a machine is
/// here comes last. What cannot be moved undoes the rest.
fn moved(whole: &Path, dir: &Path) -> Result<bool, String> {
    let (mut done, mut kept) = (Vec::new(), false);
    for name in TOP.into_iter().chain([WORKSPACE_FOLDER, MACHINE_FOLDER, CLUSTER_FILE]) {
        let (from, to) = (whole.join(name), dir.join(name));
        match (there(&from), there(&to)) {
            // a command that was cut had moved it
            (false, _) => continue,
            (true, true) if name == WORKSPACE_FOLDER => {
                kept = true;
                continue;
            }
            _ => {}
        }
        let moved = if there(&to) { Err(ErrorKind::AlreadyExists.into()) } else { fs::rename(&from, &to) };
        if let Err(e) = moved {
            for name in done.into_iter().rev() {
                let _ = fs::rename(dir.join(name), whole.join(name));
            }
            return Err(not_written(&to, &e));
        }
        done.push(name);
    }
    // the names are on the disk too before the command says so
    if let Err(e) = File::open(dir).and_then(|dir| dir.sync_all()) {
        // the files are in place: the command has done what it was run for
        eprintln!("{}", unconfirmed(&e));
    }
    let _ = fs::remove_dir_all(whole);
    Ok(kept)
}

/// All that the folder `path` has is on the disk. The files are synced once
/// they are all written: one at a time, a workspace of thousands takes minutes.
fn synced(path: &Path) -> std::io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        match entry.file_type()?.is_dir() {
            true => synced(&entry.path())?,
            false => File::open(entry.path())?.sync_all()?,
        }
    }
    File::open(path)?.sync_all()
}

/// What is said when the disk does not say that it has the folder's names.
fn unconfirmed(e: &std::io::Error) -> String {
    format!("the disk has not confirmed the files of this folder ({e}): look at it before this machine is stopped")
}

fn not_written(path: &Path, e: &std::io::Error) -> String {
    format!("{} cannot be written, so nothing is: {e}", path.display())
}

impl Drop for New {
    fn drop(&mut self) {
        let mut unfinished = unfinished();
        unfinished.retain(|(new, _)| *new != self.new);
        removed(&self.new, self.made.then_some(&self.dir));
    }
}

/// Give the file at `path` this `text`, with the mode and the owner that it has.
/// It is written beside and takes the name once it is whole: cut at any moment,
/// the command leaves one of the two texts.
pub(crate) fn rewritten(path: &Path, text: &str) -> std::io::Result<()> {
    let mut beside = path.as_os_str().to_owned();
    beside.push(".new");
    // a command that is asked to stop waits for it
    let _mine = unfinished();
    let write = || {
        let is = fs::metadata(path)?;
        // what a command that was cut has left there
        let _ = fs::remove_file(&beside);
        let mut file = OpenOptions::new().write(true).create_new(true).mode(is.mode() & 0o777).open(&beside)?;
        file.write_all(text.as_bytes())?;
        let made = file.metadata()?;
        // root writes in the folder of another
        if (made.uid(), made.gid()) != (is.uid(), is.gid()) {
            fchown(&file, Some(is.uid()), Some(is.gid()))?;
        }
        file.set_permissions(is.permissions())?;
        file.sync_all()?;
        fs::rename(&beside, path)
    };
    write().inspect_err(|_| {
        let _ = fs::remove_file(&beside);
    })?;
    path.parent().map_or(Ok(()), |folder| File::open(folder)?.sync_all())
}

/// A folder as a sentence names it.
pub(crate) fn shown(dir: &Path) -> String {
    match dir.to_str() {
        Some("." | "./") => "this folder".into(),
        _ => dir.display().to_string(),
    }
}

/// Make a folder, and those it is in.
fn folder(path: &Path, mode: u32) -> std::io::Result<()> {
    fs::DirBuilder::new().recursive(true).mode(mode).create(path)
}

/// Something has this name, a link that leads nowhere included.
fn there(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

#[cfg(test)]
#[path = "../tests/machines/here.rs"]
pub(crate) mod tests;
