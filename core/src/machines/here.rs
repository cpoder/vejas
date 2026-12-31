//! What a command of the cluster does to the machine that it runs on: it looks
//! whether its address and its ports can serve, and puts a folder in place.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use super::folder::{Ports, CLUSTER_FILE, MACHINE_FOLDER, TOP, WORKSPACE_FOLDER};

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
/// cannot be, and with which option another is given.
pub(crate) fn can_listen(address: IpAddr, ports: Ports) -> Result<(), String> {
    let mut held = Vec::new();
    for (port, option) in [(ports.bus, "--bus-port"), (ports.routes, "--route-port"), (ports.http, "--http-port")] {
        let at = SocketAddr::new(address, port);
        held.push(TcpListener::bind(at).map_err(|e| match e.kind() {
            ErrorKind::AddrNotAvailable => format!(
                "{address} is not an address of this machine: `ip address` lists them. A container needs `--network host`"
            ),
            ErrorKind::AddrInUse => {
                format!("a program listens on {at} already: stop it, or give another port with {option}")
            }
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

impl New {
    /// Begin a folder in `dir`, which is made when it is not there. It is
    /// refused when it has a file that a machine's folder has: nothing that is
    /// there is written over.
    pub(crate) fn begin(dir: &Path) -> Result<New, String> {
        let shown = shown(dir);
        if let Some(name) = [CLUSTER_FILE, MACHINE_FOLDER].iter().find(|name| there(&dir.join(name))) {
            return Err(format!("{shown} is a machine's already, it has `{name}`: give another one with --dir"));
        }
        if let Some(name) = TOP.iter().find(|name| there(&dir.join(name))) {
            return Err(format!("{shown} has a file `{name}`, which stays as it is: give another one with --dir"));
        }
        let made = !there(dir);
        let failed = |e: std::io::Error| format!("{shown} cannot be written in: {e}");
        fs::create_dir_all(dir).map_err(failed)?;
        let new = New { dir: dir.to_path_buf(), made, new: dir.join(NEW) };
        if there(&new.new) {
            fs::remove_dir_all(&new.new).map_err(failed)?;
        }
        folder(&new.new, 0o700).map_err(failed)?;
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
        let mode = if Path::new(path).starts_with(MACHINE_FOLDER) { 0o700 } else { 0o755 };
        folder(&self.new.join(path), mode).map_err(|e| self.not_written(path, e))
    }

    /// Write a file, which has its `mode` from the moment it is made.
    pub(crate) fn write(&self, path: &str, mode: u32, bytes: &[u8]) -> Result<(), String> {
        if let Some((folder, _)) = path.rsplit_once('/') {
            self.make(folder)?;
        }
        let write = || {
            let mut file = OpenOptions::new().write(true).create_new(true).mode(mode).open(self.new.join(path))?;
            file.write_all(bytes)?;
            file.sync_all()
        };
        write().map_err(|e| self.not_written(path, e))
    }

    fn not_written(&self, path: &str, e: std::io::Error) -> String {
        format!("{} cannot be written, so nothing is: {e}", self.dir.join(path).display())
    }

    /// Move everything to where it goes. A `workspace/` that is there stays as
    /// it is: gives whether one was. The file that says a machine is here comes
    /// last.
    pub(crate) fn in_place(self) -> Result<bool, String> {
        let mut moved: Vec<PathBuf> = Vec::new();
        let mut kept = false;
        for name in TOP.into_iter().chain([WORKSPACE_FOLDER, MACHINE_FOLDER, CLUSTER_FILE]) {
            let (from, to) = (self.new.join(name), self.dir.join(name));
            if name == WORKSPACE_FOLDER && there(&to) {
                kept = true;
                continue;
            }
            if let Err(e) = fs::rename(&from, &to) {
                for path in moved {
                    let _ = if path.is_dir() { fs::remove_dir_all(path) } else { fs::remove_file(path) };
                }
                return Err(self.not_written(name, e));
            }
            moved.push(to);
        }
        // the names are on the disk too before the command says so
        File::open(&self.dir).and_then(|dir| dir.sync_all()).map_err(|e| format!("{}: {e}", shown(&self.dir)))?;
        Ok(kept)
    }
}

impl Drop for New {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.new);
        if self.made {
            // it goes only if it is empty
            let _ = fs::remove_dir(&self.dir);
        }
    }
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
