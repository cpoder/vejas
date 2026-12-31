use super::*;
use crate::machines::folder::EMPTY;
use std::os::unix::fs::PermissionsExt as _;

/// A folder of a test, gone at its end.
pub(crate) struct Scratch(pub(crate) PathBuf);

impl Scratch {
    pub(crate) fn new(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("vejas-machine-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }

    /// The names in it, sorted.
    pub(crate) fn names(&self) -> Vec<String> {
        let mut names: Vec<String> =
            fs::read_dir(&self.0).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        names
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn mode(path: PathBuf) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn the_addresses_that_the_internet_does_not_reach() {
    for address in [
        "10.0.0.1", "10.255.255.255", "172.16.0.1", "172.31.255.255", "192.168.1.4", "100.64.0.1", "100.127.255.254",
        "169.254.10.1", "127.0.0.2", "fc00::1", "fdff::1", "fe80::1", "febf::1", "::1",
    ] {
        assert!(private(address.parse().unwrap()), "{address}");
    }
    for address in [
        "9.255.255.255", "11.0.0.1", "172.15.0.1", "172.32.0.1", "192.167.1.1", "192.169.1.1", "100.63.255.255",
        "100.128.0.1", "169.253.0.1", "203.0.113.5", "8.8.8.8", "2001:db8::1", "fbff::1", "fe00::1", "fec0::1", "::2",
        "::ffff:10.0.0.1",
    ] {
        assert!(!private(address.parse().unwrap()), "{address}");
    }
}

#[test]
fn a_port_that_is_taken_is_named_with_the_option_that_gives_another() {
    let free: Vec<TcpListener> = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let [bus, routes, http] = [0, 1, 2].map(|n| free[n].local_addr().unwrap().port());
    drop(free);
    let look = || can_listen("127.0.0.1".parse().unwrap(), Ports { bus, routes, http });
    assert_eq!(look(), Ok(()));
    for (port, option) in [(bus, "--bus-port"), (routes, "--route-port"), (http, "--http-port")] {
        // held here, then let go
        let _held = TcpListener::bind(("127.0.0.1", port)).unwrap();
        let line = format!("a program listens on 127.0.0.1:{port} already: stop it, or give another port with {option}");
        assert_eq!(look(), Err(line));
    }
    assert_eq!(look(), Ok(()));
}

#[test]
fn an_address_of_another_machine_is_refused() {
    let elsewhere = "203.0.113.5".parse().unwrap();
    let why = can_listen(elsewhere, Ports { bus: 4222, routes: 6222, http: 8686 }).unwrap_err();
    assert_eq!(why, "203.0.113.5 is not an address of this machine: `ip address` lists them. A container needs `--network host`");
}

/// A whole folder, on its way in `dir`.
fn whole(dir: &Path) -> New {
    let new = New::begin(dir).unwrap();
    for (path, mode) in [("compose.yml", 0o644), ("vejas.env", 0o600), (".env", 0o644), ("cluster.json", 0o600), ("machine/nats.conf", 0o600)] {
        new.write(path, mode, path.as_bytes()).unwrap();
    }
    for path in EMPTY {
        new.make(path).unwrap();
    }
    new
}

#[test]
fn a_folder_comes_whole_with_the_mode_of_each_file() {
    let scratch = Scratch::new("whole");
    // it is made when it is not there
    let dir = scratch.0.join("a/node");
    let new = whole(&dir);
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1, "nothing is in place before the whole is written");
    assert_eq!(new.owner().unwrap(), (fs::metadata(&dir).unwrap().uid(), fs::metadata(&dir).unwrap().gid()));
    assert_eq!(new.in_place(), Ok(false));
    let node = Scratch(dir.clone());
    assert_eq!(node.names(), [".env", "cluster.json", "compose.yml", "machine", "vejas.env", "workspace"]);
    assert_eq!(fs::read_to_string(dir.join("machine/nats.conf")).unwrap(), "machine/nats.conf");
    for (path, wanted) in [("cluster.json", 0o600), ("vejas.env", 0o600), ("machine/nats.conf", 0o600), ("machine", 0o700), ("machine/data", 0o700)] {
        assert_eq!(mode(dir.join(path)), wanted, "{path}");
    }
    // what holds no secret is read by whom the machine's own rules let
    assert_eq!(mode(dir.join("compose.yml")) | 0o044, 0o644);
    assert!(EMPTY.iter().all(|path| dir.join(path).is_dir()));
}

#[test]
fn a_command_that_does_not_end_leaves_nothing() {
    let scratch = Scratch::new("cut");
    let dir = scratch.0.join("node");
    drop(whole(&dir));
    assert!(scratch.names().is_empty(), "a folder that it made goes too");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("notes.txt"), "mine").unwrap();
    drop(whole(&dir));
    assert_eq!(Scratch(dir.clone()).names(), ["notes.txt"]);
}

/// What a command that was killed had written is written again from nothing.
#[test]
fn what_a_killed_command_left_is_not_kept() {
    let scratch = Scratch::new("killed");
    std::mem::forget(whole(&scratch.0));
    assert_eq!(scratch.names(), [NEW]);
    fs::write(scratch.0.join(NEW).join("compose.yml"), "half").unwrap();
    assert_eq!(whole(&scratch.0).in_place(), Ok(false));
    assert_eq!(scratch.names(), [".env", "cluster.json", "compose.yml", "machine", "vejas.env", "workspace"]);
    assert_eq!(fs::read_to_string(scratch.0.join("compose.yml")).unwrap(), "compose.yml");
}

#[test]
fn a_workspace_that_is_there_stays_as_it_is() {
    let scratch = Scratch::new("kept");
    fs::create_dir_all(scratch.0.join("workspace/flows")).unwrap();
    fs::write(scratch.0.join("workspace/flows/mine.vjs"), "source \"vx.in\"\n").unwrap();
    assert_eq!(whole(&scratch.0).in_place(), Ok(true));
    assert_eq!(fs::read_dir(scratch.0.join("workspace")).unwrap().count(), 1);
    assert_eq!(fs::read_to_string(scratch.0.join("workspace/flows/mine.vjs")).unwrap(), "source \"vx.in\"\n");
}

#[test]
fn nothing_that_is_there_is_written_over() {
    for (name, why) in [
        ("cluster.json", "is a machine's already, it has `cluster.json`: give another one with --dir"),
        ("machine", "is a machine's already, it has `machine`: give another one with --dir"),
        ("compose.yml", "has a file `compose.yml`, which stays as it is: give another one with --dir"),
        ("vejas.env", "has a file `vejas.env`, which stays as it is: give another one with --dir"),
        (".env", "has a file `.env`, which stays as it is: give another one with --dir"),
    ] {
        let scratch = Scratch::new("there");
        fs::write(scratch.0.join(name), "mine").unwrap();
        let refused = New::begin(&scratch.0).err().unwrap();
        assert_eq!(refused, format!("{} {why}", scratch.0.display()));
        assert_eq!(scratch.names(), [name]);
        assert_eq!(fs::read_to_string(scratch.0.join(name)).unwrap(), "mine");
    }
    assert_eq!((shown(Path::new(".")), shown(Path::new("node"))), ("this folder".into(), "node".into()));
}
