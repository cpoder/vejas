use super::*;
use crate::machines::folder::TOP;
use crate::machines::here::tests::{mode, Scratch};
use std::os::unix::fs::{symlink, PermissionsExt as _};

const ENV: &str = "# as the first machine wrote it\nVEJAS_IMAGE=registry.lan/vejas:1\nNATS_IMAGE=nats:2\nOWNER=1:1\n";

/// The folder of a machine, with a workspace of a few files.
fn machine(name: &str) -> Scratch {
    let scratch = Scratch::new(name);
    let put = |path: &str, mode: u32, data: &[u8]| {
        let path = scratch.0.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, data).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
    };
    put("compose.yml", 0o644, b"services: {}\n");
    // open to all where it is: it is closed where it goes
    put("cluster.json", 0o644, b"{}\n");
    put("vejas.env", 0o666, b"VEJAS_TOKEN=secret\n");
    put(".env", 0o640, ENV.as_bytes());
    put("machine/nats.conf", 0o600, b"its own\n");
    put("notes.txt", 0o644, b"mine\n");
    put("workspace/flows/copy.vjs", 0o644, b"source \"vx.in.a\"\n");
    put("workspace/connectors/run.sh", 0o755, b"#!/bin/sh\n");
    put("workspace/.git/objects/ab/cd", 0o444, &[0, 255, 10, 13]);
    put("workspace/.secrets", 0o600, b"key\n");
    put("workspace/a name \"with\" {all} é\n", 0o644, b"");
    fs::create_dir_all(scratch.0.join("workspace/packages/none")).unwrap();
    fs::create_dir(scratch.0.join("workspace/private")).unwrap();
    fs::set_permissions(scratch.0.join("workspace/private"), fs::Permissions::from_mode(0o700)).unwrap();
    scratch
}

fn sent(scratch: &Scratch) -> Sent {
    read(&scratch.0).unwrap_or_else(|why| panic!("{why}"))
}

fn refused(scratch: &Scratch) -> String {
    read(&scratch.0).err().expect("it is refused")
}

/// Every path under `dir` with its mode and its bytes, sorted.
fn tree(dir: &Path) -> Vec<(String, u32, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    look(dir, WORKSPACE_FOLDER.into(), &mut found).unwrap();
    let data = |one: &Found| one.size.map(|_| fs::read(dir.join(&one.path)).unwrap());
    found.iter().map(|one| (one.path.clone(), one.mode, data(one))).collect()
}

/// The text of files that came, as the other machine would write it.
fn text(entries: &[Value]) -> Vec<u8> {
    let shared = SHARED.map(|path| json!({"path": path, "mode": 0o644, "data": STANDARD.encode("x")}));
    let all = [&shared[..], entries].concat();
    json!({"files": all}).to_string().into()
}

fn file(path: &str) -> Value {
    json!({"path": path, "mode": 0o644, "data": STANDARD.encode("written")})
}

fn folder(path: &str) -> Value {
    json!({"path": path, "mode": 0o755})
}

#[test]
fn a_new_machine_has_the_files_of_the_first() {
    let first = machine("sent");
    let sent = sent(&first);
    assert_eq!((sent.files, sent.bytes), (9, 70 + ENV.len() as u64));
    let files = Files::of(&sent.text).unwrap_or_else(|why| panic!("{why}"));
    let second = Scratch::new("came");
    let new = New::begin(&second.0, &TOP).unwrap();
    files.write(&new).unwrap();
    new.make("machine").unwrap();
    assert_eq!(second.names(), [".cluster.new"], "nothing is in place yet");
    let owner = new.owner().unwrap();
    assert_eq!(new.in_place(), Ok(false));
    // what is the first machine's own, or a person's, is not sent
    assert_eq!(second.names(), [".env", "cluster.json", "compose.yml", "machine", "vejas.env", "workspace"]);
    assert_eq!(fs::read_dir(second.0.join("machine")).unwrap().count(), 0);
    assert!(tree(&second.0) == tree(&first.0), "the workspace is the same, its modes too");
    assert_eq!(tree(&second.0).len(), 14);
    for (path, wanted) in [("cluster.json", 0o600), ("vejas.env", 0o600), ("compose.yml", 0o644), (".env", 0o640)] {
        assert_eq!(mode(second.0.join(path)), wanted, "{path}");
    }
    let env = fs::read_to_string(second.0.join(".env")).unwrap();
    assert_eq!(env, ENV.replace("OWNER=1:1", &format!("OWNER={}:{}", owner.0, owner.1)), "its images, and its own owner");
    assert_eq!(files.counted(), counted(sent.files, sent.bytes));
}

#[test]
fn what_goes_away_before_it_is_looked_at_is_left_out() {
    let scratch = machine("goes-away");
    let mut found = Vec::new();
    assert_eq!(look(&scratch.0, "workspace/gone".into(), &mut found), Ok(()));
    assert!(found.is_empty());
    // what is at the top of a machine's folder must be there
    let why = look(&scratch.0, "gone".into(), &mut found).unwrap_err();
    assert!(why.starts_with("`gone` cannot be read, so nothing is sent: "), "{why}");
}

#[test]
fn a_link_is_refused_by_its_name() {
    for (path, to) in [
        ("workspace/flows/other.vjs", "copy.vjs"),
        ("workspace/shared", "/srv"),
        ("workspace/.git/gone", "/nonexistent"),
        ("vejas.env", "/etc/hostname"),
        ("workspace", "/srv"),
    ] {
        let scratch = machine("link");
        let at = scratch.0.join(path);
        let _ = if at.is_dir() { fs::remove_dir_all(&at) } else { fs::remove_file(&at) };
        symlink(to, &at).unwrap();
        let why = format!("`{path}` is a symbolic link, which a new machine cannot be sent: put the file itself there, or take it away");
        assert_eq!(refused(&scratch), why);
    }
}

#[test]
fn what_cannot_be_sent_is_named() {
    let scratch = machine("odd");
    let _socket = std::os::unix::net::UnixListener::bind(scratch.0.join("workspace/s")).unwrap();
    assert!(refused(&scratch).starts_with("`workspace/s` is not a file, which a new machine cannot be sent"));
    fs::remove_file(scratch.0.join("workspace/s")).unwrap();
    let name = <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(b"caf\xe9");
    fs::write(scratch.0.join("workspace").join(name), "").unwrap();
    assert!(refused(&scratch).starts_with("the name of `workspace/caf\u{fffd}` is not text (UTF-8)"));
    fs::remove_file(scratch.0.join("workspace").join(name)).unwrap();
    for path in SHARED.into_iter().chain([WORKSPACE_FOLDER]) {
        let aside = scratch.0.join("aside");
        fs::rename(scratch.0.join(path), &aside).unwrap();
        assert!(refused(&scratch).starts_with(&format!("`{path}` cannot be read, so nothing is sent: ")), "{path}");
        fs::rename(&aside, scratch.0.join(path)).unwrap();
    }
    assert!(read(&scratch.0).is_ok());
}

/// A file with nothing in it can say that it is long: none is read before the
/// sizes are known.
#[test]
fn too_much_is_said_with_what_takes_the_room() {
    let scratch = machine("much");
    let long = |path: &str, mib: u64| fs::File::create(scratch.0.join(path)).unwrap().set_len(mib << 20).unwrap();
    long("workspace/.git/pack", 40);
    long("workspace/data.bin", 23);
    assert!(read(&scratch.0).is_ok(), "63 MiB");
    long("workspace/packages/none/big", 5);
    assert_eq!(
        refused(&scratch),
        "the files to send are 68.0 MiB, and an invitation sends 64.0 MiB at most. The largest: \
         `workspace/.git` 40.0 MiB, `workspace/data.bin` 23.0 MiB, `workspace/packages` 5.0 MiB. \
         Take out of `workspace/` what the runtime does not read"
    );
}

/// Whatever the other machine sends, a path that is not one of a machine's
/// files is not written: not beside the folder, nor in it.
#[test]
fn a_path_that_is_not_a_machines_is_refused() {
    let entries = [
        "..", "../x", "/x", "/etc/x", "x", "", ".", "/", "./compose.yml", "compose.yml/", "compose.yml/x", "//compose.yml",
        "workspace/../x", "workspace/../../x", "workspace/a/../../../x", "workspace/..", "workspace/.", "workspace/", "workspace//x",
        "workspace/a/", "workspace/a\0b", "/workspace/x", "Workspace/x", "machine/nats.conf", "machine/data/x", "machine",
        "cluster.json/x", ".cluster.new", ".cluster.whole/compose.yml", "workspace\\x", "compose.yml\0", "docker-compose.yml",
    ];
    let every = entries.into_iter().flat_map(|path| [file(path), folder(path)]);
    // a shared file is a file, and the workspace a folder
    for entry in every.chain([file("workspace"), folder("compose.yml"), folder("cluster.json"), folder(".env")]) {
        let why = Files::of(&text(&[entry.clone()])).err().unwrap_or_else(|| panic!("{entry} is taken"));
        assert!(why.starts_with("the other machine sent `") && why.ends_with("`, which a new machine does not write"), "{why}");
        assert!(!why.contains('\0'), "{why:?}");
    }
    for entry in [folder("workspace"), file("workspace/x"), file("workspace/..."), file("workspace/.git/..x"), file("workspace/a\\..\\b")] {
        assert!(Files::of(&text(&[entry.clone()])).is_ok(), "{entry}");
    }
}

/// Two entries that cannot both be: the folder is not written at all.
#[test]
fn a_file_and_a_folder_of_one_name_leave_nothing() {
    for entries in [
        [file("workspace/a"), file("workspace/a/b")],
        [file("workspace/a/b"), file("workspace/a")],
        [file("workspace/a"), folder("workspace/a")],
        [folder("workspace/a"), file("workspace/a")],
        [file("workspace/a"), file("workspace/a")],
        [folder("workspace"), file("compose.yml")],
    ] {
        let scratch = Scratch::new("both");
        let files = Files::of(&text(&entries)).unwrap_or_else(|why| panic!("{why}"));
        let new = New::begin(&scratch.0.join("node"), &TOP).unwrap();
        let why = files.write(&new).unwrap_err();
        assert!(why.contains("cannot be written, so nothing is: "), "{why}");
        drop(new);
        assert!(scratch.names().is_empty(), "{entries:?} leaves {:?}", scratch.names());
    }
}

#[test]
fn a_text_that_is_not_the_files_is_refused() {
    let list = "what the other machine sent is not a list of files";
    let not_64 = json!({"path": "workspace/x", "mode": 1, "data": "not base64!"});
    let no_mode = json!({"path": "workspace/x", "data": ""});
    let null = json!({"path": "workspace/x", "mode": 1, "data": null});
    for text in [b"".to_vec(), b"[]".to_vec(), b"{\"files\": {}}".to_vec(), text(&[not_64]), text(&[no_mode]), text(&[null]), text(&[json!(1)])] {
        assert_eq!(Files::of(&text).err().unwrap(), list);
    }
    // each of the four is needed
    for path in SHARED {
        let all: Value = serde_json::from_slice(&text(&[])).unwrap();
        let without: Vec<&Value> = all["files"].as_array().unwrap().iter().filter(|one| one["path"] != path).collect();
        let why = Files::of(json!({"files": without}).to_string().as_bytes()).err().unwrap();
        assert_eq!(why, format!("the other machine did not send a text `{path}`"));
    }
    assert!(Files::of(b"{\"files\": []}").is_err());
}

#[test]
fn a_size_is_written_as_a_person_reads_it() {
    for (bytes, written) in [(0, "0 bytes"), (1023, "1023 bytes"), (1024, "1 KiB"), (1 << 20, "1.0 MiB"), (1_258_291, "1.2 MiB"), (MOST, "64.0 MiB")] {
        assert_eq!(size(bytes), written);
    }
}
