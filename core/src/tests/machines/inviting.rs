use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

use super::*;
use crate::machines::folder::{Cluster, Machine, Passwords, Ports};
use crate::machines::here::tests::{mode, Scratch};
use crate::machines::invitation::tests::{invitation, PASSWORD};

fn place(name: &str) -> Place {
    Place { name: name.into(), others: vec![Machine { name: "m1".into(), address: "10.0.0.1".parse().unwrap() }], servers: 3 }
}

#[test]
fn what_is_printed_once_the_invitation_waits() {
    let invitation = invitation("10.0.0.1:4222");
    let word = invitation.word();
    let text = said(&place("m2"), None, &invitation, "registry.lan/vejas:1", Duration::from_secs(900));
    let expected = format!(
        "\
The new machine will be m2. On the new machine, in the folder that will be its own:

  vejas-runtime cluster join {word}

or, without the program:

  docker run --rm --network host --user \"$(id -u):$(id -g)\" -v \"$PWD\":/node -w /node registry.lan/vejas:1 vejas-runtime cluster join {word}

Whoever has this line gets the passwords of the cluster: send it by a private way.
It works once, for 15 minutes. Ctrl+C withdraws it.

"
    );
    assert_eq!(text, expected);
    assert!(!text.contains(PASSWORD), "the password is in the invitation alone");
}

#[test]
fn a_successor_and_what_it_cannot_have_are_said_first() {
    let (only, waits) = (vec!["LABELS".to_string(), "the consumer one of TAXES".to_string()], vec!["ORDERS".to_string()]);
    let lost = Lost { name: "m2", only, waits, short: None };
    let text = said(&place("m4"), Some(&lost), &invitation("10.0.0.1:4222"), "", Duration::from_secs(3600));
    let first: Vec<&str> = text.lines().take(4).collect();
    assert_eq!(
        first,
        [
            "LABELS had its only copy on m2: once m2 is forgotten, it begins again with nothing. If the disk of m2 can be read, start m2 again instead.",
            "The consumer one of TAXES had its only copy on m2: once m2 is forgotten, it begins again with nothing. If the disk of m2 can be read, start m2 again instead.",
            "ORDERS waits for m2: once m2 is forgotten it goes on from the copies that are left, which may lack its last messages. \
             If the disk of m2 can be read, start m2 again instead.",
            "The new machine will be m4, in the place of m2: m2 is forgotten once m4 is there. On the new machine, in the folder that will be its own:",
        ]
    );
    assert!(text.contains("\nIt works once, for 1 hour. "), "{text}");
    // one that is not enough says so, and what comes after it
    let lost = Lost { name: "m3", only: Vec::new(), waits: Vec::new(), short: Some("m3 is forgotten once five machines are up.".into()) };
    let text = said(&place("m6"), Some(&lost), &invitation("10.0.0.1:4222"), "", Duration::from_secs(60));
    assert!(text.starts_with("The new machine will be m6. m3 is forgotten once five machines are up. On the new machine, "), "{text}");
    let back = "m2 is back, so it is not forgotten, and is one machine more. \
                To take it away: `docker compose down` there, then `vejas-runtime cluster forget m2` here";
    assert_eq!(stays("m2"), back);
}

#[test]
fn an_invite_that_is_stopped_says_what_it_leaves() {
    let plain = "stopped: the invitation serves nobody now";
    assert_eq!(stopped(), plain);
    leaves(Some("m2"));
    assert_eq!(stopped(), format!("{plain}. m2 is not forgotten yet: `vejas-runtime cluster status` says what to do"));
    leaves(None);
    assert_eq!(stopped(), plain);
}

#[test]
fn a_time_is_written_as_a_person_says_it() {
    for (minutes, written) in [(1, "1 minute"), (15, "15 minutes"), (60, "1 hour"), (90, "90 minutes"), (120, "2 hours"), (1440, "24 hours")] {
        assert_eq!(lasting(Duration::from_secs(minutes * 60)), written);
    }
}

/// The file of the first machine's server has the list of one that joins before
/// an invitation is made. One that is complete is not written again.
#[test]
fn the_first_machine_has_its_whole_list_before_it_invites() {
    let scratch = Scratch::new("completes");
    let passwords = Passwords { vejas: "v".into(), sys: "s".into(), route: "r".into(), join: "j".into() };
    let cluster = Cluster { name: "vejas".into(), ports: Ports { bus: 4222, routes: 6222, http: 8686 }, passwords, public: false };
    let first = Machine { name: "m1".into(), address: "10.0.0.1".parse().unwrap() };
    fs::create_dir(scratch.0.join("machine")).unwrap();
    for file in cluster.files("write", "read").iter().chain(&cluster.files_of(&first, &[], 1, (1000, 1000))) {
        fs::write(scratch.0.join(file.path), &file.text).unwrap();
    }
    let server = scratch.0.join(SERVER_FILE);
    fs::set_permissions(&server, fs::Permissions::from_mode(0o600)).unwrap();
    let invite = Invite { dir: scratch.0.clone(), instead: None, within: Duration::from_secs(60) };
    let folder = asking::read(&scratch.0).unwrap_or_else(|why| panic!("{why}"));
    // it cannot be written: nothing has its name in the end
    fs::create_dir(scratch.0.join("machine/nats.conf.new")).unwrap();
    let why = invite.completes(&folder).unwrap_err();
    assert!(why.starts_with("the list `routes` of `machine/nats.conf` cannot be completed, which comes before another machine: "), "{why}");
    fs::remove_dir(scratch.0.join("machine/nats.conf.new")).unwrap();
    assert_eq!(fs::read_to_string(&server).unwrap().matches("nats://route:").count(), 1);
    invite.completes(&folder).unwrap();
    let whole = fs::read_to_string(&server).unwrap();
    assert_eq!((whole.matches("nats://route:").count(), mode(server.clone())), (3, 0o600));
    let written = fs::metadata(&server).unwrap().ino();
    invite.completes(&folder).unwrap();
    assert_eq!(fs::metadata(&server).unwrap().ino(), written);
}

/// What stops the command before there is an invitation.
#[test]
fn a_folder_that_is_not_a_machines_invites_nobody() {
    let invite = Invite { dir: "/nonexistent".into(), instead: None, within: Duration::from_secs(60) };
    let why = invite.run().unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
}
