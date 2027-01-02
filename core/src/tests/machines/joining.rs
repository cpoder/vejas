use super::*;
use crate::machines::here::tests::Scratch;
use crate::machines::invitation::tests::{invitation, PASSWORD};
use std::fs;
use std::net::TcpListener;

fn join(invitation: &str, dir: PathBuf) -> Join {
    Join { invitation: invitation.into(), address: None, dir }
}

fn free_port(address: &str) -> u16 {
    TcpListener::bind((address, 0)).unwrap().local_addr().unwrap().port()
}

/// What stops the command before it speaks to the other machine, and leaves
/// nothing.
#[test]
fn what_a_new_machine_sees_by_itself() {
    let scratch = Scratch::new("join");
    let node = || scratch.0.join("node");
    let nobody = invitation(&format!("127.0.0.1:{}", free_port("127.0.0.1"))).word();
    let why = join(&nobody[..60], node()).run().unwrap_err();
    assert_eq!(why, "this invitation is not whole: copy it again, up to its last letter");
    let why = join(&nobody, node()).run().unwrap_err();
    assert!(why.contains(", the bus of the machine that invites, cannot be reached (") && why.ends_with(" must be open to this machine"), "{why}");
    assert!(scratch.names().is_empty());
    // a folder that has something of a machine's
    for (name, why) in [("cluster.json", "is a machine's already"), ("workspace", "has a folder `workspace`, which stays as it is"), (".env", "has a file `.env`")] {
        let node = Scratch::new("join-there");
        fs::write(node.0.join(name), "mine").unwrap();
        let said = join(&nobody, node.0.clone()).run().unwrap_err();
        assert!(said.contains(why), "{said}");
        assert_eq!(node.names(), [name]);
    }
    // this machine is the one that invites: its server has the port
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = server.local_addr().unwrap();
    let word = invitation(&at.to_string()).word();
    let why = join(&word, node()).run().unwrap_err();
    assert_eq!(why, "this is the machine that invites: run `join` on the new machine, or give its own address with --address");
    // another machine on whose address a program has the port
    let other = TcpListener::bind(("127.0.0.2", at.port())).unwrap();
    let there = Join { address: Some("127.0.0.2".parse().unwrap()), ..join(&word, node()) };
    let taken = format!(
        "a program listens on {} already. If it is the bus of a machine of the cluster, this is not the new machine; \
         otherwise stop it. Each port is the same on every machine",
        other.local_addr().unwrap()
    );
    assert_eq!(there.run().unwrap_err(), taken);
    let elsewhere = Join { address: Some("203.0.113.5".parse().unwrap()), ..join(&word, node()) };
    assert!(elsewhere.run().unwrap_err().starts_with("203.0.113.5 is not an address of this machine"));
    assert!(scratch.names().is_empty());
}

/// What answers at the address of the invitation and is no bus of the cluster.
#[test]
fn a_way_that_is_no_bus_does_not_show_the_password() {
    use std::io::{Read as _, Write as _};
    let refuses = "INFO {\"server_id\":\"x\",\"version\":\"2.14.11\",\"max_payload\":1048576,\"auth_required\":true}\r\n";
    for (hello, line) in [(refuses, " does not take this invitation: "), ("HTTP/1.1 400 Bad Request\r\n\r\n", " does not answer as a bus: ")] {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let given = invitation(&server.local_addr().unwrap().to_string());
        thread::spawn(move || {
            for way in server.incoming().take(3) {
                let mut way = way.unwrap();
                let _ = way.write_all(hello.as_bytes());
                let _ = way.read(&mut [0; 1024]);
                let _ = way.write_all(b"-ERR 'Authorization Violation'\r\n");
            }
        });
        let why = connect(&given).err().unwrap();
        assert!(why.contains(line), "{why}");
        assert!(!why.contains(PASSWORD) && !why.contains(&given.word()), "{why}");
    }
    let quoted = no_bus("10.0.0.1:4222".parse().unwrap(), &format!("no way to nats://join:{PASSWORD}@10.0.0.1:4222"), PASSWORD);
    assert_eq!(quoted, "10.0.0.1:4222 does not answer as a bus: no way to nats://join:***@10.0.0.1:4222");
}

#[test]
fn a_machine_that_cannot_be_reached_is_named_with_the_ports() {
    let (bus, routes) = (TcpListener::bind("127.0.0.1:0").unwrap(), free_port("127.0.0.1"));
    let ports = Ports { bus: bus.local_addr().unwrap().port(), routes, http: 1 };
    let others = [Machine { name: "m1".into(), address: "127.0.0.1".parse().unwrap() }];
    let why = reaches(&others, ports).unwrap_err();
    assert!(why.starts_with(&format!("this machine cannot reach 127.0.0.1:{routes} of m1 (")), "{why}");
    assert!(why.ends_with(&format!("): the ports {} and {routes} of every machine must be open to the others", ports.bus)), "{why}");
    let _route = TcpListener::bind(("127.0.0.1", routes)).unwrap();
    assert_eq!(reaches(&others, ports), Ok(()));
}

/// The other machine read its clock between the question and the answer: a
/// question that was asked again does not make the clocks differ.
#[test]
fn clocks_that_differ_are_said() {
    for (asked, there, heard, said) in [
        (10_000, 10_000, 10_000, None),
        (10_000, 14_000, 19_000, None),
        (10_000, 21_000, 19_000, None),
        (10_000, 21_001, 19_000, Some(2001)),
        (10_000, 8000, 19_000, None),
        (10_000, 7999, 19_000, Some(-2001)),
        (10_000, 0, 10_001, Some(-10_000)),
    ] {
        assert_eq!(apart(asked, there, heard), said, "{asked} {there} {heard}");
    }
    let other = "10.0.0.1".parse().unwrap();
    assert_eq!(clocks(other, 8400), "the clock of this machine is 8 s behind that of 10.0.0.1: keep the time of every machine by NTP");
    assert_eq!(clocks(other, -8400), "the clock of this machine is 8 s ahead of that of 10.0.0.1: keep the time of every machine by NTP");
}

#[test]
fn what_is_said_once_the_folder_is_there() {
    let me = |address: &str| Machine { name: "m2".into(), address: address.parse().unwrap() };
    let join = join("vj1secret", ".".into());
    let whole = "m2 is in this folder, with 9 files, 1.2 MiB.\n\nNext, in that folder:\n\n  docker compose up -d\n";
    assert_eq!(join.said(&me("10.0.0.2"), "9 files, 1.2 MiB"), whole);
    let trial = join.said(&me("127.0.0.3"), "9 files, 1.2 MiB");
    assert!(trial.contains("\n127.0.0.3 is reached from this machine alone: this is a trial.\n"), "{trial}");
    assert!(!format!("{join:?}").contains("secret"), "{join:?}");
}

#[test]
fn a_disk_with_less_free_than_the_store_is_said() {
    assert_eq!(short_of(40_000_000_000, 40_000_000_000), None);
    assert_eq!(
        short_of(1_200_000_000, 20_000_000_000).unwrap(),
        "The disk of this machine has 1.2 GB free, less than the 20 GB that a server keeps at most: this one keeps what \
         it can, and once its disk is full the cluster counts on the others."
    );
}
