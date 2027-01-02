use super::*;
use crate::machines::here::tests::Scratch;
use std::fs;
use std::net::{SocketAddr, TcpListener};

fn asks(arguments: &[&str]) -> Result<Asked, String> {
    asked(&arguments.iter().map(OsString::from).collect::<Vec<_>>())
}

fn init(address: &str) -> Init {
    Init {
        address: address.parse().unwrap(),
        name: "vejas".into(),
        dir: ".".into(),
        ports: Ports { bus: 4222, routes: 6222, http: 8686 },
        store: None,
        public: false,
    }
}

#[test]
fn an_option_that_is_not_given_has_the_value_of_the_table() {
    assert_eq!(asks(&["init", "10.0.0.1"]), Ok(Asked::Init(init("10.0.0.1"))));
    assert_eq!(asks(&["init", "fd00::1"]), Ok(Asked::Init(init("fd00::1"))));
}

#[test]
fn the_options_come_in_any_order_and_in_both_writings() {
    let all = Init {
        name: "north".into(),
        dir: "/srv/node 1".into(),
        ports: Ports { bus: 1, routes: 2, http: 65535 },
        public: true,
        ..init("10.0.0.1")
    };
    let apart = [
        "init", "--name", "north", "--dir", "/srv/node 1", "10.0.0.1", "--bus-port", "1", "--route-port", "2", "--http-port",
        "65535", "--clear-on-a-public-network",
    ];
    assert_eq!(asks(&apart), Ok(Asked::Init(all)));
    let together = asks(&["init", "--dir=a=b", "--bus-port=1", "10.0.0.1"]);
    let given = Init { dir: "a=b".into(), ports: Ports { bus: 1, ..init("10.0.0.1").ports }, ..init("10.0.0.1") };
    assert_eq!(together, Ok(Asked::Init(given)));
}

#[test]
fn what_is_not_understood_is_said_with_the_closest_there_is() {
    for (writing, line) in [
        (&[][..], "a command is missing after `vejas-runtime cluster`"),
        (&["inti", "10.0.0.1"], "`inti` is no command of `vejas-runtime cluster`; did you mean `init`?"),
        (&["remove", "m2"], "`remove` is no command of `vejas-runtime cluster`"),
        (&["--dir", "."], "`--dir` is no option of `vejas-runtime cluster`"),
        (&["init"], "an argument is missing: the command is `vejas-runtime cluster init <address>`"),
        (&["init", "--dir", "a"], "an argument is missing: the command is `vejas-runtime cluster init <address>`"),
        (&["init", "10.0.0.1", "10.0.0.2"], "`10.0.0.2` is one argument too many: the command is `vejas-runtime cluster init <address>`"),
        (&["init", "10.0.0.1", "--dri", "a"], "`--dri` is no option of `cluster init`; did you mean `--dir`?"),
        (&["init", "10.0.0.1", "--bus_port=1"], "`--bus_port` is no option of `cluster init`; did you mean `--bus-port`?"),
        (&["init", "10.0.0.1", "--port", "1"], "`--port` is no option of `cluster init`"),
        (&["init", "10.0.0.1", "--dir"], "`--dir` has no value: it is written `--dir <dir>`"),
        (&["init", "10.0.0.1", "--dir", "a", "--dir=b"], "`--dir` is given twice"),
        (&["init", "10.0.0.1", "--clear-on-a-public-network=yes"], "`--clear-on-a-public-network` takes no value"),
        (&["init", "10.0.0.1", "--bus-port", "0"], "`--bus-port 0`: a port is a number from 1 to 65535"),
        (&["init", "10.0.0.1", "--http-port=65536"], "`--http-port 65536`: a port is a number from 1 to 65535"),
        (&["init", "10.0.0.1", "--route-port", "nats"], "`--route-port nats`: a port is a number from 1 to 65535"),
        (&["init", "db1"], "`db1` is not an IP address: give the one that the other machines reach this one at"),
        (&["init", "10.0.0.1:4222"], "`10.0.0.1:4222` is not an IP address: give the one that the other machines reach this one at"),
        (&["init", "10.0.0.0/24"], "`10.0.0.0/24` is not an IP address: give the one that the other machines reach this one at"),
    ] {
        assert_eq!(asks(writing), Err(line.to_string()), "{writing:?}");
    }
}

#[test]
fn help_is_given_wherever_it_is_asked() {
    for writing in [&["help"][..], &["--help"], &["-h"], &["init", "--help"], &["init", "10.0.0.1", "-h"]] {
        assert_eq!(asks(writing), Ok(Asked::Help), "{writing:?}");
    }
    let usage = usage();
    for row in TABLE {
        let lines = |what: &str| usage.lines().filter(|line| line.trim_start().starts_with(what)).count();
        assert_eq!(lines(&format!("{}  ", row.written())), 1, "{} in:\n{usage}", row.name);
        for choice in row.options {
            assert!(lines(&format!("{}  ", choice.written())) >= 1, "{} in:\n{usage}", choice.name);
        }
    }
    assert!(usage.lines().all(|line| line.len() <= 100), "{usage}");
}

/// A machine that a cluster cannot have is refused before anything is written.
#[test]
fn what_cannot_be_the_first_machine_is_refused() {
    let public = "is not an address of a private network, and the machines of a cluster speak to each other in clear. \
                  Give a private one, that of a VPN for instance, or add --clear-on-a-public-network";
    let one = "is not the address of one machine: give the one that the others reach this one at";
    for (address, why) in [("203.0.113.5", public), ("2001:db8::1", public), ("0.0.0.0", one), ("::", one), ("224.0.0.1", one)] {
        assert_eq!(init(address).may_be(), Err(format!("{address} {why}")));
    }
    assert_eq!(Init { public: true, ..init("203.0.113.5") }.may_be(), Ok(()));
    assert!(Init { public: true, ..init("0.0.0.0") }.may_be().is_err());
    for name in ["", "a b", "a\"b", "a\nb", "é", &"a".repeat(65)] {
        let why = format!("`{name}` cannot name a cluster: a name has letters, digits, `-`, `_` and `.`, 64 at most");
        assert_eq!(Init { name: name.into(), ..init("10.0.0.1") }.may_be(), Err(why));
    }
    for name in ["a", "north-1", "eu_west.2", &"a".repeat(64)] {
        assert_eq!(Init { name: name.into(), ..init("10.0.0.1") }.may_be(), Ok(()), "{name}");
    }
    for (bus, routes, http) in [(1, 1, 2), (1, 2, 1), (2, 1, 1)] {
        let why = format!("the bus, its servers and the runtime each have a port of their own, not {bus}, {routes} and {http}");
        assert_eq!(Init { ports: Ports { bus, routes, http }, ..init("10.0.0.1") }.may_be(), Err(why));
    }
}

#[test]
fn what_is_said_once_the_folder_is_there() {
    let expected = "\
m1, the first machine of the cluster vejas, is in this folder:

  compose.yml    its two containers, the bus and the runtime
  .env           their images, and whose files these are
  vejas.env      the settings of the runtime: add yours
  cluster.json   the cluster's name, ports and passwords: keep it to yourself
  machine/       the server's configuration, this machine's address, its data
  workspace/     your flows, connectors, services, packages and detects

The panel: http://10.0.0.1:8686/, with the token VEJAS_TOKEN of vejas.env
Nothing runs before the three machines are there: each stream has a copy on each.
Each server of the bus keeps 40 GB at most (--store): the other machines need as much disk free.

Next, in that folder:

  docker compose up -d
";
    assert_eq!(init("10.0.0.1").said(false, 40_000_000_000), expected);
    let own = "your flows, connectors, services, packages and detects";
    assert_eq!(init("10.0.0.1").said(true, 40_000_000_000), expected.replace(own, "yours, as it was"));
    let trial = "\n\n127.0.0.2 is reached from this machine alone: this is a trial.\n\nThe panel";
    assert_eq!(init("127.0.0.2").said(false, 40_000_000_000), expected.replace("10.0.0.1", "127.0.0.2").replacen("\n\nThe panel", trial, 1));
}

/// Three ports that nobody has now.
fn free_ports(address: IpAddr) -> Ports {
    let held: Vec<TcpListener> = (0..3).map(|_| TcpListener::bind(SocketAddr::new(address, 0)).unwrap()).collect();
    let port = |n: usize| held[n].local_addr().unwrap().port();
    Ports { bus: port(0), routes: port(1), http: port(2) }
}

/// The command as a person runs it: the folder is there, each password and
/// each token its own, and none of them in what is printed.
#[test]
fn init_writes_the_folder_of_a_machine() {
    let scratch = Scratch::new("init");
    let first = init("127.0.0.1");
    let first = Init { dir: scratch.0.join("node"), ports: free_ports(first.address), ..first };
    assert_eq!(first.run(), Ok(0));
    let text = |path: &str| fs::read_to_string(first.dir.join(path)).unwrap();
    let cluster = Cluster::read(&text("cluster.json")).unwrap_or_else(|why| panic!("{why}"));
    assert_eq!((cluster.name.as_str(), cluster.ports), ("vejas", first.ports));
    let Passwords { vejas, sys, route, join } = &cluster.passwords;
    let settings = text("vejas.env");
    let set = |name: &str| settings.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix('=')).unwrap().to_string();
    let secrets = [vejas.clone(), sys.clone(), route.clone(), join.clone(), set("VEJAS_TOKEN"), set("VEJAS_READ_TOKEN")];
    assert_eq!(secrets.each_ref().map(|secret| secret.len()), [43, 43, 43, 22, 43, 43]);
    assert_eq!(std::collections::HashSet::from(secrets.clone()).len(), 6, "each its own");
    assert!(secrets.iter().all(|secret| !first.said(false, 40_000_000_000).contains(secret.as_str())));
    assert!(text("machine/machine.env").contains(&format!("NATS_URL=nats://vejas:{vejas}@127.0.0.1:{}\n", first.ports.bus)));
    assert!(text("machine/nats.conf").contains(&format!("password: \"{join}\"")));
    let owner = std::os::unix::fs::MetadataExt::uid(&fs::metadata(&first.dir).unwrap());
    assert!(text(".env").contains(&format!("\nOWNER={owner}:")));
    // a machine is forgotten by the others
    let why = Forget { name: "m1".into(), dir: first.dir.clone(), only_copies: true }.run().unwrap_err();
    assert_eq!(why, "m1 is the machine of this folder. `docker compose down` here, then `vejas-runtime cluster forget m1` on another one");
    // a second time, the folder is a machine's
    let again = first.run().unwrap_err();
    assert_eq!(again, format!("{} is a machine's already, it has `cluster.json`: give another one with --dir", first.dir.display()));
}

/// The book's page has a line for each command and each option of the table.
#[test]
fn the_book_lists_the_commands_and_their_options() {
    let book = include_str!("../../../../docs/book/src/reference/command-line.md");
    let page = book.split_once("\n## A cluster of three machines\n").expect("the section").1;
    let page = page.split_once("\n## ").map_or(page, |(section, _)| section);
    let listed: Vec<&str> = page.lines().filter_map(|line| line.strip_prefix("| `")?.split_once("` | ").map(|(name, _)| name)).collect();
    let written: Vec<String> =
        TABLE.iter().flat_map(|row| [row.written()].into_iter().chain(row.options.iter().map(Choice::written))).collect();
    assert_eq!(listed, written, "docs/book/src/reference/command-line.md");
}

#[test]
fn status_takes_the_folder() {
    let status = |arguments: &[&str]| asked(&arguments.iter().map(OsString::from).collect::<Vec<_>>());
    assert_eq!(status(&["status"]), Ok(Asked::Status(".".into())));
    assert_eq!(status(&["status", "--dir", "/srv/m1"]), Ok(Asked::Status("/srv/m1".into())));
    assert!(status(&["status", "m2"]).unwrap_err().contains("one argument too many"));
    assert!(status(&["stat"]).unwrap_err().contains("status"));
}

#[test]
fn forget_takes_a_name_the_folder_and_a_switch() {
    let forget = |name: &str, dir: &str, only_copies: bool| Ok(Asked::Forget(Forget { name: name.into(), dir: dir.into(), only_copies }));
    assert_eq!(asks(&["forget", "m2"]), forget("m2", ".", false));
    assert_eq!(asks(&["forget", "--dir", "/srv/m1", "m2", "--with-its-only-copies"]), forget("m2", "/srv/m1", true));
    assert_eq!(asks(&["forget"]), Err("an argument is missing: the command is `vejas-runtime cluster forget <name>`".into()));
    assert_eq!(asks(&["forget", "m2", "--with-its-only-copie"]), Err("`--with-its-only-copie` is no option of `cluster forget`; did you mean `--with-its-only-copies`?".into()));
}

#[test]
fn invite_takes_a_name_a_time_and_the_folder() {
    let invite = |minutes: u64, instead: Option<&str>, dir: &str| {
        Ok(Asked::Invite(Invite { dir: dir.into(), instead: instead.map(String::from), again: false, only_copies: false, within: Duration::from_secs(minutes * 60) }))
    };
    assert_eq!(asks(&["invite"]), invite(15, None, "."));
    assert_eq!(asks(&["invite", "--in-place-of", "m2", "--for=2h", "--dir", "/srv/m1"]), invite(120, Some("m2"), "/srv/m1"));
    for (time, minutes) in [("1m", 1), ("90m", 90), ("24h", 1440), ("1440m", 1440)] {
        assert_eq!(asks(&["invite", "--for", time]), invite(minutes, None, "."));
    }
    for time in ["0m", "1441m", "25h", "15", "15s", "1d", "-1m", "m", "", "1.5h", "99999999999999999999m", "18446744073709551615h"] {
        let why = format!("`--for {time}`: a time is written 15m or 2h, from 1m to 24h");
        assert_eq!(asks(&["invite", "--for", time]), Err(why));
    }
    assert!(asks(&["invite", "m2"]).unwrap_err().starts_with("`m2` is one argument too many"));
    let again = Invite { dir: ".".into(), instead: Some("m2".into()), again: true, only_copies: false, within: Duration::from_secs(900) };
    assert_eq!(asks(&["invite", "--in-place-of", "m2", "--with-its-name"]), Ok(Asked::Invite(again)));
    let whose = "`--with-its-name` is the name of a lost machine: say which one with `--in-place-of <name>`";
    assert_eq!(asks(&["invite", "--with-its-name"]), Err(whose.into()));
    let all = Invite { dir: ".".into(), instead: Some("m2".into()), again: true, only_copies: true, within: Duration::from_secs(900) };
    assert_eq!(asks(&["invite", "--with-its-only-copies", "--in-place-of", "m2", "--with-its-name"]), Ok(Asked::Invite(all)));
    let first = "`--with-its-only-copies` goes with `--with-its-name`: without it, the invitation says what would be lost";
    for asked in [&["invite", "--in-place-of", "m2", "--with-its-only-copies"][..], &["invite", "--with-its-only-copies"]] {
        assert_eq!(asks(asked), Err(first.into()), "{asked:?}");
    }
}

/// An invitation is a secret, and so is each half of one that a terminal cut
/// in two: no line on what was not understood shows it.
#[test]
fn join_takes_an_invitation_and_never_quotes_it() {
    let word = crate::machines::invitation::tests::invitation("10.0.0.1:4222").word();
    let (half, rest) = word.split_at(40);
    let join = |address: Option<&str>, dir: &str| {
        Ok(Asked::Join(Join { invitation: word.clone(), address: address.map(|address| address.parse().unwrap()), dir: dir.into() }))
    };
    assert_eq!(asks(&["join", &word]), join(None, "."));
    assert_eq!(asks(&["join", "--address", "10.0.0.2", &word, "--dir=node"]), join(Some("10.0.0.2"), "node"));
    let dashed = format!("-{rest}");
    for (writing, line) in [
        (&["join", half, rest][..], "an invitation is one word, and there is one argument too many: the command is `vejas-runtime cluster join <invitation>`"),
        (&["join", half, &dashed], "what begins with a `-` is no option of `cluster join`"),
        (&["join", &word, "--adress", "10.0.0.2"], "`--adress` is no option of `cluster join`; did you mean `--address`?"),
        (&["join", &word, "--for", "1m"], "`--for` is no option of `cluster join`; did you mean `--dir`?"),
        (&["join", "--address", &word], "an argument is missing: the command is `vejas-runtime cluster join <invitation>`"),
        (&["join", &word, "--address", &word], "an invitation is not an IP address: give the one that the other machines reach this one at"),
        (&["join"], "an argument is missing: the command is `vejas-runtime cluster join <invitation>`"),
        (&[&word], "an invitation is for `vejas-runtime cluster join <invitation>`"),
        (&["init", &word], "an invitation is not an IP address: give the one that the other machines reach this one at"),
        (&["status", &word], "an invitation is one argument too many: the command is `vejas-runtime cluster status`"),
    ] {
        let why = asks(writing).unwrap_err();
        assert_eq!(why, line);
        assert!(!why.contains(&rest[..12]) && !why.contains(&half[3..15]), "{why}");
    }
    let shown = format!("{:?}", asks(&["join", &word]).unwrap());
    assert!(!shown.contains(&word[..12]), "{shown}");
    let above = crate::command_line::parse(&[OsString::from(&word)]).err().unwrap();
    assert_eq!(above, "an invitation is no command of vejas-runtime");
}

#[test]
fn a_size_of_a_store_is_read_or_refused_with_what_to_write() {
    let store = |size: &str| match asks(&["init", "10.0.0.1", "--store", size]) {
        Ok(Asked::Init(init)) => Ok(init.store.unwrap()),
        Ok(other) => panic!("{other:?}"),
        Err(why) => Err(why),
    };
    assert_eq!(["2GB", "40GB", "2500MB", "2TB", "3gb"].map(store), [
        Ok(2_000_000_000),
        Ok(40_000_000_000),
        Ok(2_500_000_000),
        Ok(2_000_000_000_000),
        Ok(3_000_000_000)
    ]);
    for size in ["40", "40G", "40GiB", "1.5GB", "-2GB", "+2GB", "GB", "2 GB", "99999999999TB", "2000000000"] {
        let why = format!("`--store {size}`: a size is a whole number of MB, GB or TB, in powers of ten, as 40GB");
        assert_eq!(store(size), Err(why));
    }
    for size in ["500MB", "1999MB", "0GB", "1GB"] {
        let why = format!("`--store {size}`: a server of a cluster keeps 2 GB at least: give `--store 2GB` or more");
        assert_eq!(store(size), Err(why));
    }
}

#[test]
fn without_a_size_a_server_keeps_half_of_the_free_disk() {
    assert_eq!(half_of_free(41_900_000_000, "d"), Ok(20_000_000_000));
    assert_eq!(half_of_free(4_000_000_000, "d"), Ok(2_000_000_000));
    assert_eq!(
        half_of_free(3_999_999_999, "d"),
        Err("the disk of d has 3.9 GB free, and a server of the cluster keeps half of that, 2 GB at least: make room on \
             it, choose another folder with --dir, or give --store 2GB"
            .into())
    );
}
