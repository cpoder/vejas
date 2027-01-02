use super::*;

fn cluster() -> Cluster {
    Cluster {
        name: "vejas".into(),
        ports: Ports { bus: 4222, routes: 6222, http: 8686 },
        store: 40_000_000_000,
        passwords: Passwords {
            vejas: "pass-vejas".into(),
            sys: "pass-sys".into(),
            route: "pass-route".into(),
            join: "pass-join".into(),
        },
        public: false,
    }
}

fn machine(name: &str, address: &str) -> Machine {
    Machine { name: name.into(), address: address.parse().unwrap() }
}

/// The files that a machine has of its own, given those before it: the first is
/// made by `init`, the others join.
fn own(me: &Machine, before: &[Machine]) -> Vec<File> {
    let servers = if before.is_empty() { 1 } else { (before.len() + 1).max(MACHINES) };
    cluster().files_of(me, before, servers, (1000, 1001))
}

fn text<'a>(files: &'a [File], path: &str) -> &'a str {
    &files.iter().find(|file| file.path == path).unwrap_or_else(|| panic!("no {path}")).text
}

/// The lines of the server's configuration that say what `machine` is, and
/// what it dials.
const FIRST: &str = r#"# The bus of m1, one server of the cluster "vejas". It is started in this folder: nats-server -c nats.conf
# Written by `vejas-runtime cluster`.
server_name: "m1"
listen: "10.0.0.1:4222"
client_advertise: "10.0.0.1:4222"

# what it keeps: the streams, their messages, the state of the units
jetstream {
  store_dir: "data"
  # What this server keeps at most, in bytes, the same on every machine. It can be raised
  # while the server runs, not lowered: docker compose kill -s HUP nats
  max_file_store: 40000000000
}

cluster {
  name: "vejas"
  listen: "10.0.0.1:6222"
  advertise: "10.0.0.1:6222"
  authorization {
    user: "route"
    password: "pass-route"
  }
  # The servers that this one dials, itself among them. A server that starts
  # with nothing counts these lines for the size of the cluster, and waits for
  # as many before it chooses a leader: remove none. An address with a path, /3,
  # is this machine's again, in the place of one that is not known yet.
  routes: [
    "nats://route:pass-route@10.0.0.1:6222"  # m1
  ]
}

# SYS asks the servers how they are. VEJAS has the streams. JOIN is a machine
# that joins: it reaches one door of VEJAS, and hears nothing of the rest.
accounts {
  SYS {
    users: [{user: "sys", password: "pass-sys"}]
  }
  VEJAS {
    jetstream: enabled
    users: [{user: "vejas", password: "pass-vejas"}]
    exports: [{service: "vejas.join.>", accounts: [JOIN]}]
  }
  JOIN {
    users: [{user: "join", password: "pass-join"}]
    imports: [{service: {account: VEJAS, subject: "vejas.join.>"}}]
  }
}
system_account: SYS
"#;

/// A line of the routes, to the machine of this number.
fn to(number: u8, path: &str) -> String {
    format!("    \"nats://route:pass-route@10.0.0.{number}:6222{path}\"  # m{number}\n")
}

/// [`FIRST`] for the machine of this number, with these routes.
fn with_routes(number: u8, routes: &[String]) -> String {
    let (head, tail) = FIRST.split_once(&to(1, "")).unwrap();
    let head = head.replace("m1", &format!("m{number}")).replace("10.0.0.1", &format!("10.0.0.{number}"));
    [&head, &routes.concat(), tail].concat()
}

/// The machines of the numbers 1 to `last`.
fn machines(last: u8) -> Vec<Machine> {
    (1..=last).map(|number| machine(&format!("m{number}"), &format!("10.0.0.{number}"))).collect()
}

#[test]
fn the_server_of_the_first_machine_dials_itself() {
    let files = own(&machine("m1", "10.0.0.1"), &[]);
    assert_eq!(text(&files, "machine/nats.conf"), FIRST);
}

/// A server that starts with nothing counts these lines: three at least for a
/// machine that joins, and one for each machine that is there.
#[test]
fn the_server_of_a_machine_dials_those_before_it_then_itself_three_times_in_all_at_least() {
    for (number, routes) in [
        (2, vec![to(1, ""), to(2, ""), to(2, "/3")]),
        (3, vec![to(1, ""), to(2, ""), to(3, "")]),
        (4, vec![to(1, ""), to(2, ""), to(3, ""), to(4, "")]),
        (5, vec![to(1, ""), to(2, ""), to(3, ""), to(4, ""), to(5, "")]),
    ] {
        let mut before = machines(number);
        let me = before.pop().unwrap();
        let files = own(&me, &before);
        assert_eq!(text(&files, "machine/nats.conf"), with_routes(number, &routes));
        // each is asked once how the cluster is
        let addresses: Vec<IpAddr> = machines(number).iter().map(|machine| machine.address).collect();
        assert_eq!(dialled(text(&files, "machine/nats.conf")), addresses);
        let names: Vec<String> = machines(number).into_iter().map(|machine| machine.name).collect();
        assert_eq!(dialled_names(text(&files, "machine/nats.conf")), names);
    }
    // two machines of five are there, and this one counts the five
    let [m1, m2, m3] = &machines(3)[..] else { panic!() };
    let files = cluster().files_of(m3, &[m1.clone(), m2.clone()], 5, (1000, 1001));
    let five = [to(1, ""), to(2, ""), to(3, ""), to(3, "/4"), to(3, "/5")];
    assert_eq!(text(&files, "machine/nats.conf"), with_routes(3, &five));
}

/// What `invite` makes of the first machine's file: its list alone, when it is
/// the one that `init` wrote.
#[test]
fn the_list_of_the_first_machine_is_completed_once() {
    let (cluster, m1) = (cluster(), machine("m1", "10.0.0.1"));
    let three = with_routes(1, &[to(1, ""), to(1, "/2"), to(1, "/3")]);
    assert_eq!(cluster.completed(&m1, FIRST).as_deref(), Some(three.as_str()));
    assert_eq!((dialled(&three), dialled_names(&three)), (vec![m1.address], vec!["m1".to_string()]));
    assert_eq!(cluster.completed(&m1, &three), None, "it has them");
    // what a person wrote elsewhere stays
    let more = |text: &str| text.replace("  store_dir: \"data\"\n", "  store_dir: \"/disk/nats\"\n  max_file: 20G\n");
    assert_eq!(cluster.completed(&m1, &more(FIRST)), Some(more(&three)));
    // and so does a list that is not as it was written, and that of another machine
    for (from, by) in [("    \"nats", "  \"nats"), ("  # m1", ""), ("  ]", "  \"nats://b:6222\"]"), ("10.0.0.1:6222\"  #", "a.lan:6222\"  #")] {
        let other = FIRST.replacen(from, by, 1);
        assert!(other != FIRST && cluster.completed(&m1, &other).is_none(), "{from}");
    }
    let (m2, second) = (machine("m2", "10.0.0.2"), own(&machine("m2", "10.0.0.2"), &[m1]));
    assert_eq!(cluster.completed(&m2, text(&second, "machine/nats.conf")), None);
}

#[test]
fn what_the_runtime_of_a_machine_alone_is_told() {
    let expected = "\
# What the runtime of m2 alone is told. vejas.env has the rest.
# Written by `vejas-runtime cluster`.
# the server of this machine: the runtime learns the others from it, and goes over to them when it stops
NATS_URL=nats://vejas:pass-vejas@10.0.0.2:4222
VEJAS_INSTANCE=m2
VEJAS_HTTP_ADDR=10.0.0.2:8686
";
    let files = own(&machine("m2", "10.0.0.2"), &[machine("m1", "10.0.0.1")]);
    assert_eq!(text(&files, "machine/machine.env"), expected);
    // the address of its server and its own, whoever was there before it
    let files = own(&machine("m1", "10.0.0.1"), &[]);
    assert_eq!(text(&files, "machine/machine.env"), expected.replace("m2", "m1").replace("10.0.0.2", "10.0.0.1"));
}

#[test]
fn what_the_containers_of_a_machine_are_told() {
    let expected = "\
# What the containers of this machine run, and as whom: compose.yml reads it.
# Written by `vejas-runtime cluster`.
VEJAS_IMAGE=ghcr.io/cpoder/vejas-runtime:v{VERSION}
NATS_IMAGE=nats:2.14.11-alpine
# the user and the group whose folder this is
OWNER=1000:1001
"
    .replace("{VERSION}", env!("CARGO_PKG_VERSION"));
    assert_eq!(text(&own(&machine("m1", "10.0.0.1"), &[]), ".env"), expected);
}

#[test]
fn an_ipv6_address_is_in_brackets_wherever_a_port_follows_it() {
    let (m1, m2) = (machine("m1", "fd00::1"), machine("m2", "fd00::2"));
    let files = own(&m2, &[m1]);
    let server = text(&files, "machine/nats.conf");
    for line in [
        "\nlisten: \"[fd00::2]:4222\"\n",
        "\nclient_advertise: \"[fd00::2]:4222\"\n",
        "\n  listen: \"[fd00::2]:6222\"\n",
        "\n  advertise: \"[fd00::2]:6222\"\n",
        "\n    \"nats://route:pass-route@[fd00::1]:6222\"  # m1\n",
        "\n    \"nats://route:pass-route@[fd00::2]:6222/3\"  # m2\n",
    ] {
        assert!(server.contains(line), "no {line:?} in:\n{server}");
    }
    assert_eq!(dialled(server), ["fd00::1", "fd00::2"].map(|address| address.parse::<IpAddr>().unwrap()));
    let runtime = text(&files, "machine/machine.env");
    for line in ["\nNATS_URL=nats://vejas:pass-vejas@[fd00::2]:4222\n", "\nVEJAS_HTTP_ADDR=[fd00::2]:8686\n"] {
        assert!(runtime.contains(line), "no {line:?} in:\n{runtime}");
    }
}

#[test]
fn what_the_machines_share() {
    let files = cluster().files("token-to-write", "token-to-read");
    assert_eq!(files.iter().map(|f| (f.path, f.mode)).collect::<Vec<_>>(), [
        ("compose.yml", 0o644),
        ("cluster.json", 0o600),
        ("vejas.env", 0o600)
    ]);
    let expected = r#"{
  "//": [
    "What the machines of this cluster share. Whoever has its passwords is in: keep the file to yourself.",
    "Written by `vejas-runtime cluster`. The same file on every machine."
  ],
  "clear-on-a-public-network": false,
  "name": "vejas",
  "passwords": {
    "join": "pass-join",
    "route": "pass-route",
    "sys": "pass-sys",
    "vejas": "pass-vejas"
  },
  "ports": {
    "bus": 4222,
    "http": 8686,
    "routes": 6222
  },
  "store": 40000000000
}
"#;
    assert_eq!(text(&files, "cluster.json"), expected);
    let set: Vec<&str> =
        text(&files, "vejas.env").lines().filter(|line| !line.is_empty() && !line.starts_with('#')).collect();
    assert_eq!(set, [
        "VEJAS_CLUSTER=1",
        "VEJAS_REPLICAS=3",
        "VEJAS_ROOT=workspace",
        "VEJAS_STREAM_MAX_BYTES=30000000000",
        "VEJAS_TOKEN=token-to-write",
        "VEJAS_READ_TOKEN=token-to-read",
        "VEJAS_DRAIN_SECS=3",
        "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0",
    ]);
}

/// Two lines at the head of each say what it is and who wrote it, and what
/// holds a password or a token is its owner's to read.
#[test]
fn each_file_says_what_it_is_and_who_may_read_it() {
    let me = machine("m1", "10.0.0.1");
    let files = cluster().files("token-to-write", "token-to-read").into_iter().chain(own(&me, &[]));
    for File { path, mode, text } in files {
        let head: Vec<&str> = match path {
            "cluster.json" => text.lines().skip(2).map(str::trim_start).take(2).collect(),
            _ => text.lines().take(2).collect(),
        };
        let [what, who] = head[..] else { panic!("{path} has no two lines") };
        assert!(what.starts_with(['#', '"']) && who.contains("ritten by `vejas-runtime cluster`"), "{path}: {head:?}");
        let secret = ["pass-", "token-to-"].iter().any(|secret| text.contains(secret));
        assert_eq!(mode, if secret { 0o600 } else { 0o644 }, "{path}");
        assert!(text.ends_with('\n') && !text.contains("\n\n\n") && !text.contains(" \n"), "{path}");
    }
}

#[test]
fn what_the_machines_share_is_read_as_it_was_written() {
    let given = Cluster { ports: Ports { bus: 14222, routes: 16222, http: 18686 }, ..cluster() };
    let files = given.files("a", "b");
    let read = Cluster::read(text(&files, "cluster.json")).unwrap_or_else(|why| panic!("{why}"));
    assert!(read == given);
}

/// The error names what is missing, and quotes nothing of the file.
#[test]
fn a_file_of_the_cluster_that_lacks_something_says_what() {
    let files = cluster().files("a", "b");
    let whole = text(&files, "cluster.json");
    for (from, to, why) in [
        ("\"name\": \"vejas\"", "\"nom\": \"vejas\"", "it has no `name`"),
        ("\"name\": \"vejas\"", "\"name\": \"\"", "it has no `name`"),
        ("\"sys\": \"pass-sys\"", "\"sys\": 12", "it has no `passwords.sys`"),
        ("\"join\": \"pass-join\"", "\"joins\": \"pass-join\"", "it has no `passwords.join`"),
        ("4222", "\"4222\"", "its `ports.bus` is not a port"),
        ("6222", "0", "its `ports.routes` is not a port"),
        ("8686", "65536", "its `ports.http` is not a port"),
        ("\"pass-sys\",", "\"pass-sys\"", "it is not JSON, line 12 column 5"),
        (whole, "", "it is not JSON, line 1 column 0"),
    ] {
        assert!(whole.contains(from), "{from}");
        assert_eq!(Cluster::read(&whole.replacen(from, to, 1)).err().as_deref(), Some(why), "{from} -> {to}");
    }
}

/// The bus's image is on the version that the runtime's own checks run on.
#[test]
fn the_image_of_the_bus_is_on_the_version_that_the_scripts_install() {
    let script = include_str!("../../../../scripts/nats-server.sh");
    let version = script.lines().find_map(|line| line.trim().strip_prefix("VERSION=")).unwrap();
    assert_eq!(NATS_IMAGE, format!("nats:{version}-alpine"));
}

/// The containers are told where they run by what `.env` and `machine/` hold.
#[test]
fn the_file_of_the_containers_names_no_machine() {
    let env = containers((1000, 1000));
    for (variable, _) in COMPOSE.match_indices("${") {
        // `$${` is the shell's, in the health check
        if COMPOSE.as_bytes()[variable - 1] == b'$' {
            continue;
        }
        let name = COMPOSE[variable + 2..].split([':', '}']).next().unwrap();
        assert!(env.lines().any(|line| line.starts_with(&format!("{name}="))), "{name} is not in .env");
    }
    assert!(!COMPOSE.contains("4222") && !COMPOSE.contains("8686") && !COMPOSE.contains("10.0.0."));
}

/// Whether the cluster was made for a public network is kept: a machine that
/// joins later is judged by it.
#[test]
fn a_cluster_on_a_public_network_says_so() {
    let read = |text: &str| Cluster::read(text).unwrap_or_else(|why| panic!("{why}")).public;
    let public = Cluster { public: true, ..cluster() }.json();
    assert!(read(&public) && !read(&cluster().json()));
    for other in ["", "\"clear-on-a-public-network\": \"true\",", "\"clear-on-a-public-network\": 1,"] {
        assert!(!read(&public.replace("\"clear-on-a-public-network\": true,", other)), "{other}");
    }
}

/// `.env` comes from another machine: a person may have changed its images.
#[test]
fn a_machine_keeps_the_images_that_came_and_has_its_own_owner() {
    let came = "# mine\nVEJAS_IMAGE=registry.lan/vejas:1\nOWNER=1000:1001\nNATS_IMAGE=nats:2\n  OWNER=5:5\n";
    assert_eq!(owned(came, (7, 8)), "# mine\nVEJAS_IMAGE=registry.lan/vejas:1\nNATS_IMAGE=nats:2\nOWNER=7:8\n");
    assert_eq!(owned("", (7, 8)), "OWNER=7:8\n");
    let own = containers((1, 2));
    assert_eq!(owned(&own, (7, 8)), containers((7, 8)));
    assert_eq!((image(came), image(&own), image("")), ("registry.lan/vejas:1", VEJAS_IMAGE, VEJAS_IMAGE));
}

#[test]
fn the_stream_is_below_what_each_server_keeps() {
    let stores = [2_000_000_000, 4_000_000_000, 40_000_000_000];
    assert_eq!(stores.map(stream_room), [1_000_000_000, 3_000_000_000, 30_000_000_000]);
    // the streams with a limit of their own keep their room beside it, at the smallest
    assert!(SMALLEST_STORE - stream_room(SMALLEST_STORE) > (256 + 128) << 20);
}

#[test]
fn what_a_cluster_keeps_is_read_from_its_file() {
    let (cluster, text) = (cluster(), cluster().json());
    assert_eq!(Cluster::read(&text).map(|read| read.store), Ok(cluster.store));
    for other in ["\"store\": 1999999999", "\"store\": \"40GB\"", "\"stored\": 40000000000"] {
        let why = Cluster::read(&text.replace("\"store\": 40000000000", other)).err();
        assert_eq!(why.as_deref(), Some("its `store` is not a number of bytes, 2000000000 at least"), "{other}");
    }
}

/// A machine that joins is given the same limit as the first one.
#[test]
fn every_server_has_the_limit_written() {
    let m1 = machine("m1", "10.0.0.1");
    let files = [own(&m1, &[]), own(&machine("m2", "10.0.0.2"), std::slice::from_ref(&m1))];
    for files in files {
        assert!(text(&files, "machine/nats.conf").contains("\n  max_file_store: 40000000000\n}"));
    }
}
