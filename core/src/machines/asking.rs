//! What a command asks of a cluster: the folder of the machine, its servers,
//! then each runtime. Nothing waits long for a machine that does not answer, and
//! no error quotes a password.

use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use vejas_connector::bus::{self, Bus, Message};

use super::folder::{copies_asked, dialled, Cluster, Machine, CLUSTER_FILE, MACHINE_FILE, SERVER_FILE, SETTINGS_FILE};
use super::here;
use super::status::{led, Answers, Quiet, Runtime, Seen};

/// How long a server is given to take a connection.
const CONNECTS_WITHIN: Duration = Duration::from_secs(5);
/// How long the servers are given to answer a question.
const ANSWERS_WITHIN: Duration = Duration::from_secs(2);
/// How long a runtime is given to answer `/readyz`.
const READY_WITHIN: Duration = Duration::from_secs(3);

/// What is read in the folder of a machine.
pub(crate) struct Folder {
    pub(crate) cluster: Cluster,
    pub(crate) me: Machine,
    /// Where servers are asked: this machine's, and those that it dials.
    pub(crate) servers: Vec<IpAddr>,
    copies: u64,
    /// The runtimes answer over TLS.
    pub(crate) tls: bool,
}

/// The cluster of the folder `dir` as it is now, printed. Gives the status the
/// process ends with: 0 when every machine is up and ready and every copy is
/// current.
pub(crate) fn status(dir: &Path) -> Result<i32, String> {
    let folder = read(dir)?;
    match look(&folder) {
        Ok(mut seen) => {
            ready(&mut seen, folder.cluster.ports.http, folder.tls);
            print!("{}", seen.said());
            Ok(i32::from(!seen.well()))
        }
        Err(quiet) => {
            print!("{}", quiet.said());
            Ok(1)
        }
    }
}

/// The cluster of `folder` as its servers say it is. No runtime is asked.
pub(crate) fn look(folder: &Folder) -> Result<Seen, Quiet> {
    ask(folder).map(|answers| Seen::of(&answers, &folder.me, folder.copies))
}

pub(crate) fn read(dir: &Path) -> Result<Folder, String> {
    let shown = here::shown(dir);
    let text = |file: &str| {
        fs::read_to_string(dir.join(file)).map_err(|e| {
            format!("{shown}: `{file}` cannot be read ({e}). This is run in the folder of a machine, or with --dir")
        })
    };
    let wrong = |file: &str, why: String| format!("{shown}: `{file}` cannot be used: {why}");
    let cluster = Cluster::read(&text(CLUSTER_FILE)?).map_err(|why| wrong(CLUSTER_FILE, why))?;
    let me = Machine::read(&text(MACHINE_FILE)?).map_err(|why| wrong(MACHINE_FILE, why))?;
    let settings = text(SETTINGS_FILE)?;
    let mut servers = vec![me.address];
    for address in dialled(&text(SERVER_FILE)?) {
        if !servers.contains(&address) {
            servers.push(address);
        }
    }
    let tls = settings.lines().any(|line| line.trim().starts_with("VEJAS_TLS_CERT_FILE="));
    Ok(Folder { cluster, me, servers, copies: copies_asked(&settings), tls })
}

/// A connection as `user` to the first of `servers` that takes one.
pub(crate) fn connect(folder: &Folder, servers: &[IpAddr], user: &str, password: &str) -> Result<Bus, Quiet> {
    let (tx, rx) = mpsc::channel();
    for address in servers {
        let server = SocketAddr::new(*address, folder.cluster.ports.bus);
        let url = format!("nats://{user}:{password}@{server}");
        let tx = tx.clone();
        thread::spawn(move || {
            let _ = tx.send((server, bus::connect_own(&url)));
        });
    }
    drop(tx);
    let until = Instant::now() + CONNECTS_WITHIN;
    let mut failed = Vec::new();
    loop {
        match rx.recv_timeout(until.saturating_duration_since(Instant::now())) {
            Ok((_, Ok(bus))) => return Ok(bus),
            Ok((server, Err(why))) => {
                if why.to_ascii_lowercase().contains("authorization") {
                    return Err(Quiet::Refused);
                }
                failed.push(format!("{server}: {}", why.replace(password, "***")));
            }
            Err(_) => break,
        }
    }
    if failed.is_empty() {
        failed.push(format!("no answer in {} s", CONNECTS_WITHIN.as_secs()));
    }
    Err(Quiet::Unreached(failed.join("; ")))
}

/// The documents that the servers answer to `subject`, until they are `enough`.
pub(crate) fn each(bus: &Bus, subject: &str, asked: Value, enough: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let read = |all: &[Message]| all.iter().filter_map(|one| serde_json::from_slice(&one.data).ok()).collect::<Vec<Value>>();
    let answers = bus.request_all(subject, asked.to_string(), ANSWERS_WITHIN, |all| enough(&read(all)));
    read(&answers.unwrap_or_default())
}

fn ask(folder: &Folder) -> Result<Answers, Quiet> {
    let passwords = &folder.cluster.passwords;
    let sys = connect(folder, &folder.servers, "sys", &passwords.sys)?;
    // each server says how many clients can reach: that many are in the mesh
    let all_of_the_mesh = |all: &[Value]| {
        let known = all.iter().filter_map(|one| one["data"]["connect_urls"].as_array().map(Vec::len)).max();
        !all.is_empty() && all.len() >= known.unwrap_or(1)
    };
    let servers = each(&sys, "$SYS.REQ.SERVER.PING.VARZ", json!({}), all_of_the_mesh);
    if servers.is_empty() {
        return Err(Quiet::Mute);
    }
    let asked = json!({"accounts": true, "streams": true, "consumer": true, "config": true});
    let kept = each(&sys, "$SYS.REQ.SERVER.PING.JSZ", asked, |all| all.len() >= servers.len());
    let streams = match connect(folder, &folder.servers, "vejas", &passwords.vejas) {
        // without a leader nobody gives them
        Ok(bus) if led(&kept) => names(&bus),
        Ok(_) => None,
        Err(Quiet::Refused) => return Err(Quiet::Refused),
        Err(_) => None,
    };
    Ok(Answers { servers, kept, streams })
}

/// The names of every stream; None when the bus does not give them.
fn names(bus: &Bus) -> Option<Vec<String>> {
    let mut names = Vec::new();
    loop {
        let asked = json!({"offset": names.len()}).to_string();
        let answer = bus.request("$JS.API.STREAM.NAMES", asked, ANSWERS_WITHIN).ok()?;
        let answer: Value = serde_json::from_slice(&answer.data).ok()?;
        let total = answer["total"].as_u64()? as usize;
        let page = answer["streams"].as_array().map(Vec::as_slice).unwrap_or_default();
        names.extend(page.iter().filter_map(|name| name.as_str().map(String::from)));
        if page.is_empty() || names.len() >= total {
            return Some(names);
        }
    }
}

/// Ask each runtime whose address is known, all at once.
fn ready(seen: &mut Seen, port: u16, tls: bool) {
    thread::scope(|scope| {
        for machine in &mut seen.machines {
            let Some(address) = machine.address else { continue };
            if tls {
                machine.runtime = Runtime::OverTls;
                continue;
            }
            scope.spawn(move || machine.runtime = runtime(SocketAddr::new(address, port)));
        }
    });
}

/// What `GET /readyz` at `at` gives.
pub(crate) fn runtime(at: SocketAddr) -> Runtime {
    let agent = ureq::AgentBuilder::new().timeout(READY_WITHIN).redirects(0).build();
    match agent.get(&format!("http://{at}/readyz")).call() {
        Ok(answer) if answer.status() == 200 => Runtime::Ready,
        Ok(answer) => Runtime::NotReady(format!("it answers {}", answer.status())),
        Err(ureq::Error::Status(code, answer)) => Runtime::NotReady(why(code, &answer.into_string().unwrap_or_default())),
        Err(ureq::Error::Transport(_)) => Runtime::Silent,
    }
}

/// The reason in an answer of `/readyz`, as a line that can be printed.
fn why(code: u16, body: &str) -> String {
    match body.trim().strip_prefix("not ready: ") {
        Some(why) => why.chars().filter(|c| !c.is_control()).take(80).collect(),
        None => format!("it answers {code}"),
    }
}

#[cfg(test)]
#[path = "../tests/machines/asking.rs"]
mod tests;
