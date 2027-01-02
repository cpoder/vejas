//! What a command asks of a cluster: the folder of the machine, its servers,
//! then each runtime. Nothing waits long for a machine that does not answer, and
//! no error quotes a password.

use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{ring, verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use serde_json::{json, Value};
use vejas_connector::bus::{self, Bus, Message};

use super::folder::{copies_asked, dialled, dialled_names, Cluster, Machine, CLUSTER_FILE, MACHINE_FILE, SERVER_FILE, SETTINGS_FILE};
use super::here;
use super::status::{led, Answers, Quiet, Runtime, Seen, GROUPS};

/// What the servers answer when the one that they are to forget is none of
/// theirs.
const NOT_A_MEMBER: u64 = 10044;

/// How long a server is given to take a connection.
const CONNECTS_WITHIN: Duration = Duration::from_secs(5);
/// How long the servers are given to answer a question.
const ANSWERS_WITHIN: Duration = Duration::from_secs(2);
/// The same for a server that is up, on all that it keeps: hundreds of streams
/// make a long answer.
const KEPT_WITHIN: Duration = Duration::from_secs(5);
/// How many streams and consumers are asked at once.
const AT_ONCE: usize = 16;
/// How long a runtime is given to answer `/readyz`.
const READY_WITHIN: Duration = Duration::from_secs(3);

/// What is read in the folder of a machine.
pub(crate) struct Folder {
    pub(crate) cluster: Cluster,
    pub(crate) me: Machine,
    /// Where servers are asked: this machine's, and those that it dials.
    servers: Vec<IpAddr>,
    /// The names of those that it dials.
    dialled: Vec<String>,
    copies: u64,
    /// How the runtimes answer.
    pub(crate) door: Door,
}

/// How the listener of a runtime takes a request, as the settings say.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Door {
    Clear,
    Tls,
    /// TLS, from who presents a client certificate: these commands have none.
    ClientCertificates,
}

impl Door {
    fn of(settings: &str) -> Door {
        let set = |name: &str| settings.lines().any(|line| line.trim().strip_prefix(name).is_some_and(|rest| rest.starts_with('=')));
        match (set("VEJAS_TLS_CERT_FILE"), set("VEJAS_TLS_CLIENT_CA_FILE")) {
            (true, true) => Door::ClientCertificates,
            (true, false) => Door::Tls,
            (false, _) => Door::Clear,
        }
    }
}

/// The cluster of the folder `dir` as it is now, printed. Gives the status the
/// process ends with: 0 when every machine is up and ready and every copy is
/// current.
pub(crate) fn status(dir: &Path) -> Result<i32, String> {
    status_after(dir, Duration::ZERO)
}

/// The same, for the last words of an `invite`: what ends by itself, as when the
/// servers choose who leads a stream and copy it, is waited for, `most` at the
/// longest.
pub(crate) fn status_after(dir: &Path, most: Duration) -> Result<i32, String> {
    let (folder, since) = (read(dir)?, Instant::now());
    loop {
        let mut seen = match look(&folder) {
            Ok(seen) => seen,
            Err(quiet) => {
                print!("{}", quiet.said());
                return Ok(1);
            }
        };
        ready(&mut seen, folder.cluster.ports.http, folder.door);
        if seen.settles() && since.elapsed() < most {
            thread::sleep(Duration::from_millis(500));
            continue;
        }
        print!("{}", seen.said());
        return Ok(i32::from(!seen.well()));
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
    let server = text(SERVER_FILE)?;
    for address in dialled(&server) {
        if !servers.contains(&address) {
            servers.push(address);
        }
    }
    let door = Door::of(&settings);
    Ok(Folder { cluster, me, servers, dialled: dialled_names(&server), copies: copies_asked(&settings), door })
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
pub(crate) fn each(bus: &Bus, subject: &str, asked: &str, enough: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    each_within(ANSWERS_WITHIN, bus, subject, asked, enough)
}

fn each_within(within: Duration, bus: &Bus, subject: &str, asked: &str, enough: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let read = |all: &[Message]| all.iter().filter_map(|one| serde_json::from_slice(&one.data).ok()).collect::<Vec<Value>>();
    let answers = bus.request_all(subject, asked.to_string(), within, |all| enough(&read(all)));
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
    let servers = each(&sys, "$SYS.REQ.SERVER.PING.VARZ", "{}", all_of_the_mesh);
    if servers.is_empty() {
        return Err(Quiet::Mute);
    }
    // Before what they keep: a machine that one counts, and that has no copy
    // afterwards, is one that had it, never one that is given it.
    let of = |asked: &&str| each_within(KEPT_WITHIN, &sys, "$SYS.REQ.SERVER.PING.RAFTZ", asked, |all| all.len() >= servers.len());
    let groups = GROUPS.iter().flat_map(of).collect();
    let asked = json!({"accounts": true, "streams": true, "consumer": true, "config": true});
    let kept = each_within(KEPT_WITHIN, &sys, "$SYS.REQ.SERVER.PING.JSZ", &asked.to_string(), |all| all.len() >= servers.len());
    let all = match connect(folder, &folder.servers, "vejas", &passwords.vejas) {
        // without a leader nobody gives them
        Ok(bus) if led(&kept) => every(&bus),
        Ok(_) => None,
        Err(Quiet::Refused) => return Err(Quiet::Refused),
        Err(_) => None,
    };
    let (streams, consumers) = all.unzip();
    Ok(Answers { servers, kept, streams, consumers: consumers.unwrap_or_default(), groups, dialled: folder.dialled.clone() })
}

/// The names of every stream, and those of every consumer after its stream.
/// None when the bus does not give them all.
fn every(bus: &Bus) -> Option<(Vec<String>, Vec<(String, String)>)> {
    let streams = names(bus, "$JS.API.STREAM.NAMES", "streams")?;
    let mut consumers = Vec::new();
    for stream in &streams {
        let of = names(bus, &format!("$JS.API.CONSUMER.NAMES.{stream}"), "consumers")?;
        consumers.extend(of.into_iter().map(|name| (stream.clone(), name)));
    }
    Some((streams, consumers))
}

/// Ask the leader of the servers to forget the machine `name`, which the bus
/// knows as `id`. That it says yes does not make it done: the next look says
/// whether it is. The error says what to wait for.
pub(crate) fn remove(folder: &Folder, name: &str, id: &str) -> Result<(), String> {
    let sys = connect(folder, &folder.servers, "sys", &folder.cluster.passwords.sys).map_err(|_| "no server answers".to_string())?;
    // Not by `Bus::request`, which adds a header: nats-server 2.14.11 neither
    // answers a removal that has one, nor does it.
    let asked = json!({"peer": name, "peer_id": id});
    let answers = each(&sys, "$JS.API.SERVER.REMOVE", &asked.to_string(), |all| !all.is_empty());
    removed(answers.first().ok_or_else(|| "the servers have not answered".to_string())?)
}

/// Ask each of `streams` to take the machine `name` from its copies: the
/// servers make that copy again on another one. Every stream is asked, and the
/// error is the first that was refused. Without headers, as [`remove`].
pub(crate) fn take_from(folder: &Folder, name: &str, streams: &[String]) -> Result<(), String> {
    let bus = connect(folder, &folder.servers, "vejas", &folder.cluster.passwords.vejas).map_err(|_| "no server answers".to_string())?;
    let mut refused = Ok(());
    for stream in streams {
        let asked = json!({"peer": name}).to_string();
        let answers = each(&bus, &format!("$JS.API.STREAM.PEER.REMOVE.{stream}"), &asked, |all| !all.is_empty());
        let answered = answers.first().ok_or_else(|| "the bus has not answered".to_string()).and_then(removed);
        refused = refused.and(answered.map_err(|why| format!("{stream}: {why}")));
    }
    refused
}

/// Ask the servers to count, for each of `counted`, the machines that have a
/// copy, and no other ([`super::status::Kept::recount`]): what no copy leads has
/// one that leads it again. Each is asked, and the error is the first that was
/// refused. That one does not answer is no error: the next look says how it is.
pub(crate) fn count_again(folder: &Folder, counted: &[(String, String)]) -> Result<(), String> {
    let bus = connect(folder, &folder.servers, "vejas", &folder.cluster.passwords.vejas).map_err(|_| "no server answers".to_string())?;
    let ask = |(subject, body): &(String, String)| {
        let answers = each(&bus, subject, body, |all| !all.is_empty());
        let error = answers.first().map(|answer| &answer["error"]).filter(|error| !error.is_null());
        error.map_or(Ok(()), |error| Err(format!("{subject}: {}", described(error))))
    };
    let mut refused = Ok(());
    for some in counted.chunks(AT_ONCE) {
        let answered: Vec<Result<(), String>> = thread::scope(|scope| {
            let asked: Vec<_> = some.iter().map(|one| scope.spawn(|| ask(one))).collect();
            asked.into_iter().filter_map(|one| one.join().ok()).collect()
        });
        refused = answered.into_iter().fold(refused, |refused, answer| refused.and(answer));
    }
    refused
}

/// What the leader of the servers answered. One that is not a member is
/// forgotten already.
fn removed(answer: &Value) -> Result<(), String> {
    if answer["success"] == true || answer["error"]["err_code"] == NOT_A_MEMBER {
        return Ok(());
    }
    Err(described(&answer["error"]))
}

/// An error of the servers, as they say it.
fn described(error: &Value) -> String {
    let why = error["description"].as_str().unwrap_or("nothing that is understood");
    format!("the servers answer: {}", why.chars().filter(|c| !c.is_control()).take(200).collect::<String>())
}

/// The names that the bus gives at `subject`, a page after the other, in the
/// list `of`; None when it does not.
fn names(bus: &Bus, subject: &str, of: &str) -> Option<Vec<String>> {
    let mut names = Vec::new();
    loop {
        let asked = json!({"offset": names.len()}).to_string();
        let answer = bus.request(subject, asked, ANSWERS_WITHIN).ok()?;
        let answer: Value = serde_json::from_slice(&answer.data).ok()?;
        let total = answer["total"].as_u64()? as usize;
        let page = answer[of].as_array().map(Vec::as_slice).unwrap_or_default();
        names.extend(page.iter().filter_map(|name| name.as_str().map(String::from)));
        if page.is_empty() || names.len() >= total {
            return Some(names);
        }
    }
}

/// Ask each runtime whose address is known, all at once.
fn ready(seen: &mut Seen, port: u16, door: Door) {
    thread::scope(|scope| {
        for machine in &mut seen.machines {
            let Some(address) = machine.address else { continue };
            scope.spawn(move || machine.runtime = runtime(SocketAddr::new(address, port), door));
        }
    });
}

/// What `GET /readyz` at `at` gives.
pub(crate) fn runtime(at: SocketAddr, door: Door) -> Runtime {
    let agent = ureq::AgentBuilder::new().timeout(READY_WITHIN).redirects(0);
    let (agent, scheme) = match door {
        Door::Clear => (agent, "http"),
        Door::Tls => (agent.tls_config(unverified()), "https"),
        Door::ClientCertificates => return Runtime::AsksCertificate,
    };
    match agent.build().get(&format!("{scheme}://{at}/readyz")).call() {
        Ok(answer) if answer.status() == 200 => Runtime::Ready,
        Ok(answer) => Runtime::NotReady(format!("it answers {}", answer.status())),
        Err(ureq::Error::Status(code, answer)) => Runtime::NotReady(why(code, &answer.into_string().unwrap_or_default())),
        Err(ureq::Error::Transport(_)) => Runtime::Silent,
    }
}

/// TLS that takes whatever certificate it is shown. The certificate of a
/// runtime is for the name that its callers use, the balancer's, and a machine
/// is asked here by its address, so the name would not match. Nothing secret is
/// sent: `/readyz` takes no token.
fn unverified() -> Arc<ClientConfig> {
    let ring = Arc::new(ring::default_provider());
    let config = ClientConfig::builder_with_provider(ring.clone())
        .with_safe_default_protocol_versions()
        .expect("ring has the default protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(ring)))
        .with_no_client_auth();
    Arc::new(config)
}

#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, signed, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, signed, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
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
