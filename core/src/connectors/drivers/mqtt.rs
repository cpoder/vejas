//! mqtt-in and mqtt-out: a hand-rolled synchronous MQTT 3.1.1 client (ADR-0025).

use crate::connectors::manifest::Rule;
use std::net::ToSocketAddrs as _;
use std::thread;
use std::time::{Duration, Instant};

use vejas_connector::{bus, dlq, lease, publish_with, Envelope, Failed, HopEvent};

use std::sync::LazyLock;
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind as Takes, Setting};
use crate::connectors::http_client::PROBE;
use crate::connectors::{trust, Config, Ctx, Driver};
use crate::health;
use crate::metrics::Kind;

/// The MQTT client's stream: plain TCP or a rustls TLS stream. One monomorphic
/// type so `Client<MqttTransport>` covers both without a trait object.
enum MqttTransport {
    Plain(std::net::TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream>>),
}
impl MqttTransport {
    fn set_read_timeout(&self, timeout: Duration) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.set_read_timeout(Some(timeout)),
            Self::Tls(s) => s.sock.set_read_timeout(Some(timeout)),
        }
    }
}
impl std::io::Read for MqttTransport {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}
impl std::io::Write for MqttTransport {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

/// Connect an MQTT session (plain TCP or TLS) with the given read timeout (drives
/// the keepalive tick / PUBACK wait). The read timeout is set on the underlying
/// TcpStream before the TLS wrap, so an idle keepalive read times out cleanly
/// before any TLS record starts.
fn mqtt_connect(
    broker: &str,
    client_id: &str,
    clean_session: bool,
    user: Option<&str>,
    pass: Option<&str>,
    keepalive: u16,
    read_timeout: Duration,
    tls: Option<&Config>,
) -> Result<(crate::mqtt::Client<MqttTransport>, bool), String> {
    let mut tcp = Err("the broker's name has no address".to_string());
    for address in broker.to_socket_addrs().map_err(|e| e.to_string())? {
        tcp = std::net::TcpStream::connect_timeout(&address, crate::mqtt::ANSWERS_WITHIN).map_err(|e| e.to_string());
        if tcp.is_ok() {
            break;
        }
    }
    let tcp = tcp?;
    tcp.set_read_timeout(Some(read_timeout)).ok();
    tcp.set_write_timeout(Some(crate::mqtt::ANSWERS_WITHIN)).ok();
    tcp.set_nodelay(true).ok();
    let transport = if let Some(config) = tls {
        let host = broker.rsplit_once(':').map(|(h, _)| h).unwrap_or(broker);
        let name = rustls::pki_types::ServerName::try_from(host.to_string())
            .map_err(|e| format!("bad TLS host {host:?}: {e}"))?;
        // its files as they are at each connection
        let mut conn = rustls::ClientConnection::new(trust::tls(config)?, name).map_err(|e| e.to_string())?;
        // the handshake now, so that its error can say what to do
        let mut tcp = tcp;
        tcp.set_read_timeout(Some(crate::mqtt::ANSWERS_WITHIN)).ok();
        while conn.is_handshaking() {
            conn.complete_io(&mut tcp).map_err(|e| match trust::said(&e) {
                Some(do_this) => format!("{broker}: {do_this}"),
                None => format!("TLS handshake: {e}"),
            })?;
        }
        tcp.set_read_timeout(Some(read_timeout)).ok();
        MqttTransport::Tls(Box::new(rustls::StreamOwned::new(conn, tcp)))
    } else {
        MqttTransport::Plain(tcp)
    };
    let mut client = crate::mqtt::Client::new(transport, keepalive);
    let had_session = client.connect(client_id, clean_session, user, pass)?;
    Ok((client, had_session))
}

fn mqtt_client_id(ctx: &Ctx) -> String {
    ctx.config
        .str("CLIENT_ID")
        .unwrap_or_else(|| format!("vejas-{}", ctx.place.replace([':', '.'], "-")))
}

fn tls_refused(config: &Config) -> Result<(), String> {
    trust::refused(config, config.switch("TLS"), "TLS = true: without it")
}

pub(super) const RULES: &[Rule] = &[Rule { reads: &["TLS", "CA", "CLIENT_CERT", "CLIENT_KEY"], of: tls_refused }];

/// The settings that a connection over TLS reads, or None with `TLS = false`.
/// An error when what they say is wrong, or their files cannot be read as the
/// unit starts.
fn mqtt_tls(config: &Config) -> Result<Option<&Config>, String> {
    let tls = config.switch("TLS");
    tls_refused(config)?;
    if !tls {
        return Ok(None);
    }
    trust::tls(config)?;
    Ok(Some(config))
}

/// The read timeout of mqtt-out: how long its broker has for a PUBACK.
const PUBACK_WITHIN: Duration = Duration::from_secs(5);

/// Whether a session that carries QoS 0 is still one to send on: nothing
/// answers a publish, and a write into a closed connection succeeds.
fn still_there(client: &mut crate::mqtt::Client<MqttTransport>, keepalive: u16) -> bool {
    let quiet = client.quiet();
    // the broker may have cut us: it allows 1.5 times the keepalive
    if quiet >= Duration::from_secs(u64::from(keepalive.max(1))) {
        return false;
    }
    if quiet < Duration::from_secs(1) {
        return true;
    }
    // what the broker sent meanwhile, its closing included
    if client.stream().set_read_timeout(Duration::from_millis(1)).is_err() {
        return false;
    }
    let open = loop {
        match client.read_packet() {
            Ok(Some(_)) => {}
            Ok(None) => break true,
            Err(_) => break false,
        }
    };
    open && client.stream().set_read_timeout(PUBACK_WITHIN).is_ok()
}

/// What a message came with, as headers of the source's own (ADR-0043).
fn came_with(topic: &str, retained: bool) -> Envelope {
    let mut headers = vec![("mqtt-topic".to_string(), topic.to_string())];
    if retained {
        headers.push(("mqtt-retained".to_string(), "true".to_string()));
    }
    // a topic no header holds (a line break, or longer than an envelope
    // takes) is left out
    let (headers, _) = Envelope::own_headers_bounded(headers, 0);
    Envelope { headers, implicit: true, ..Envelope::default() }
}

/// Publish a message on the bus. One that the bus cannot take whole would be
/// sent again for ever, so it is parked as a dead letter. An error leaves the
/// message with the broker.
fn let_in(
    ctx: &Ctx,
    js: &bus::JetStream,
    subject: &str,
    topic: &str,
    payload: &[u8],
    size: usize,
    retained: bool,
) -> Result<(), String> {
    let envelope = came_with(topic, retained);
    if payload.len() < size || size > js.room(&envelope) {
        let why = format!(
            "a message of {size} bytes is over the bus's largest payload ({} bytes). Dead-lettered with its beginning",
            js.max_payload()
        );
        dlq::beginning_to_dlq(js, &ctx.name, subject, &why, size, &[("topic", topic)], payload)
            .map_err(|e| format!("dead letter: {e}"))?;
        ctx.host.hop(HopEvent {
            unit: &ctx.name,
            subject,
            error: Some(why),
            dead_lettered: true,
            ..HopEvent::default()
        });
        return Ok(());
    }
    publish_with(&*ctx.host, &ctx.name, js, subject, payload, None, Kind::Producer, &envelope)
        .1
        .map(|_| ())
        .map_err(|e| format!("bus publish: {e}"))
}

pub(super) struct MqttIn;
const BROKER_SETTINGS: &[Setting] = &[
    needed("BROKER", "host:port of the broker"),
    needed("TOPIC", "the topic"),
    needed("SUBJECT", "the subject on this side"),
    whole("QOS", 0, 1, 1, "the quality of service"),
    text("CLIENT_ID", "default `vejas-<unit>`, which a renamed file keeps; in a cluster a sink adds its instance's name"),
    text("USERNAME", "the user"),
    text("PASSWORD", "its password, given with secret()"),
    whole("KEEPALIVE_SECS", 1, 65_535, 30, "the keepalive of the session"),
    setting("TLS", Takes::Switch { default: false }, "speak TLS"),
    trust::CA,
    trust::CLIENT_CERT,
    trust::CLIENT_KEY,
];

static MQTT_IN: &[Setting] = BROKER_SETTINGS;

static MQTT_OUT: LazyLock<Vec<Setting>> = LazyLock::new(|| joined(&[BROKER_SETTINGS, PROBE, HOLD]));

impl Driver for MqttIn {
    fn kind(&self) -> &'static str {
        // structurally singleton in 3.1.1: shared subscriptions are MQTT5-only, so
        // two subscribers on the same client id can't split a topic (ADR-0025).
        "source:mqtt"
    }
    fn about(&self) -> &'static str {
        "Subscribes to an MQTT topic (3.1.1, QoS 0/1) and publishes each message to SUBJECT, with the header mqtt-topic. At QoS 1 the broker is answered only once the bus took the message: at least once. One instance reads at a time."
    }
    fn settings(&self) -> &'static [Setting] {
        MQTT_IN
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let broker = ctx.config.need("BROKER")?;
        let topic = ctx.config.need("TOPIC")?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let qos = ctx.config.whole("QOS")? as u8;
        let keepalive = ctx.config.whole("KEEPALIVE_SECS")? as u16;
        let tls = mqtt_tls(&ctx.config)?;
        let client_id = mqtt_client_id(ctx);
        let user = ctx.config.str("USERNAME");
        let pass = ctx.config.str("PASSWORD");
        let js = ctx.jetstream()?;
        // said once: the broker's session outlives our connections to it
        let mut told_of_another_topic = false;
        // since when there is no session, a SUBACK ending it
        let mut without = Some(Instant::now());
        while ctx.alive() {
            let before = health::errors(&ctx.name);
            let attempt = (|| -> Result<(), String> {
                let (mut client, had_session) = mqtt_connect(
                    &broker, &client_id, false, user.as_deref(), pass.as_deref(),
                    keepalive, Duration::from_millis(500), tls,
                )?;
                if !had_session {
                    eprintln!(
                        "[{}] a new session at the broker (client id {client_id}): what was published before it does not come",
                        ctx.name
                    );
                }
                client.hold_at_most(js.max_payload());
                let asked = client.subscribe(&topic, qos)?;
                // until the SUBACK: what the session kept may come first
                let mut answer_by = Some(Instant::now() + crate::mqtt::ANSWERS_WITHIN);
                while ctx.alive() {
                    match client.read_packet()? {
                        Some(crate::mqtt::Packet::Publish { topic: of, payload, size, qos: pq, pid, retained }) => {
                            if crate::mqtt::topic_matches(&topic, &of) {
                                // publish-before-ack: bus first (await JetStream
                                // pub-ack), THEN PUBACK: a crash before the bus
                                // write re-delivers from the broker (ADR-0025).
                                let_in(ctx, &js, &subject, &of, &payload, size, retained)?;
                            } else if !told_of_another_topic {
                                told_of_another_topic = true;
                                eprintln!(
                                    "[{}] mqtt: the broker's session {client_id} also sends {of:?}, which TOPIC does not ask for: such messages are acknowledged and not published. A new CLIENT_ID makes a new session",
                                    ctx.name
                                );
                            }
                            if pq > 0 {
                                client.puback(pid)?;
                            }
                        }
                        Some(crate::mqtt::Packet::SubAck { pid, code }) if pid == asked => {
                            if code > 2 {
                                return Err(format!("SUBACK failure (0x{code:02x})"));
                            }
                            answer_by = None;
                            without = None;
                            ctx.host.trouble(&ctx.name, "subscribe", None);
                            ctx.host.works(&ctx.name);
                            // the source works: a quiet topic says no more
                            health::turn_ended(&ctx.name, before);
                            let lost = if code < qos { ". The broker grants QoS 0: messages can be lost" } else { "" };
                            eprintln!("[{}] mqtt subscribed {topic} @qos{code} -> {subject}{lost}", ctx.name);
                        }
                        _ => {} // PingResp, another packet, or nothing yet
                    }
                    if answer_by.is_some_and(|by| Instant::now() >= by) {
                        return Err(format!(
                            "no answer to SUBSCRIBE within {} s",
                            crate::mqtt::ANSWERS_WITHIN.as_secs()
                        ));
                    }
                    client.keepalive_tick()?;
                }
                client.disconnect();
                Ok(())
            })();
            match attempt {
                Ok(()) => break,
                Err(e) => {
                    ctx.failed(&subject, e.clone());
                    // one that lasts is the unit's state, not only a line
                    if without.get_or_insert_with(Instant::now).elapsed() >= crate::mqtt::ANSWERS_WITHIN {
                        ctx.host.trouble(&ctx.name, "subscribe", Some(&e));
                    }
                    eprintln!("[{}] mqtt: {e}; reconnect in 2s", ctx.name);
                    let mut slept = 0;
                    while slept < 2000 && ctx.alive() {
                        thread::sleep(Duration::from_millis(200));
                        slept += 200;
                    }
                }
            }
        }
        Ok(())
    }
}

pub(super) struct MqttOut;
impl Driver for MqttOut {
    fn kind(&self) -> &'static str {
        "sink:mqtt"
    }
    fn about(&self) -> &'static str {
        "Consumes SUBJECT and publishes each message to an MQTT topic (3.1.1, QoS 0/1). At QoS 1 the bus is told only once the broker answered: at least once. While the broker is down the sink holds."
    }
    fn settings(&self) -> &'static [Setting] {
        &MQTT_OUT
    }
    fn keeps(&self) -> bool {
        // nothing is kept under its session, but its id must not be that of a
        // source that has moved: a broker closes one of two with one id
        true
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let broker = ctx.config.need("BROKER")?;
        let topic = ctx.config.need("TOPIC")?;
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let qos = ctx.config.whole("QOS")? as u8;
        let keepalive = ctx.config.whole("KEEPALIVE_SECS")? as u16;
        let tls = mqtt_tls(&ctx.config)?.cloned();
        let mut client_id = mqtt_client_id(ctx);
        // a second connection under an id closes the first: each instance of a
        // cluster has its own. The session is clean, nothing is kept under it.
        if lease::clustered() {
            client_id = format!("{client_id}-{}", lease::instance_id());
        }
        let user = ctx.config.str("USERNAME");
        let pass = ctx.config.str("PASSWORD");
        // one MQTT session, reconnected on error (Mutex<Option<_>> for the Fn handler)
        let slot: std::sync::Mutex<Option<crate::mqtt::Client<MqttTransport>>> =
            std::sync::Mutex::new(None);
        // MQTT 3.1.1 has no headers: the trace stops at the broker.
        ctx.consume(&subject, move |data, _trace| -> Result<Option<String>, Failed> {
            let mut guard = slot.lock().unwrap();
            loop {
                if qos == 0 && guard.as_mut().is_some_and(|c| !still_there(c, keepalive)) {
                    *guard = None;
                }
                let fresh = guard.is_none();
                if fresh {
                    // no session: the broker is down
                    *guard = Some(mqtt_connect(
                        &broker, &client_id, true, user.as_deref(), pass.as_deref(),
                        keepalive, PUBACK_WITHIN, tls.as_ref(),
                    )?.0);
                }
                let client = guard.as_mut().unwrap();
                let publish = (|| -> Result<(), Failed> {
                    let pid = client.publish(&topic, data, qos).map_err(Failed::answered)?;
                    if let Some(want) = pid {
                        // side-effect-before-ack: wait for the broker's PUBACK
                        loop {
                            match client.read_packet().map_err(Failed::answered)? {
                                Some(crate::mqtt::Packet::PubAck { pid }) if pid == want => break,
                                Some(_) => {}
                                None => return Err(Failed::answered("timed out waiting for PUBACK")),
                            }
                        }
                    }
                    Ok(())
                })();
                let Err(failed) = publish else {
                    return Ok(None); // ack the bus message (side-effect done)
                };
                *guard = None; // drop the broken session so the next try reconnects
                // A session the broker took a moment ago, and dropped on this
                // message: the message may be why. An older one may have been
                // closed while nothing was sent: a new one says.
                if fresh {
                    return Err(failed);
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::trust::testing::{file, serve, CLIENT, CLIENT_CA, CONNACK, SERVER};

    #[test]
    fn a_broker_of_an_unknown_authority_is_named_with_what_to_do() {
        let broker = format!("localhost:{}", serve("127.0.0.1", SERVER, None, CONNACK));
        let why = mqtt_connect(&broker, "vejas-test", true, None, None, 30, Duration::from_millis(500), Some(&Default::default())).err().unwrap();
        assert!(why.starts_with(&format!("{broker}: its certificate is signed by no authority")), "{why}");
    }

    #[test]
    fn a_broker_is_reached_with_the_connector_s_ca_and_pair() {
        let broker = format!("localhost:{}", serve("127.0.0.1", SERVER, Some(CLIENT_CA), CONNACK));
        let connect = |settings: serde_json::Value| {
            let config = Config(settings.as_object().cloned().unwrap());
            mqtt_connect(&broker, "vejas-test", true, None, None, 30, Duration::from_secs(2), Some(&config)).map(|_| ())
        };
        let pair = serde_json::json!({"CA": file("ca.pem"), "CLIENT_CERT": file("client.pem"), "CLIENT_KEY": CLIENT.1});
        assert_eq!(connect(pair), Ok(()));
        assert!(connect(serde_json::json!({"CA": file("ca.pem")})).is_err());
    }

    fn ctx(name: &str, place: &str, client_id: Option<&str>) -> Ctx {
        let mut given = serde_json::json!({"BROKER": "b:1", "TOPIC": "t", "SUBJECT": "s"});
        if let Some(id) = client_id {
            given["CLIENT_ID"] = id.into();
        }
        let given = given.as_object().cloned().unwrap();
        let config = vejas_connector::settings::read("mqtt-in", MQTT_IN, given, &Default::default()).ok().unwrap();
        Ctx {
            name: name.into(),
            place: place.into(),
            nats_url: "nats://127.0.0.1:1".into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config,
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        }
    }

    #[test]
    fn the_client_id_is_that_of_the_place() {
        let moved = ctx("connector:b", "connector:a", None);
        assert_eq!(mqtt_client_id(&moved), "vejas-connector-a");
        let stayed = ctx("connector:b", "connector:b", None);
        assert_eq!(mqtt_client_id(&stayed), "vejas-connector-b");
        let given = ctx("connector:b", "connector:a", Some("plant-3"));
        assert_eq!(mqtt_client_id(&given), "plant-3");
    }
}
