//! Vejas tests (ADR-0044) against a real broker: the one e2e/kafka/broker.sh
//! starts. They are ignored by default; CI's kafka job runs them on two broker
//! versions, and a local run goes:
//!
//! ```text
//! e2e/kafka/broker.sh start 3.7.2 /tmp/kafka-test
//! set -a; . /tmp/kafka-test/env; set +a
//! cargo test --manifest-path third_party/rskafka/Cargo.toml --features transport-tls \
//!     --test broker -- --ignored
//! e2e/kafka/broker.sh java-check /tmp/kafka-test
//! e2e/kafka/broker.sh stop /tmp/kafka-test
//! ```
//!
//! KAFKA_PLAINTEXT, KAFKA_SASL_PLAINTEXT and KAFKA_SASL_SSL are host:port,
//! KAFKA_CA is the PEM file of the CA that signed the broker's certificate, and
//! KAFKA_TXN_TOPIC names the topic the broker's transactional copier wrote.
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rskafka::{
    BackoffConfig,
    chrono::{DateTime, TimeZone, Utc},
    client::{
        Client, ClientBuilder, Credentials, OauthBearerCredentials, OauthCallback, SaslConfig,
        error::{Error as ClientError, ProtocolError},
        partition::{Compression, Fetched, FetchedRecord, UnknownTopicHandling},
    },
    record::Record,
};

const USER: &str = "alice";
const PASSWORD: &str = "alice-secret";

/// A header of a name and a value, as the client takes it.
fn header(name: &str, value: &str) -> (Vec<u8>, Option<Vec<u8>>) {
    (name.as_bytes().to_vec(), Some(value.as_bytes().to_vec()))
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!("{name} is not set: start a broker with e2e/kafka/broker.sh and load its env file")
    })
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_millis() as i64
}

fn at(millis: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(millis).unwrap()
}

/// A client that gives up after `deadline`: rskafka retries forever by default.
fn builder(brokers: &str, deadline: Duration) -> ClientBuilder {
    ClientBuilder::new(vec![brokers.to_string()])
        .client_id("rskafka-broker-tests")
        .backoff_config(BackoffConfig {
            max_backoff: Duration::from_secs(1),
            deadline: Some(deadline),
            ..Default::default()
        })
}

fn tls() -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(env("KAFKA_CA")).expect("the CA file") {
        roots.add(cert.expect("a PEM certificate")).expect("a root");
    }
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    Arc::new(config)
}

#[derive(Clone, Copy, Debug)]
enum Listener {
    SaslPlaintext,
    SaslSsl,
}

async fn sasl_client(
    listener: Listener,
    sasl: SaslConfig,
    deadline: Duration,
) -> Result<Client, ClientError> {
    let b = match listener {
        Listener::SaslPlaintext => builder(&env("KAFKA_SASL_PLAINTEXT"), deadline),
        Listener::SaslSsl => builder(&env("KAFKA_SASL_SSL"), deadline).tls_config(tls()),
    };
    b.sasl_config(sasl).build().await
}

fn mechanisms(password: &str) -> Vec<(&'static str, SaslConfig)> {
    let c = || Credentials::new(USER.to_string(), password.to_string());
    vec![
        ("plain", SaslConfig::Plain(c())),
        ("scram-sha-256", SaslConfig::ScramSha256(c())),
        ("scram-sha-512", SaslConfig::ScramSha512(c())),
    ]
}

/// An unsigned token (alg none), which the broker's default OAUTHBEARER
/// validator takes when no other is configured: tests only.
fn unsigned_token(issued: i64, expires: i64) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
    let claims = URL_SAFE_NO_PAD.encode(format!(
        r#"{{"sub":"{USER}","iat":{issued},"exp":{expires}}}"#
    ));
    format!("{header}.{claims}.")
}

fn bearer(token: String) -> SaslConfig {
    let callback: OauthCallback = Arc::new(move || {
        let token = token.clone();
        Box::pin(async move { Ok(token) })
    });
    SaslConfig::Oauthbearer(OauthBearerCredentials {
        callback,
        authz_id: None,
        bearer_kvs: vec![],
    })
}

async fn create_topic(client: &Client, topic: &str) {
    match client
        .controller_client()
        .unwrap()
        .create_topic(topic, 1, 1, 10_000)
        .await
    {
        Ok(()) => {}
        // a rerun against the same broker
        Err(ClientError::ServerError {
            protocol_error: ProtocolError::TopicAlreadyExists,
            ..
        }) => {}
        Err(e) => panic!("creating {topic}: {e}"),
    }
    // the controller answers before each broker knows the topic
    let until = std::time::Instant::now() + DEADLINE;
    while client.describe_topic(topic).await.unwrap().is_none() {
        assert!(
            std::time::Instant::now() < until,
            "{topic} is made, and no broker knows it"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Three records with a key, a value, a time and the header eventType twice,
/// apart: a name may repeat and the order is the producer's.
fn records() -> Vec<Record> {
    (0..3)
        .map(|n| Record {
            key: Some(format!("k{n}").into_bytes()),
            value: Some(format!(r#"{{"n":{n}}}"#).into_bytes()),
            headers: vec![
                header("eventType", "login"),
                header("x-correlation-id", &format!("c{n}")),
                header("eventType", "audit"),
            ],
            timestamp: at(1_700_000_000_000 + n),
        })
        .collect()
}

/// Produces `sent` to the topic's partition 0 and reads them back.
async fn round_trip(
    client: &Client,
    topic: &str,
    sent: Vec<Record>,
    compression: Compression,
) -> Vec<Record> {
    let partition = client
        .partition_client(topic, 0, UnknownTopicHandling::Retry)
        .await
        .unwrap();
    let n = sent.len();
    let offsets = partition.produce(sent, compression).await.unwrap();
    assert_eq!(offsets.len(), n);
    let (got, _high_watermark) = partition
        .fetch_records(offsets[0], 1..10_000_000, 1_000)
        .await
        .unwrap();
    let got: Vec<_> = got.into_iter().take(n).collect();
    let offsets_got: Vec<i64> = got.iter().map(|r| r.offset).collect();
    assert_eq!(offsets_got, offsets, "{topic}: the offsets produce gave");
    got.into_iter().map(|r| r.record).collect()
}

const CODECS: [(&str, Compression); 5] = [
    ("none", Compression::NoCompression),
    ("gzip", Compression::Gzip),
    ("lz4", Compression::Lz4),
    ("snappy", Compression::Snappy),
    ("zstd", Compression::Zstd),
];

const DEADLINE: Duration = Duration::from_secs(30);

/// A refused login ends the attempts at once (patch 7): well before the
/// deadline, which upstream retried it up to.
const REFUSED_WITHIN: Duration = Duration::from_secs(5);

/// The error of a client that cannot log in, and checks that it came at once.
async fn refused(listener: Listener, sasl: SaslConfig, what: &str) -> String {
    let started = std::time::Instant::now();
    let error = match sasl_client(listener, sasl, DEADLINE).await {
        Ok(_) => panic!("{what} over {listener:?}: logged in"),
        Err(e) => e.to_string(),
    };
    assert!(
        started.elapsed() < REFUSED_WITHIN,
        "{what} over {listener:?}: refused after {:?}: {error}",
        started.elapsed()
    );
    error
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn records_round_trip_in_every_codec() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    for (name, compression) in CODECS {
        // e2e/kafka/broker.sh java-check reads these topics back with Java
        let topic = format!("rt-{name}");
        create_topic(&client, &topic).await;
        assert_eq!(
            round_trip(&client, &topic, records(), compression).await,
            records(),
            "{name}"
        );
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_large_batch_round_trips_in_every_codec() {
    // half a megabyte in one batch: lz4_flex writes it in several blocks,
    // ruzstd in one frame
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    for (name, compression) in CODECS {
        let topic = format!("large-{name}");
        create_topic(&client, &topic).await;
        let sent: Vec<Record> = (0..1_000)
            .map(|n| Record {
                key: Some(format!("key-{n}").into_bytes()),
                value: Some(
                    format!(r#"{{"n":{n},"pad":"{}"}}"#, "x".repeat(n % 2_000)).into_bytes(),
                ),
                headers: vec![header("n", &n.to_string())],
                timestamp: at(1_700_000_000_000 + n as i64),
            })
            .collect();
        assert_eq!(
            round_trip(&client, &topic, sent.clone(), compression).await,
            sent,
            "{name}"
        );
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn records_a_java_producer_wrote_read_in_every_codec() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    for (name, _) in CODECS {
        let topic = format!("java-{name}");
        let partition = client
            .partition_client(&topic, 0, UnknownTopicHandling::Error)
            .await
            .unwrap();
        let (got, _) = partition
            .fetch_records(0, 1..10_000_000, 1_000)
            .await
            .unwrap();
        assert_eq!(got.len(), 3, "{topic}");
        for (n, r) in got.iter().enumerate() {
            assert_eq!(r.offset, n as i64, "{topic}");
            assert_eq!(
                r.record.key,
                Some(format!("srv-{n}").into_bytes()),
                "{topic}"
            );
            assert_eq!(
                r.record.value,
                Some(format!(r#"{{"n":{n}}}"#).into_bytes()),
                "{topic}"
            );
            assert_eq!(
                r.record.headers,
                vec![
                    header("eventType", "login"),
                    header("eventType", "audit"),
                    header("x-correlation-id", &format!("c{n}")),
                ],
                "{topic}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_log_append_time_topic_gives_the_brokers_time() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let before = now_millis();
    let sent: Vec<Record> = records()
        .into_iter()
        .map(|r| Record {
            timestamp: at(42),
            ..r
        })
        .collect();
    let got = round_trip(&client, "log-append-time", sent, Compression::Lz4).await;
    let after = now_millis();
    // the broker's clock is this one (a container on the same host); a minute
    // of slack all the same
    for r in &got {
        let t = r.timestamp.timestamp_millis();
        assert!(
            t >= before - 60_000 && t <= after + 60_000,
            "{t} not in {before}..{after}"
        );
    }
    assert!(got.windows(2).all(|w| w[0].timestamp == w[1].timestamp));
}

/// Patch 6, against a broker: its transactional copier copied the 60 records
/// of txn-in into the topic KAFKA_TXN_TOPIC names, in transactions of 3,
/// aborting some at random and copying their records again; broker.sh runs it
/// until the log holds aborted records. Fetched a few hundred bytes at a time,
/// the topic gives txn-in once and in order: the records of the aborted
/// transactions are left out, and the fetches move on past the markers.
#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn aborted_transactions_of_a_java_producer_are_left_out() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let topic = env("KAFKA_TXN_TOPIC");
    let partition = client
        .partition_client(topic.as_str(), 0, UnknownTopicHandling::Retry)
        .await
        .unwrap();
    let (mut offset, mut got, mut fetches, mut empty) = (0, vec![], 0, 0);
    let high_watermark = loop {
        let fetched = partition.fetch(offset, 1..300, 100).await.unwrap();
        fetches += 1;
        assert!(fetches < 500, "still fetching at offset {offset}");
        if fetched.records.is_empty() {
            empty += 1;
        }
        got.extend(
            fetched
                .records
                .into_iter()
                .map(|r| String::from_utf8(r.record.value.unwrap()).unwrap()),
        );
        assert!(fetched.next_offset > offset || offset >= fetched.high_watermark);
        offset = fetched.next_offset;
        if offset >= fetched.high_watermark {
            break fetched.high_watermark;
        }
    };
    let want: Vec<String> = (0..60).map(|n| format!("t{n}")).collect();
    assert_eq!(got, want);
    // 60 records and 20 COMMIT markers, and what the aborted transactions
    // left: their records and their ABORT markers
    assert!(
        high_watermark > 80,
        "no transaction was aborted: {high_watermark} offsets"
    );
    println!(
        "{topic}: {high_watermark} offsets, {fetches} fetches, {empty} of them with no record"
    );
}

async fn sasl_round_trips(listener: Listener) {
    for (name, sasl) in mechanisms(PASSWORD) {
        let client = sasl_client(listener, sasl, DEADLINE)
            .await
            .unwrap_or_else(|e| panic!("{name} over {listener:?}: {e}"));
        let topic = format!("sasl-{name}-{listener:?}").to_lowercase();
        create_topic(&client, &topic).await;
        let got = round_trip(&client, &topic, records(), Compression::Lz4).await;
        assert_eq!(got, records(), "{name} over {listener:?}");
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn sasl_over_plaintext() {
    sasl_round_trips(Listener::SaslPlaintext).await;
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn sasl_over_tls() {
    sasl_round_trips(Listener::SaslSsl).await;
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_wrong_password_is_refused() {
    for listener in [Listener::SaslPlaintext, Listener::SaslSsl] {
        for (name, sasl) in mechanisms("not-the-password") {
            let error = refused(listener, sasl, name).await;
            assert!(
                error.contains("SaslAuthenticationFailed"),
                "{name} over {listener:?}: {error}"
            );
            // the broker's own reason, which upstream only logged
            assert!(
                error.contains("Authentication failed"),
                "{name} over {listener:?}: {error}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn oauthbearer_with_a_valid_token() {
    let now = now_millis() / 1_000;
    for listener in [Listener::SaslPlaintext, Listener::SaslSsl] {
        let client = sasl_client(listener, bearer(unsigned_token(now, now + 3_600)), DEADLINE)
            .await
            .unwrap_or_else(|e| panic!("OAUTHBEARER over {listener:?}: {e}"));
        let topic = format!("oauthbearer-{listener:?}").to_lowercase();
        create_topic(&client, &topic).await;
        assert_eq!(
            round_trip(&client, &topic, records(), Compression::Zstd).await,
            records()
        );
    }
}

#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn oauthbearer_with_an_expired_token_is_refused() {
    let now = now_millis() / 1_000;
    for listener in [Listener::SaslPlaintext, Listener::SaslSsl] {
        let sasl = bearer(unsigned_token(now - 7_200, now - 3_600));
        let error = refused(listener, sasl, "an expired token").await;
        assert!(
            error.contains("invalid_token"),
            "over {listener:?}: {error}"
        );
    }
}

/// Vejas patch (ADR-0044): a fetch's request and its decode apart. The decode
/// runs on a thread of its own, with no runtime, and hands out what the
/// producer wrote; a fetch at the end waits, and gets no batch.
#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_raw_fetch_decodes_on_a_thread_of_its_own() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let topic = format!("raw-{}", now_millis());
    create_topic(&client, &topic).await;
    let partition = client
        .partition_client(topic.as_str(), 0, UnknownTopicHandling::Retry)
        .await
        .unwrap();
    let sent = records();
    partition
        .produce(sent.clone(), Compression::Lz4)
        .await
        .unwrap();

    let raw = partition.fetch_raw(0, 1..1_000_000, 1_000).await.unwrap();
    assert!(!raw.is_empty());
    assert_eq!((raw.offset(), raw.high_watermark()), (0, 3));
    let (got, next) = std::thread::spawn(move || {
        let decoded = raw.decode().unwrap();
        let next = decoded.next_offset();
        (decoded.collect::<Vec<_>>(), next)
    })
    .join()
    .unwrap();
    assert_eq!(next, 3);
    // the batch's offsets, then its records
    assert_eq!(
        got[0],
        Fetched::Batch {
            first_offset: 0,
            last_offset: 2
        }
    );
    let got: Vec<FetchedRecord> = got
        .into_iter()
        .filter_map(|fetched| match fetched {
            Fetched::Record(record) => Some(record),
            _ => None,
        })
        .collect();
    assert_eq!(got.len(), 3);
    for (n, (record, sent)) in got.iter().zip(&sent).enumerate() {
        assert_eq!(record.offset, n as i64);
        assert_eq!(record.key, sent.key);
        assert_eq!(record.value, sent.value);
        assert_eq!(record.headers, sent.headers, "a name twice, in order");
        assert_eq!(
            record.timestamp_millis,
            Some(sent.timestamp.timestamp_millis())
        );
    }

    let started = Instant::now();
    let raw = partition.fetch_raw(3, 1..1_000_000, 300).await.unwrap();
    assert!(raw.is_empty());
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(raw.decode().unwrap().next_offset(), 3);
}

/// Vejas patch (ADR-0044): a topic the broker does not know is described as
/// none, and no request makes it up, on a broker that creates topics on
/// demand (broker.sh). Upstream's requests asked it to.
#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_missing_topic_is_never_created() {
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let missing = format!("missing-{}", now_millis());
    assert!(client.describe_topic(&missing).await.unwrap().is_none());
    // a partition's client for it, and its requests, name it too
    if let Ok(partition) = client
        .partition_client(missing.as_str(), 0, UnknownTopicHandling::Error)
        .await
    {
        assert!(partition.fetch_raw(0, 1..1_000_000, 10).await.is_err());
        assert!(
            partition
                .get_offset(rskafka::client::partition::OffsetAt::Earliest)
                .await
                .is_err()
        );
    }
    // the broker creates a topic at once when asked: give it time all the same
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(client.describe_topic(&missing).await.unwrap().is_none());
    let names: Vec<String> = client
        .list_topics()
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(!names.contains(&missing), "{missing} was created");

    // a topic the broker knows: its partitions
    let known = format!("known-{}", now_millis());
    create_topic(&client, &known).await;
    let described = client.describe_topic(&known).await.unwrap().unwrap();
    assert_eq!(described.name, known);
    assert_eq!(
        described.partitions.into_iter().collect::<Vec<_>>(),
        vec![0]
    );
}

/// A partition the topic gained after the client was built. The client
/// caches every topic as it is built, and that entry lacks the partition: its
/// partition client asks a broker now, where it failed on the cached entry on
/// every try. rskafka sends no request that adds a partition, so the topic is
/// deleted and made again with two.
#[tokio::test]
#[ignore = "needs the broker of e2e/kafka/broker.sh"]
async fn a_partition_added_after_the_client_was_built_is_found() {
    let admin = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let topic = format!("grown-{}", now_millis());
    create_topic(&admin, &topic).await;
    // its cache: the topic with one partition
    let client = builder(&env("KAFKA_PLAINTEXT"), DEADLINE)
        .build()
        .await
        .unwrap();
    let controller = admin.controller_client().unwrap();
    controller.delete_topic(topic.as_str(), 10_000).await.unwrap();
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        match controller.create_topic(topic.as_str(), 2, 1, 10_000).await {
            Ok(()) => break,
            // the deletion is still going on
            Err(e) if Instant::now() < until => {
                let _ = e;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("{topic} with two partitions: {e}"),
        }
    }
    // made, and in the broker's metadata
    while admin
        .describe_topic(&topic)
        .await
        .unwrap()
        .is_none_or(|t| t.partitions.len() < 2)
    {
        assert!(Instant::now() < until, "{topic} never showed two partitions");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let partition = client
        .partition_client(topic.as_str(), 1, UnknownTopicHandling::Error)
        .await
        .expect("a partition the cache lacks is asked of a broker");
    partition
        .produce(records(), Compression::NoCompression)
        .await
        .unwrap();
    let (got, _) = partition
        .fetch_records(0, 1..1_000_000, 1_000)
        .await
        .unwrap();
    assert_eq!(got.len(), 3);
}
