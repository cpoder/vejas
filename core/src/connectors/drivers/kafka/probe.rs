//! The probe of a kafka-in unit (ADR-0044, point 6), which the panel's test
//! button, `POST /connectors/test`, the CLI and the MCP tool run. It
//! connects, logs in, reads the topic's metadata, and compares each
//! partition's commit in VEJAS_OFFSETS with the log the broker names and the
//! range it holds, as a restart would. It writes nothing: no commit, no consumer group, no lease,
//! no bucket made.

use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use rskafka::client::Client;
use vejas_connector::bus;
use vejas_connector::names;

use super::log::{self, Commit, Log, Other};
use super::partition::{restart, Restart};
use super::{bounded, decode_bytes, keys_of, offset_key_of, topic_parts, unanswered, unmade, Settings, START_BOUND};
use crate::connectors::Ctx;

const STOPPED: &str = "the probe was stopped";

pub(super) fn probe(ctx: &Ctx) -> Result<String, String> {
    let settings = Settings::read(ctx)?;
    let decode_bytes = decode_bytes()?;
    let frame_bytes = settings.fetch_max_bytes as usize + decode_bytes + (1 << 20);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let alive = || ctx.alive();
    let brokers = settings.connection.shown();
    let topic = &settings.topic;
    // a client of its own: a unit that runs keeps its connection
    let holder = format!("{}:probe", ctx.name);
    let made = settings.connection.client(&holder, frame_bytes, decode_bytes);
    let client = match bounded(&alive, &rt, START_BOUND, made, || unanswered(&brokers))? {
        None => return Err(STOPPED.into()),
        Some(Ok(client)) => client,
        Some(Err(e)) => return Err(unmade(&brokers, &e).0),
    };
    let Some((parts, log)) = topic_parts(&alive, &rt, &client, topic, &brokers, "kafka-in")? else { return Err(STOPPED.into()) };
    let commits = commits(ctx, &keys_of(&ctx.place, topic), parts)?;
    let ranges = bounded(&alive, &rt, START_BOUND, ranges(&client, topic, parts), || {
        format!("the offsets of topic {topic} had no answer from {brokers} within {}s", START_BOUND.as_secs())
    })?
    .ok_or(STOPPED)??;
    let said: Vec<String> = commits
        .iter()
        .zip(&ranges)
        .enumerate()
        .map(|(part, (committed, (earliest, latest)))| verdict(part as u32, committed, &log, *earliest, *latest))
        .collect();
    let counted = if parts == 1 { "1 partition".to_string() } else { format!("{parts} partitions") };
    Ok(format!("{brokers}: topic {topic}, {counted}. {}", said.join(". ")))
}

/// Each partition's commit, as the unit reads it. A bucket not made yet
/// holds none, and the probe makes none.
fn commits(ctx: &Ctx, keys: &str, parts: u32) -> Result<Vec<Commit>, String> {
    let bucket = &names::here().offsets;
    let kv = match bus::connect(&ctx.nats_url)?.jetstream().open_key_value(bucket) {
        Ok(kv) => kv,
        Err(e) if e.contains("not found") => return Ok(vec![Commit::None; parts as usize]),
        Err(e) => return Err(format!("the commits cannot be read: {bucket} cannot be opened: {e}")),
    };
    (0..parts)
        .map(|part| {
            let written = kv
                .last_with(&offset_key_of(keys, part), log::HEADER)
                .map_err(|e| format!("the commit of partition {part} cannot be read: {e}"))?;
            Ok(log::commit_of(written.as_ref().map(|(value, log)| (&value[..], log.as_deref()))))
        })
        .collect()
}

/// Each partition's log start and high watermark.
pub(super) async fn ranges(client: &Client, topic: &str, parts: u32) -> Result<Vec<(i64, i64)>, String> {
    let mut ranges = Vec::with_capacity(parts as usize);
    for part in 0..parts {
        let read = async {
            let partition = client.partition_client(topic.to_string(), part as i32, UnknownTopicHandling::Error).await?;
            Ok::<_, rskafka::client::error::Error>((partition.get_offset(OffsetAt::Earliest).await?, partition.get_offset(OffsetAt::Latest).await?))
        };
        ranges.push(read.await.map_err(|e| format!("the offsets of {topic}/{part} cannot be read: {e}"))?);
    }
    Ok(ranges)
}

/// What the probe says of a partition: its commit against the log `log` the
/// broker holds, from `earliest` to the high watermark `latest`, as the unit
/// would take it at its start.
pub(super) fn verdict(part: u32, commit: &Commit, log: &Log, earliest: i64, latest: i64) -> String {
    let (at, named) = match commit {
        Commit::None => return format!("Partition {part}: not committed yet (log start {earliest}, high watermark {latest})"),
        Commit::Unreadable(value) => return format!("Partition {part}: its commit {value:?} is no offset: the unit holds the partition there"),
        Commit::At(at, named) => (*at, named.as_ref()),
    };
    if let Some((named, other)) = named.and_then(|named| Some((named, named.other(log)?))) {
        let takes = match other {
            Other::Topic => "the topic was made again, and the unit starts the partition at its earliest record",
            Other::Cluster => "BROKERS names another cluster, and the unit takes START there",
        };
        return format!(
            "Partition {part}: offset {at} committed, of another log ({}; the broker's is {}): {takes}",
            named.said(),
            log.said()
        );
    }
    match restart(at, earliest, latest) {
        Restart::Again => format!(
            "Partition {part}: offset {at} committed, within the log (start {earliest}, high watermark {latest}), {} behind",
            latest - at
        ),
        Restart::Lost { lost, .. } => {
            format!("Partition {part}: offset {at} committed, below the log start {earliest}: {lost} records lost to retention")
        }
        Restart::PastEnd { at: start } => format!(
            "Partition {part}: offset {at} committed, past the high watermark {latest}: the topic was recreated or its log cut, and the unit starts the partition again at {start}"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each commit against the log, as a restart takes it.
    #[test]
    fn the_probe_says_where_each_commit_stands() {
        let log = Log::read("c/");
        let verdict = |part, at: Option<i64>, earliest, latest| {
            let commit = at.map_or(Commit::None, |at| Commit::At(at, Some(log.clone())));
            super::verdict(part, &commit, &log, earliest, latest)
        };
        assert_eq!(verdict(0, Some(12), 10, 20), "Partition 0: offset 12 committed, within the log (start 10, high watermark 20), 8 behind");
        assert_eq!(verdict(1, Some(20), 10, 20), "Partition 1: offset 20 committed, within the log (start 10, high watermark 20), 0 behind");
        assert_eq!(verdict(2, Some(10), 10, 20), "Partition 2: offset 10 committed, within the log (start 10, high watermark 20), 10 behind");
        assert_eq!(verdict(3, Some(3), 10, 20), "Partition 3: offset 3 committed, below the log start 10: 7 records lost to retention");
        assert_eq!(
            verdict(4, Some(21), 10, 20),
            "Partition 4: offset 21 committed, past the high watermark 20: the topic was recreated or its log cut, and the unit starts the partition again at 10"
        );
        assert_eq!(verdict(5, None, 10, 20), "Partition 5: not committed yet (log start 10, high watermark 20)");
        assert_eq!(
            super::verdict(6, &Commit::Unreadable("5,".into()), &log, 10, 20),
            "Partition 6: its commit \"5,\" is no offset: the unit holds the partition there"
        );
        assert_eq!(
            super::verdict(7, &Commit::At(12, Some(Log::read("d/"))), &log, 10, 20),
            "Partition 7: offset 12 committed, of another log (cluster d, topic id not said; the broker's is cluster c, topic id not said): BROKERS names another cluster, and the unit takes START there"
        );
    }

    // The broker refused the login: said as such, apart from a connection
    // that was not made.
    #[test]
    fn a_refused_login_is_said_apart_from_a_connection_not_made() {
        use rskafka::{ConnectionError, SaslError};
        let refused = rskafka::client::error::Error::Connection(ConnectionError::SaslFailed(SaslError::Mechanism("the server's proof is wrong".into())));
        assert_eq!(
            unmade("b:9093 SASL_SSL SCRAM-SHA-512", &refused),
            ("b:9093 SASL_SSL SCRAM-SHA-512 refused the login: Sasl handshake failed: SASL exchange failed: the server's proof is wrong".to_string(), true)
        );
        let callback = rskafka::client::error::Error::Connection(ConnectionError::SaslFailed(SaslError::Callback("the token endpoint is down".into())));
        let (why, refused) = unmade("b:9093 SASL_SSL OAUTHBEARER", &callback);
        assert!(!refused && why.starts_with("no connection to b:9093 SASL_SSL OAUTHBEARER: "), "{why}");
    }

    // The keys the probe reads are the unit's.
    #[test]
    fn the_probe_reads_the_units_keys() {
        assert_eq!(offset_key_of(&keys_of("connector:orders_in", "orders.eu"), 3), "kafka.connector=3Aorders_in.orders=2Eeu.3");
    }
}
