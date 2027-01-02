//! The bundled drivers, one module per protocol, and the registry that names
//! them.

mod exec;
mod exec_rpc;
mod file_out;
mod file_poll;
pub(crate) mod http_in;
mod http_out;
/// What an http-out sink sends of the headers a flow set (ADR-0043, point 3).
pub(crate) use http_out::Taken as HttpOutHeaders;
pub(crate) use sql::out::parts_of as parts_of_sql;
mod http_poll;
mod lines;
mod client_credentials;
mod kafka;
/// The instance's kafka-in settings, checked when the runtime starts.
pub use kafka::check_instance as kafka_check_instance;
/// A name as one token of a key of VEJAS_OFFSETS.
pub(super) use kafka::token as key_token;
mod mqtt;
mod oauth_poll;
mod slack_out;
pub(super) mod sql;
mod timer;

use crate::connectors::manifest::Rule;
use crate::connectors::Driver;
use vejas_connector::settings::Setting;
use exec::{ExecSink, ExecSource, ExecStreamSource};
use exec_rpc::ExecRpc;
use file_out::FileOut;
use file_poll::FilePoll;
use http_in::HttpIn;
use http_out::HttpOut;
use http_poll::HttpPoll;
use kafka::{KafkaIn, KafkaOut};
use mqtt::{MqttIn, MqttOut};
use oauth_poll::OAuthPoll;
use slack_out::SlackOut;
use sql::out::SqlOut;
use sql::poll::SqlPoll;
use timer::Timer;

/// The compiled-in driver catalog. New drivers are added here (and, later,
/// generated onto this trait via `vejas_new_connector`).
pub fn driver_for(name: &str) -> Option<Box<dyn Driver>> {
    match name {
        "http-in" => Some(Box::new(HttpIn)),
        "timer" => Some(Box::new(Timer)),
        "http-poll" => Some(Box::new(HttpPoll)),
        "oauth-poll" => Some(Box::new(OAuthPoll)),
        "slack-out" => Some(Box::new(SlackOut)),
        "http-out" => Some(Box::new(HttpOut)),
        "exec-source" => Some(Box::new(ExecSource)),
        "exec-sink" => Some(Box::new(ExecSink)),
        "exec-stream-source" => Some(Box::new(ExecStreamSource)),
        "exec-rpc" => Some(Box::new(ExecRpc)),
        "mqtt-in" => Some(Box::new(MqttIn)),
        "mqtt-out" => Some(Box::new(MqttOut)),
        "kafka-in" => Some(Box::new(KafkaIn)),
        "kafka-out" => Some(Box::new(KafkaOut)),
        "file-poll" => Some(Box::new(FilePoll)),
        "file-out" => Some(Box::new(FileOut)),
        "sql-out" => Some(Box::new(SqlOut)),
        "sql-poll" => Some(Box::new(SqlPoll)),
        #[cfg(test)]
        "late" => Some(Box::new(super::places::tests::Late { alone: true })),
        #[cfg(test)]
        "late-shared" => Some(Box::new(super::places::tests::Late { alone: false })),
        _ => None,
    }
}

/// What each driver refuses from its settings alone: the `run` of each calls the
/// same functions, on the values that it goes on with.
pub(super) fn rules_of(driver: &str) -> &'static [&'static [Rule]] {
    use crate::connectors::{kept, sftp};
    match driver {
        "file-poll" => &[sftp::RULES, file_poll::RULES],
        "file-out" => &[sftp::RULES, file_out::RULES],
        "http-in" => &[http_in::RULES],
        "http-poll" => &[http_poll::RULES],
        "http-out" => &[http_out::RULES],
        "oauth-poll" => &[oauth_poll::RULES],
        "exec-sink" => &[exec::SINK_RULES],
        "mqtt-in" | "mqtt-out" => &[mqtt::RULES],
        "kafka-in" => &[kafka::CONNECTION_RULES, kafka::IN_RULES],
        "kafka-out" => &[kafka::CONNECTION_RULES, kafka::OUT_RULES],
        "http-rpc" => &[kept::RULES],
        "sql-rpc" => &[sql::RULES, kept::RULES],
        "sql-out" | "sql-poll" => &[sql::RULES],
        _ => &[],
    }
}

/// Each driver: its name, its kind, and what it does with each of its settings.
pub fn catalog() -> Vec<(&'static str, &'static str, String)> {
    let about = |about: &str, settings: &[Setting]| {
        let settings: Vec<String> = settings.iter().map(|s| s.line()).collect();
        format!("{about} Settings: {}.", settings.join("; "))
    };
    let mut drivers: Vec<_> = [
        "http-in", "timer", "http-poll", "oauth-poll", "slack-out", "http-out",
        "exec-source", "exec-sink", "exec-stream-source", "exec-rpc",
        "mqtt-in", "mqtt-out", "kafka-in", "kafka-out",
        "file-poll", "file-out", "sql-out", "sql-poll",
    ]
    .iter()
    .filter_map(|n| driver_for(n).map(|d| (*n, d.kind(), about(d.about(), d.settings()))))
    .collect();
    // no unit runs it: a service declares it, and `invoke` calls it
    let service = "Declares a service: a flow calls it by the manifest's name with invoke, each call one HTTP request, answered {status, body, headers}.";
    drivers.push(("http-rpc", "rpc:http", about(service, &super::answer::HTTP_RPC)));
    let database = "Declares a service on a Postgres database: a flow calls it by the manifest's name with invoke, each call one transaction, answered {rows, count}, or {results: [{rows, count}, …]} for a list of statements.";
    drivers.push(("sql-rpc", "rpc:sql", about(database, &sql::rpc::SQL_RPC)));
    drivers
}
