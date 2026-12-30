//! The bundled drivers, one module per protocol, and the registry that names
//! them.

mod exec;
mod exec_rpc;
mod http_in;
mod http_out;
/// What an http-out sink sends of the headers a flow set (ADR-0043, point 3).
pub(crate) use http_out::Taken as HttpOutHeaders;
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
mod timer;

use crate::connectors::Driver;
use exec::{ExecSink, ExecSource, ExecStreamSource};
use exec_rpc::ExecRpc;
use http_in::HttpIn;
use http_out::HttpOut;
use http_poll::HttpPoll;
use kafka::{KafkaIn, KafkaOut};
use mqtt::{MqttIn, MqttOut};
use oauth_poll::OAuthPoll;
use slack_out::SlackOut;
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
        #[cfg(test)]
        "late" => Some(Box::new(super::places::tests::Late { alone: true })),
        #[cfg(test)]
        "late-shared" => Some(Box::new(super::places::tests::Late { alone: false })),
        _ => None,
    }
}

/// Each driver: its name, its kind, and what it does with each of its settings.
pub fn catalog() -> Vec<(&'static str, &'static str, String)> {
    [
        "http-in", "timer", "http-poll", "oauth-poll", "slack-out", "http-out",
        "exec-source", "exec-sink", "exec-stream-source", "exec-rpc",
        "mqtt-in", "mqtt-out", "kafka-in", "kafka-out",
    ]
    .iter()
    .filter_map(|n| {
        driver_for(n).map(|d| {
            let settings: Vec<String> = d.settings().iter().map(|s| s.line()).collect();
            (*n, d.kind(), format!("{} Settings: {}.", d.about(), settings.join("; ")))
        })
    })
    .collect()
}
