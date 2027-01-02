//! SQL from a flow or for each message (Postgres): the statements that a
//! manifest declares, how their values are bound, how a row becomes a
//! document, and the client that carries them.

mod client;
pub(crate) mod out;
pub(crate) mod poll;
mod pool;
pub(crate) mod rpc;
mod statement;
#[cfg(test)]
mod statement_tests;
mod take;
mod transaction;
mod types;
mod values;
#[cfg(test)]
mod values_tests;

use crate::connectors::manifest::Rule;
use crate::connectors::{trust, Config};

/// `CA` and what goes with it, which `TLS = false` leaves unread.
fn tls_refused(config: &Config) -> Result<(), String> {
    trust::refused(config, config.switch("TLS"), "TLS: with TLS = false")
}

pub(super) const RULES: &[Rule] = &[Rule { reads: &["TLS", "CA", "CLIENT_CERT", "CLIENT_KEY"], of: tls_refused }];
