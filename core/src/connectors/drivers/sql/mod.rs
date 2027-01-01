//! SQL from a flow (Postgres): the statements that a manifest declares, how
//! their values are bound, how a row becomes a document, and the client that
//! carries them.

#![allow(dead_code)]

mod client;
mod statement;
#[cfg(test)]
mod statement_tests;
mod values;
#[cfg(test)]
mod values_tests;
