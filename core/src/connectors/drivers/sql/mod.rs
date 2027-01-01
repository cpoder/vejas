//! SQL from a flow (Postgres): the statement a manifest declares, how its
//! values are bound, and how a row becomes a document.

#![allow(dead_code)]

mod statement;
mod values;
#[cfg(test)]
mod statement_tests;
#[cfg(test)]
mod values_tests;
