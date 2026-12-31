//! `vejas-runtime cluster`: three machines that hold the same streams, so that
//! one of them can be lost (ADR-0046). A command here writes the folder that
//! starts a machine; the runtime itself starts none of it. What an instance
//! decides in a cluster is `cluster.rs`.

pub(crate) mod command;
mod folder;
mod here;
