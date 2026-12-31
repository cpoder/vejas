//! `vejas-runtime cluster`: three machines that hold the same streams, so that
//! one of them can be lost (ADR-0046). A command here writes the folder that
//! starts a machine, or says how the machines are; the runtime itself starts
//! none of it. What an instance decides in a cluster is `cluster.rs`.

// read by the commands, which come next
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod folder;
