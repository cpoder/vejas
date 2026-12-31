//! `vejas-runtime cluster`: three machines that hold the same streams, so that
//! one of them can be lost (ADR-0046). A command here writes the folder that
//! starts a machine, or says how the cluster is; the runtime itself runs none
//! of it. What an instance
//! decides in a cluster is `cluster.rs`.

mod asking;
pub(crate) mod command;
mod exchange;
mod files;
mod folder;
mod forgetting;
mod here;
mod invitation;
mod inviting;
mod joining;
mod status;
