//! Clustered deployments (ADR-0020): what the runtime decides for itself.
//!
//! Flows and sinks are competing-consumer safe (a shared JetStream durable
//! load-balances across N instances) and need nothing here. A *singleton*
//! source — a timer, a poller, an inbound registration — must run on exactly
//! one instance, or N instances produce N× the events: it takes a lease
//! before it runs. The lease itself is the connector crate's
//! (`vejas_connector::lease`), which the standalone connectors share.

/// True when clustering is declared (`VEJAS_CLUSTER=1`). Governs the local-file
/// write refusal (ADR-0020); the lease itself runs whenever a singleton driver
/// is supervised, so a single instance still just acquires and runs as before.
pub fn clustered() -> bool {
    std::env::var("VEJAS_CLUSTER").map(|v| v == "1" || v == "true").unwrap_or(false)
}

/// A driver kind that must run on exactly one instance. Sinks and the RPC
/// responder are competing-safe (durable / queue group); `source:webhook` is
/// LB-safe (its own listener per node). Everything else that *produces* from a
/// non-bus trigger is a singleton.
pub fn is_singleton(kind: &str) -> bool {
    matches!(
        kind,
        "source:interval" | "source:poll" | "source:exec" | "source:stream" | "source:mqtt"
    )
}
