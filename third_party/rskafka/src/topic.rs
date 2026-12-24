use std::collections::BTreeSet;

#[derive(Debug)]
pub struct Topic {
    pub name: String,
    pub partitions: BTreeSet<i32>,
    /// Vejas patch (ADR-0044): the id of the cluster that answered; None
    /// when it says none.
    pub cluster_id: Option<String>,
    /// Vejas patch (ADR-0044): the topic's id, which a topic made again does
    /// not keep; None when the broker gives none (before Kafka 2.8).
    pub topic_id: Option<[u8; 16]>,
}
