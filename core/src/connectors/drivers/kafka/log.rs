//! The log a unit's offsets belong to: one topic of one cluster (ADR-0044,
//! point 2). And the rules it gives, apart, so that a test reads each: what a
//! commit says, where the partition starts by it, and what becomes of the
//! record of the unit's first start.

use rskafka::topic::Topic;

use super::partition::{start, FirstStart, Start};

/// The header of a commit, and of no other write, that names its log.
pub(super) const HEADER: &str = "Vejas-Log";

/// What a broker says of a log: the cluster's id and the topic's id. A broker
/// before Kafka 2.8 gives no topic id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Log {
    pub cluster: Option<String>,
    pub topic: Option<[u8; 16]>,
}

/// How a log is another one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Other {
    /// The same cluster, another topic id: the topic was made again.
    Topic,
    Cluster,
}

impl Log {
    pub fn of(topic: &Topic) -> Log {
        Log::new(topic.cluster_id.as_deref(), topic.topic_id)
    }

    /// The cluster's id is the broker's text, and goes into a header: without
    /// its control characters and the spaces at its ends.
    fn new(cluster: Option<&str>, topic: Option<[u8; 16]>) -> Log {
        let cluster = cluster.map(|id| id.chars().filter(|c| !c.is_control()).take(128).collect::<String>().trim().to_string());
        Log { cluster: cluster.filter(|id| !id.is_empty()), topic }
    }

    /// `<cluster id>/<topic id in hexadecimal>`, an empty part where the
    /// broker says none.
    pub fn written(&self) -> String {
        format!("{}/{}", self.cluster.as_deref().unwrap_or(""), self.topic.map(hex).unwrap_or_default())
    }

    pub fn read(written: &str) -> Log {
        let (cluster, topic) = written.rsplit_once('/').unwrap_or((written, ""));
        Log::new(Some(cluster), unhex(topic))
    }

    /// Whether this log and `now` are two: what one of them does not say is
    /// not compared.
    pub fn other(&self, now: &Log) -> Option<Other> {
        let differ = |a: bool, b: bool, same: bool| a && b && !same;
        if differ(self.cluster.is_some(), now.cluster.is_some(), self.cluster == now.cluster) {
            Some(Other::Cluster)
        } else if differ(self.topic.is_some(), now.topic.is_some(), self.topic == now.topic) {
            Some(Other::Topic)
        } else {
            None
        }
    }

    /// Whether `now`, the same log, says an id this name does not.
    fn says_less_than(&self, now: &Log) -> bool {
        (self.cluster.is_none() && now.cluster.is_some()) || (self.topic.is_none() && now.topic.is_some())
    }

    /// This name, with the ids of `now` it does not say.
    fn filled_by(&self, now: &Log) -> Log {
        Log { cluster: self.cluster.clone().or_else(|| now.cluster.clone()), topic: self.topic.or(now.topic) }
    }

    /// As a line says it.
    pub fn said(&self) -> String {
        let cluster = self.cluster.as_deref().unwrap_or("not said");
        format!("cluster {cluster}, topic id {}", self.topic.map(hex).as_deref().unwrap_or("not said"))
    }
}

fn hex(id: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(id))
}

fn unhex(text: &str) -> Option<[u8; 16]> {
    let hex = text.len() == 32 && text.bytes().all(|b| b.is_ascii_hexdigit());
    hex.then(|| u128::from_str_radix(text, 16).ok().map(u128::to_be_bytes)).flatten()
}

/// What a partition's commit says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Commit {
    None,
    /// The next offset, and the log it names: none for a commit written
    /// without its header.
    At(i64, Option<Log>),
    /// A value that is no offset.
    Unreadable(String),
}

/// A commit, from the value and the header of its key's last write. An offset
/// is a whole number of 0 or more, spaces around it apart.
pub(super) fn commit_of(written: Option<(&[u8], Option<&str>)>) -> Commit {
    let Some((value, log)) = written else { return Commit::None };
    let text = String::from_utf8_lossy(value);
    match text.trim().parse::<i64>() {
        Ok(at) if at >= 0 => Commit::At(at, log.map(Log::read)),
        _ => Commit::Unreadable(super::publish::clip(&text)),
    }
}

/// Where a partition starts in the log in front of it.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// `committed` is what VEJAS_OFFSETS holds for this log; None has the
    /// position written at once, with the log's name.
    From { start: Start, committed: Option<i64> },
    /// The commit is no offset: the partition holds until it is one.
    Held(String),
}

/// A commit of this log, or without a name, is gone on from. One of a topic
/// made again since starts at the earliest record, whatever START says; one
/// of another cluster is a first start on this one, as `first` has it. With no
/// commit, a partition starts where the run `was` on it, if it says.
pub(super) fn place(commit: &Commit, log: &Log, part: u32, first: &FirstStart, was: Option<i64>) -> Place {
    let (start, committed) = match commit {
        Commit::Unreadable(value) => return Place::Held(value.clone()),
        Commit::None => (start(was, part, first), None),
        Commit::At(at, named) => match named.as_ref().and_then(|named| named.other(log)) {
            Some(Other::Topic) => (Start::Earliest, None),
            Some(Other::Cluster) => (start(None, part, first), None),
            None => {
                let named = named.as_ref().is_some_and(|named| !named.says_less_than(log));
                (start(Some(*at), part, first), named.then_some(*at))
            }
        },
    };
    Place::From { start, committed }
}

/// What becomes of the record of the unit's first start, which names `kept`,
/// when the log in front is `now`.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Record {
    Stands,
    /// Written again with this name, and nothing else changed.
    Named(Log),
    /// It is of another log: replaced, and said.
    Replaced(Log, Other),
}

pub(super) fn record(kept: Option<&Log>, now: &Log) -> Record {
    let Some(kept) = kept else { return Record::Named(now.clone()) };
    match kept.other(now) {
        Some(other) => Record::Replaced(kept.clone(), other),
        None if kept.says_less_than(now) => Record::Named(kept.filled_by(now)),
        None => Record::Stands,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: [u8; 16] = [0xab; 16];
    const B: [u8; 16] = [2; 16];

    fn log(cluster: &str, topic: Option<[u8; 16]>) -> Log {
        Log::new(Some(cluster), topic)
    }

    #[test]
    fn a_name_is_written_and_read_back() {
        let full = log("MkU3OEVB", Some(A));
        assert_eq!(full.written(), "MkU3OEVB/abababababababababababababababab");
        for name in [full, log("MkU3OEVB", None), log("", Some(B)), Log::default()] {
            assert_eq!(Log::read(&name.written()), name);
        }
        assert_eq!(Log::default().written(), "/");
        // what is not a topic id is none, and a control character goes
        assert_eq!(Log::read("c/xyz"), log("c", None));
        assert_eq!(Log::read("c"), log("c", None));
        assert_eq!(log(" a\r\nb ", None).written(), "ab/");
    }

    // Two names are of two logs when both say an id and they differ.
    #[test]
    fn what_one_name_does_not_say_is_not_compared() {
        let now = log("c", Some(A));
        for same in [now.clone(), log("c", None), log("", Some(A)), Log::default()] {
            assert_eq!(same.other(&now), None, "{same:?}");
            assert_eq!(now.other(&same), None, "{same:?}");
        }
        assert_eq!(log("c", Some(B)).other(&now), Some(Other::Topic));
        assert_eq!(log("", Some(B)).other(&now), Some(Other::Topic));
        assert_eq!(log("d", Some(A)).other(&now), Some(Other::Cluster));
        assert_eq!(log("d", Some(B)).other(&now), Some(Other::Cluster));
        assert_eq!(log("d", None).other(&now), Some(Other::Cluster));
    }

    #[test]
    fn a_commit_is_an_offset_or_is_unreadable() {
        let of = |value: &str| commit_of(Some((value.as_bytes(), None)));
        assert_eq!(commit_of(None), Commit::None);
        assert_eq!(of("5"), Commit::At(5, None));
        assert_eq!(of("  5\n"), Commit::At(5, None));
        assert_eq!(of("0"), Commit::At(0, None));
        for no in ["5,", "5.0", "-3", "", " ", "\"5\"", "0x5", "9223372036854775808"] {
            assert_eq!(of(no), Commit::Unreadable(no.to_string()), "{no:?}");
        }
        assert_eq!(commit_of(Some((b"7", Some("c/")))), Commit::At(7, Some(log("c", None))));
    }

    // A run that knew where it was on a partition starts it there when no
    // commit says otherwise, on a partition added since the first start too.
    #[test]
    fn a_partition_with_no_commit_starts_where_the_run_was() {
        let now = log("c", Some(A));
        let first = FirstStart { parts: 2, latest: [(0, 40)].into() };
        let from = |start, committed| Place::From { start, committed };
        assert_eq!(place(&Commit::None, &now, 0, &first, Some(55)), from(Start::At(55), None));
        assert_eq!(place(&Commit::None, &now, 2, &first, Some(9)), from(Start::At(9), None));
        assert_eq!(place(&Commit::At(12, None), &now, 0, &first, Some(55)), from(Start::At(12), None));
        assert_eq!(place(&Commit::At(12, Some(log("c", Some(B)))), &now, 0, &first, Some(55)), from(Start::Earliest, None));
    }

    // Each commit against the log in front, under START=latest, whose record
    // of the first start holds offset 40.
    #[test]
    fn a_partition_starts_by_the_log_its_commit_names() {
        let now = log("c", Some(A));
        let first = FirstStart { parts: 2, latest: [(0, 40), (1, 7)].into() };
        let at = |commit: Commit| place(&commit, &now, 0, &first, None);
        let from = |start, committed| Place::From { start, committed };
        assert_eq!(at(Commit::None), from(Start::At(40), None));
        // of this log: on at its number
        assert_eq!(at(Commit::At(12, Some(now.clone()))), from(Start::At(12), Some(12)));
        // no name, or an id short: on at its number, and written at once
        assert_eq!(at(Commit::At(12, None)), from(Start::At(12), None));
        assert_eq!(at(Commit::At(12, Some(log("c", None)))), from(Start::At(12), None));
        // a broker that says less than the commit: it stands as it is
        let less = log("c", None);
        assert_eq!(place(&Commit::At(12, Some(now.clone())), &less, 0, &first, None), from(Start::At(12), Some(12)));
        // a topic made again: its earliest, whatever START says
        assert_eq!(at(Commit::At(12, Some(log("c", Some(B))))), from(Start::Earliest, None));
        // another cluster: a first start on it, by START
        assert_eq!(at(Commit::At(12, Some(log("d", Some(B))))), from(Start::At(40), None));
        assert_eq!(place(&Commit::At(12, Some(log("d", None))), &now, 5, &first, None), from(Start::Earliest, None));
        // no offset: held, whatever the log
        assert_eq!(at(Commit::Unreadable("5,".into())), Place::Held("5,".into()));
    }

    #[test]
    fn the_record_of_the_first_start_is_kept_named_or_replaced() {
        let now = log("c", Some(A));
        assert_eq!(record(None, &now), Record::Named(now.clone()));
        assert_eq!(record(Some(&now), &now), Record::Stands);
        assert_eq!(record(Some(&now), &log("c", None)), Record::Stands);
        assert_eq!(record(Some(&log("c", None)), &now), Record::Named(now.clone()));
        let made_again = log("c", Some(B));
        assert_eq!(record(Some(&made_again), &now), Record::Replaced(made_again.clone(), Other::Topic));
        let elsewhere = log("d", Some(B));
        assert_eq!(record(Some(&elsewhere), &now), Record::Replaced(elsewhere.clone(), Other::Cluster));
    }
}
