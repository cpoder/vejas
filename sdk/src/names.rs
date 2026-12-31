//! What a deployment keeps on the bus, and under which names: a deployment is
//! its stream (`VEJAS_STREAM`, `VEJAS` by default) and its subject root
//! (`VEJAS_SUBJECT_ROOT`, `vx` by default). Every bucket, object store and
//! stream of its own is named here and nowhere else.

use std::sync::OnceLock;

use crate::bus;

/// The stream's name when none is set, and the subject root's.
pub const DEFAULT_STREAM: &str = "VEJAS";
const DEFAULT_ROOT: &str = "vx";

pub struct Names {
    /// The stream that holds the deployment's subjects, `<root>.>`.
    pub stream: String,
    pub root: String,
    pub leases: String,
    pub offsets: String,
    pub detect_state: String,
    pub versions: String,
    pub proposals: String,
    /// The start of each flow's `remember` bucket.
    pub seen: String,
    /// How many runs of a message that came back began (ADR-0015).
    pub runs: String,
    pub dlq_root: String,
    pub audit_root: String,
    pub traces_root: String,
    /// A public runtime's trace record (ADR-0041).
    pub traces_public_root: String,
}

/// A stream of the deployment's own records, on a root beside its subjects'.
/// Its name is asked for with [`stream_of`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Record {
    Letters,
    Audit,
    Traces,
    PublicTraces,
}

impl Record {
    /// What ends its stream's name, and what ends its subjects' root.
    fn ends(self) -> (&'static str, &'static str) {
        match self {
            Record::Letters => ("DLQ", "dlq"),
            Record::Audit => ("AUDIT", "audit"),
            Record::Traces => ("TRACES", "trace"),
            Record::PublicTraces => ("TRACES_PUBLIC", "trace_public"),
        }
    }
}

impl Names {
    pub fn new(stream: &str, root: &str) -> Names {
        let own = |what: &str| format!("{stream}_{what}");
        let beside = |what: Record| format!("{root}{}", what.ends().1);
        Names {
            stream: stream.to_string(),
            root: root.to_string(),
            leases: own("LEASES"),
            offsets: own("OFFSETS"),
            detect_state: own("DETECT_STATE"),
            versions: own("VERSIONS"),
            proposals: own("PROPOSALS"),
            seen: own("SEEN_"),
            runs: own("RUNS"),
            dlq_root: beside(Record::Letters),
            audit_root: beside(Record::Audit),
            traces_root: beside(Record::Traces),
            traces_public_root: beside(Record::PublicTraces),
        }
    }

    /// Whether `stream` is one that this deployment keeps: its own, that of a
    /// bucket or object store of its, or one of its records under its own
    /// name.
    pub fn keeps(&self, stream: &str) -> bool {
        let buckets = [&self.leases, &self.offsets, &self.versions, &self.proposals, &self.runs];
        let records = [Record::Letters, Record::Audit, Record::Traces, Record::PublicTraces];
        stream == self.stream
            || stream.strip_prefix("KV_").is_some_and(|b| buckets.iter().any(|own| *own == b) || b.starts_with(&self.seen))
            || stream.strip_prefix("OBJ_") == Some(self.detect_state.as_str())
            || records.iter().any(|record| stream == format!("{}_{}", self.stream, record.ends().0))
    }

    /// The subjects under which this deployment's records are read: those of
    /// its root. A deployment of the default stream with another root reads
    /// those of the default root beside them, where its stream holds them too.
    pub fn filters(&self, record: Record) -> Vec<String> {
        let end = record.ends().1;
        let mut filters = vec![format!("{}{end}.>", self.root)];
        if self.stream == DEFAULT_STREAM && self.root != DEFAULT_ROOT {
            filters.push(format!("{DEFAULT_ROOT}{end}.>"));
        }
        filters
    }

    /// The stream's name starts the name of every bucket, and the root every
    /// subject: one the bus does not take is said at the start.
    pub fn check(&self) -> Result<(), String> {
        let takes = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
        if self.stream.is_empty() || !self.stream.chars().all(takes) {
            return Err(format!("VEJAS_STREAM={:?} is not a stream's name: letters, digits, '-' and '_' only", self.stream));
        }
        let root = &self.root;
        let why = if root.chars().any(|c| c.is_whitespace() || c.is_control()) {
            "a subject holds no white space nor control character"
        } else if root.split('.').any(|token| matches!(token, "" | "*" | ">")) {
            "no token of it is empty, `*` or `>`"
        } else if root.starts_with('$') {
            "what begins with `$` is the bus's own"
        } else {
            return Ok(());
        };
        Err(format!("VEJAS_SUBJECT_ROOT={root:?} cannot begin a subject: {why}"))
    }
}

/// This process's names, read from the environment once.
pub fn here() -> &'static Names {
    static HERE: OnceLock<Names> = OnceLock::new();
    HERE.get_or_init(|| {
        let set = |name: &str, default: &str| std::env::var(name).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string());
        Names::new(&set("VEJAS_STREAM", DEFAULT_STREAM), &set("VEJAS_SUBJECT_ROOT", DEFAULT_ROOT))
    })
}

/// The bus: `NATS_URL`, or the server's own port on this machine. In a unit
/// test that port is closed, so no test reaches a bus it was not given. Read
/// through [`crate::bus_url!`], which knows whether its crate is under test.
pub fn bus_url(in_a_unit_test: bool) -> String {
    let port = if in_a_unit_test { 1 } else { 4222 };
    std::env::var("NATS_URL").unwrap_or_else(|_| format!("nats://127.0.0.1:{port}"))
}

/// The bus this process talks to ([`names::bus_url`](crate::names::bus_url)).
#[macro_export]
macro_rules! bus_url {
    () => {
        $crate::names::bus_url(cfg!(test))
    };
}

/// Which stream a deployment keeps a record in.
#[derive(Debug, PartialEq)]
enum Choice {
    /// `<stream>_X` is there.
    Own,
    /// `<stream>_X` is there and lacks the subjects of this root: it gains them.
    Gains,
    /// `VEJAS_X` holds the subjects of this root, which no other stream can
    /// then hold: it is this deployment's, whatever it is called.
    Older,
    /// `<stream>_X` is to be made.
    Make,
}

/// `own`, `older`: the subjects of `<stream>_X` and of `VEJAS_X`, None for one
/// that is not there. `wanted`: those of this deployment's root.
fn choose(own: Option<&[String]>, older: Option<&[String]>, wanted: &str) -> Choice {
    let holds = |subjects: &[String]| subjects.iter().any(|s| s == wanted);
    match own {
        Some(subjects) if holds(subjects) => Choice::Own,
        Some(_) => Choice::Gains,
        None if older.is_some_and(holds) => Choice::Older,
        None => Choice::Make,
    }
}

/// The name of the stream this deployment keeps `record` in, asked of the bus
/// until it answers, then kept. It makes no stream: whoever writes does.
pub fn stream_of(js: &bus::JetStream, record: Record) -> Result<&'static str, String> {
    static KEPT: [OnceLock<String>; 4] = [OnceLock::new(), OnceLock::new(), OnceLock::new(), OnceLock::new()];
    let kept = &KEPT[record as usize];
    if let Some(name) = kept.get() {
        return Ok(name);
    }
    let here = here();
    let (end, root_end) = record.ends();
    let (own, older) = (format!("{}_{end}", here.stream), format!("{DEFAULT_STREAM}_{end}"));
    let wanted = format!("{}{root_end}.>", here.root);
    let subjects = js.stream_subjects_if_any(&own)?;
    let olders = match &subjects {
        None if own != older => js.stream_subjects_if_any(&older)?,
        _ => None,
    };
    let name = match choose(subjects.as_deref(), olders.as_deref(), &wanted) {
        Choice::Gains => {
            js.add_stream_subject(&own, &wanted)?;
            own
        }
        Choice::Older => older,
        Choice::Own | Choice::Make => own,
    };
    Ok(kept.get_or_init(|| name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn a_deployment_keeps_its_own_streams_and_no_other_ones() {
        let own = [
            "A",
            "KV_A_LEASES",
            "KV_A_OFFSETS",
            "KV_A_VERSIONS",
            "KV_A_PROPOSALS",
            "KV_A_RUNS",
            "KV_A_SEEN_orders",
            "OBJ_A_DETECT_STATE",
            "A_DLQ",
            "A_AUDIT",
            "A_TRACES",
            "A_TRACES_PUBLIC",
        ];
        let (a, b) = (Names::new("A", "a"), Names::new("A_B", "b"));
        for stream in own {
            assert!(a.keeps(stream), "{stream}");
            assert!(!b.keeps(stream), "{stream}");
            assert!(!a.keeps(&stream.replacen('A', "A_B", 1)), "{stream}");
        }
        for stream in ["KV_A_OTHER", "OBJ_A_LEASES", "A_LEASES", "VEJAS_DLQ"] {
            assert!(!a.keeps(stream), "{stream}");
        }
    }

    #[test]
    fn the_default_names() {
        let n = Names::new(DEFAULT_STREAM, "vx");
        let buckets = [&n.leases, &n.offsets, &n.detect_state, &n.versions, &n.proposals, &n.seen, &n.runs];
        let named = ["VEJAS_LEASES", "VEJAS_OFFSETS", "VEJAS_DETECT_STATE", "VEJAS_VERSIONS", "VEJAS_PROPOSALS", "VEJAS_SEEN_", "VEJAS_RUNS"];
        assert_eq!(buckets, named);
        let roots = [&n.dlq_root, &n.audit_root, &n.traces_root, &n.traces_public_root];
        assert_eq!(roots, ["vxdlq", "vxaudit", "vxtrace", "vxtrace_public"]);
        assert_eq!(n.filters(Record::Letters), ["vxdlq.>"]);
    }

    #[test]
    fn two_deployments_share_no_name_and_a_name_the_bus_refuses_is_said() {
        let (a, b) = (Names::new("A", "a"), Names::new("B", "b"));
        assert_eq!((a.leases.as_str(), a.dlq_root.as_str()), ("A_LEASES", "adlq"));
        assert!(a.versions != b.versions && a.traces_root != b.traces_root);
        assert_eq!(a.filters(Record::Audit), ["aaudit.>"]);
        assert_eq!(Names::new(DEFAULT_STREAM, "a").filters(Record::Traces), ["atrace.>", "vxtrace.>"]);
        assert!(a.check().is_ok() && Names::new("prod-2_eu", "vx").check().is_ok());
        for bad in ["", "a.b", "a b", "a>", "a*", "é"] {
            assert!(Names::new(bad, "vx").check().is_err(), "{bad}");
        }
    }

    #[test]
    fn a_root_that_cannot_begin_a_subject_is_said() {
        for good in ["vx", "acme.prod", "a-1_b", "a.$b"] {
            assert!(Names::new("S", good).check().is_ok(), "{good}");
        }
        for bad in ["", "a b", "a\tb", "*", "a.>", "a.*.b", ".a", "a.", "a..b", "$a", "$JS.API"] {
            let why = Names::new("S", bad).check().expect_err(bad);
            assert!(why.starts_with(&format!("VEJAS_SUBJECT_ROOT={bad:?} ")), "{why}");
        }
    }

    #[test]
    fn a_record_stays_in_the_stream_that_holds_its_subjects() {
        let of = |subjects: &[&str]| Some(subjects.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        let pick = |own: &Option<Vec<String>>, older: &Option<Vec<String>>| choose(own.as_deref(), older.as_deref(), "vxdlq.>");
        let (here, other) = (of(&["vxdlq.>"]), of(&["adlq.>"]));
        assert_eq!(pick(&here, &None), Choice::Own);
        assert_eq!(pick(&here, &here), Choice::Own);
        assert_eq!(pick(&other, &None), Choice::Gains);
        assert_eq!(pick(&None, &here), Choice::Older);
        assert_eq!(pick(&None, &of(&["adlq.>", "vxdlq.>"])), Choice::Older);
        assert_eq!(pick(&None, &other), Choice::Make);
        assert_eq!(pick(&None, &None), Choice::Make);
    }

    /// No file but this one writes a whole name: a test may, about the default
    /// ones.
    #[test]
    fn only_this_file_writes_a_whole_name() {
        fn read(dir: &Path, found: &mut Vec<String>) {
            let whole = ["LEASES\"", "OFFSETS\"", "DETECT_STATE\"", "VERSIONS\"", "PROPOSALS\"", "SEEN_", "RUNS\"", "DLQ\"", "AUDIT\"", "TRACES_PUBLIC\""];
            let mut literals: Vec<String> = whole.iter().map(|w| format!("\"VEJAS_{w}")).collect();
            literals.extend(["\"vxdlq", "\"vxaudit", "\"vxtrace"].map(String::from));
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    if !path.ends_with("tests") {
                        read(&path, found);
                    }
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") || path.ends_with("names.rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                // a file's tests come last
                let code = text.split("#[cfg(test)]\nmod ").next().unwrap_or_default();
                for literal in literals.iter().filter(|literal| code.contains(literal.as_str())) {
                    found.push(format!("{}: {literal}", path.display()));
                }
            }
        }
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut found = Vec::new();
        for dir in ["core/src", "sdk/src", "connectors/amqp/src", "connectors/mq/src", "connectors/salesforce/src", "connectors/sap-rfc/src"] {
            read(&repo.join(dir), &mut found);
        }
        assert!(found.is_empty(), "{found:#?}");
    }
}
