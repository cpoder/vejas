//! The numbers a process reads from its environment, each with its bounds, in
//! one table. A value out of them ends the process at its start ([`check`],
//! [`check_runtime`]). The other variables are texts, checked where they are
//! read ([`TEXTS`]). The page of the environment variables shows the table,
//! and a test holds the two together.

use crate::settings::{letters_apart, YEAR_SECS};

/// Who refuses a value at the start.
#[derive(Clone, Copy, PartialEq)]
pub enum CheckedBy {
    /// The kit reads it: the runtime and the standalone connectors.
    Kit,
    /// The runtime alone reads it.
    Runtime,
    /// The runtime's reader refuses it, with a text of its own.
    Reader,
}

pub struct Variable {
    pub name: &'static str,
    unit: &'static str,
    /// A number with a fraction, or a whole one.
    fraction: bool,
    least: f64,
    most: Most,
    default: Option<u64>,
    /// What holds with no value, where that is no number of the table's.
    unset: &'static str,
    /// The only values taken within the bounds; empty for every one of them.
    among: &'static [u64],
    by: CheckedBy,
}

/// The most a variable takes. A whole one is kept exact: an `f64` is not past
/// 2^53.
#[derive(Clone, Copy)]
enum Most {
    Whole(u64),
    Fraction(f64),
}

const ANY: u64 = i64::MAX as u64;
const DAY_SECS: u64 = 86_400;
/// The longest a stream is asked to keep a message, short of for ever.
const KEPT_SECS: u64 = 100 * YEAR_SECS;

const fn whole(name: &'static str, unit: &'static str, default: u64, least: u64, most: u64, by: CheckedBy) -> Variable {
    Variable { name, unit, fraction: false, least: least as f64, most: Most::Whole(most), default: Some(default), unset: "", among: &[], by }
}

const fn unless_set(mut variable: Variable, unset: &'static str) -> Variable {
    variable.default = None;
    variable.unset = unset;
    variable
}

/// A whole number that is one of `among`, listed from the smallest.
const fn one_of(mut variable: Variable, among: &'static [u64]) -> Variable {
    variable.among = among;
    variable
}

const fn fraction(name: &'static str, unit: &'static str, unset: &'static str, least: f64, most: f64, by: CheckedBy) -> Variable {
    Variable { name, unit, fraction: true, least, most: Most::Fraction(most), default: None, unset, among: &[], by }
}

use CheckedBy::{Kit, Reader, Runtime};

pub const NUMBERS: &[Variable] = &[
    fraction("VEJAS_ACK_WAIT_SECS", "seconds", "30", 0.1, DAY_SECS as f64, Kit),
    whole("VEJAS_DLQ_EVENT_SECS", "seconds", 60, 0, YEAR_SECS, Kit),
    whole("VEJAS_LEASE_TTL_SECS", "seconds", 10, 1, YEAR_SECS, Kit),
    unless_set(whole("VEJAS_STREAM_MAX_AGE_SECS", "seconds", 0, 0, KEPT_SECS, Kit), "for ever"),
    unless_set(whole("VEJAS_STREAM_MAX_BYTES", "bytes", 0, 0, ANY, Kit), "no limit"),
    fraction("OTEL_TRACES_SAMPLER_ARG", "fraction", "1", 0.0, 1.0, Kit),
    // an even number of copies stops as soon as the odd one below it does
    one_of(whole("VEJAS_REPLICAS", "copies", 1, 1, 5, Kit), &[1, 3, 5]),
    whole("VEJAS_STATUS_SECS", "seconds", 60, 1, YEAR_SECS, Runtime),
    whole("VEJAS_BEHIND_SECS", "seconds", 600, 1, YEAR_SECS, Runtime),
    whole("VEJAS_SNAPSHOT_SECS", "seconds", 5, 1, YEAR_SECS, Runtime),
    whole("VEJAS_SNAPSHOT_ACKS", "messages", 10_000, 1, ANY, Runtime),
    whole("VEJAS_IDLE_CLOSE_SECS", "seconds", 60, 0, YEAR_SECS, Runtime),
    unless_set(whole("VEJAS_DETECT_MAX_RUNS", "runs", 0, 1, ANY, Runtime), "10000"),
    whole("VEJAS_RUN_SECS", "seconds", 300, 1, YEAR_SECS, Runtime),
    whole("VEJAS_RUNS_MAX_BYTES", "bytes", 1 << 30, 1, ANY, Runtime),
    whole("VEJAS_TOOL_CALLS_MAX", "calls", 20, 1, 1000, Runtime),
    whole("VEJAS_EVENTS_MAX_BYTES", "bytes", 32 << 20, 1, ANY, Runtime),
    whole("VEJAS_HTTP_MAX_INFLIGHT", "requests", 256, 1, 65_536, Runtime),
    whole("VEJAS_HTTP_MAX_BODY_BYTES", "bytes", 8 << 20, 1, 1 << 30, Runtime),
    whole("VEJAS_HTTP_TIMEOUT_SECS", "seconds", 30, 1, DAY_SECS, Runtime),
    whole("VEJAS_HTTP_HEAD_TIMEOUT_SECS", "seconds", 10, 1, DAY_SECS, Runtime),
    whole("VEJAS_HTTP_IDLE_TIMEOUT_SECS", "seconds", 15, 1, DAY_SECS, Runtime),
    whole("VEJAS_HTTP_BODY_PAUSE_SECS", "seconds", 10, 1, DAY_SECS, Runtime),
    whole("VEJAS_HTTP_MAX_CONNECTIONS", "connections", 512, 1, 65_536, Runtime),
    unless_set(
        whole("VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS", "connections", 0, 0, 65_536, Runtime),
        "half of the connections",
    ),
    whole("VEJAS_TRACES_MAX_HOPS", "hops", 100_000, 1, ANY, Runtime),
    whole("VEJAS_TRACES_MAX_BYTES", "bytes", 256 << 20, 1, ANY, Runtime),
    whole("VEJAS_TRACES_MAX_AGE_SECS", "seconds", 7 * DAY_SECS, 1, KEPT_SECS, Runtime),
    whole("OTEL_BSP_SCHEDULE_DELAY", "milliseconds", 1000, 0, DAY_SECS * 1000, Runtime),
    whole("OTEL_BSP_MAX_QUEUE_SIZE", "spans", 4096, 1, 1 << 20, Runtime),
    whole("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "spans", 512, 1, 1 << 20, Runtime),
    whole("OTEL_EXPORTER_OTLP_TIMEOUT", "milliseconds", 10_000, 1, DAY_SECS * 1000, Runtime),
    whole("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "milliseconds", 10_000, 1, DAY_SECS * 1000, Runtime),
    whole("VEJAS_STOP_SECS", "seconds", 5, 1, 600, Reader),
    whole("VEJAS_DRAIN_SECS", "seconds", 0, 0, 300, Runtime),
    // the standalone connectors
    whole("VEJAS_AMQP_WAIT_SECS", "seconds", 3, 1, 3600, Reader),
    whole("VEJAS_MQ_WAIT_SECS", "seconds", 3, 1, 3600, Reader),
    whole("VEJAS_AGENT_RATE", "calls a minute", 60, 1, 10_000, Reader),
    // and no more than VEJAS_HTTP_MAX_INFLIGHT
    whole("VEJAS_AGENT_INFLIGHT", "requests", 2, 1, 65_536, Reader),
    whole("VEJAS_CANARIES", "canaries", 2, 1, 64, Reader),
    whole("VEJAS_PROPOSALS_PENDING_MAX", "proposals", 20, 1, 10_000, Reader),
    whole("VEJAS_PROPOSALS_MAX_AGE_SECS", "seconds", 7 * DAY_SECS, 10, 10 * YEAR_SECS, Reader),
    whole("VEJAS_PROPOSALS_MAX_BYTES", "bytes", 128 << 20, 1, ANY, Reader),
    // and no more than half VEJAS_PROPOSALS_MAX_AGE_SECS
    whole("VEJAS_ACTION_TTL_SECS", "seconds", 900, 30, 5 * YEAR_SECS, Reader),
    // and a power of two
    whole("VEJAS_KAFKA_DECODE_BYTES", "bytes", 32 << 20, 1 << 20, ANY, Reader),
    whole("VEJAS_KAFKA_DECODES", "fetches", 2, 1, 64, Reader),
];

/// Every other variable that the runtime, the kit or a standalone connector
/// reads, or that is given to a command.
pub const TEXTS: &[&str] = &[
    "HOSTNAME",
    "NATS_URL",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_SERVICE_NAME",
    "OTEL_TRACES_SAMPLER",
    "PATH",
    "SLACK_WEBHOOK_URL",
    "SSL_CERT_DIR",
    "SSL_CERT_FILE",
    "VAULT_ADDR",
    "VAULT_TOKEN",
    "VEJAS_AGENT_CMD",
    "VEJAS_AGENT_TOKEN",
    "VEJAS_AMQP_COMPETING",
    "VEJAS_AMQP_DEDUPE_MESSAGE_ID",
    "VEJAS_AMQP_DURABLE",
    "VEJAS_AMQP_EXCHANGE",
    "VEJAS_AMQP_KEY_ROUTES",
    "VEJAS_AMQP_MODE",
    "VEJAS_AMQP_QUEUE",
    "VEJAS_AMQP_ROUTING_KEY",
    "VEJAS_AMQP_SUBJECT",
    "VEJAS_AMQP_TLS_CA",
    "VEJAS_AMQP_TLS_SERVER_NAME",
    "VEJAS_AMQP_UNIT",
    "VEJAS_AMQP_URL",
    "VEJAS_API_CLIENTS_FILE",
    "VEJAS_API_DESCRIPTION",
    "VEJAS_API_TITLE",
    "VEJAS_API_VERSION",
    "VEJAS_APPROVAL_TOKEN",
    "VEJAS_ASKPASS",
    "VEJAS_BUNDLE",
    "VEJAS_CLUSTER",
    "VEJAS_CONTROL_ROOT",
    "VEJAS_EMIT_ID",
    "VEJAS_EMIT_IDS",
    "VEJAS_ENVIRONMENT",
    "VEJAS_HEADERS",
    "VEJAS_HOSTS",
    "VEJAS_HTTP_ADDR",
    "VEJAS_INSTANCE",
    "VEJAS_KEY",
    "VEJAS_LOG_FORMAT",
    "VEJAS_MESSAGE",
    "VEJAS_MQ_COMPETING",
    "VEJAS_MQ_DEDUPE_MESSAGE_ID",
    "VEJAS_MQ_DEDUP_FIELD",
    "VEJAS_MQ_DURABLE",
    "VEJAS_MQ_LIB",
    "VEJAS_MQ_MODE",
    "VEJAS_MQ_PASSWORD",
    "VEJAS_MQ_QMGR",
    "VEJAS_MQ_QUEUE",
    "VEJAS_MQ_SUBJECT",
    "VEJAS_MQ_USER",
    "VEJAS_PUBLIC",
    "VEJAS_READ_TOKEN",
    "VEJAS_REQUIRE_APPROVAL",
    "VEJAS_ROOT",
    "VEJAS_SECRETS_FILE",
    "VEJAS_STREAM",
    "VEJAS_SUBJECT",
    "VEJAS_SUBJECT_ROOT",
    "VEJAS_TENANT",
    "VEJAS_TIME",
    "VEJAS_TLS_CERT_FILE",
    "VEJAS_TLS_CLIENT_CA_FILE",
    "VEJAS_TLS_KEY_FILE",
    "VEJAS_TOKEN",
    "VEJAS_TRACES",
    "VEJAS_TRACES_PAYLOADS",
    "VEJAS_VAULT_MOUNT",
];

fn variable(name: &str) -> &'static Variable {
    NUMBERS.iter().find(|v| v.name == name).unwrap_or_else(|| panic!("{name} is not in the table of numbers"))
}

impl Variable {
    fn takes(&self) -> String {
        if let [first @ .., last] = self.among {
            let first: Vec<String> = first.iter().map(u64::to_string).collect();
            return format!("{} or {last}", first.join(", "));
        }
        let most = match self.most {
            Most::Whole(n) => n.to_string(),
            Most::Fraction(n) => n.to_string(),
        };
        match (self.fraction, self.unit) {
            (true, "fraction") => format!("a fraction from {} to {most}", self.least),
            (true, unit) => format!("a number of {unit} from {} to {most}", self.least),
            (false, unit) if matches!(self.most, Most::Whole(ANY)) => format!("a whole number of {unit}, {} or more", self.least),
            (false, unit) => format!("a whole number of {unit} from {} to {most}", self.least),
        }
    }

    fn refused(&self) -> String {
        format!("{} is not {}: refusing to start", self.name, self.takes())
    }

    /// `value` as this variable takes it; no value, or an empty one, is None.
    fn read<T: std::str::FromStr + Copy>(&self, value: Option<&str>, within: impl Fn(T) -> bool) -> Result<Option<T>, String> {
        match given(value) {
            None => Ok(None),
            Some(v) => v.parse().ok().filter(|&n| within(n)).map(Some).ok_or_else(|| self.refused()),
        }
    }

    fn whole_of(&self, value: Option<&str>) -> Result<Option<u64>, String> {
        let Most::Whole(most) = self.most else { panic!("{} takes a fraction", self.name) };
        let listed = |n| self.among.is_empty() || self.among.contains(&n);
        self.read(value, |n: u64| n >= self.least as u64 && n <= most && listed(n))
    }

    fn fraction_of(&self, value: Option<&str>) -> Result<Option<f64>, String> {
        let Most::Fraction(most) = self.most else { panic!("{} takes a whole number", self.name) };
        self.read(value, |n: f64| n >= self.least && n <= most)
    }

    fn check(&self, value: Option<&str>) -> Result<(), String> {
        match self.fraction {
            true => self.fraction_of(value).map(drop),
            false => self.whole_of(value).map(drop),
        }
    }

    /// The row of this variable on the page of the environment variables.
    pub fn row(&self) -> String {
        let default = match self.default {
            Some(n) => n.to_string(),
            None => self.unset.to_string(),
        };
        format!("| `{}` | {} | {default} |", self.name, self.takes())
    }
}

/// `value` of a variable, no blank around it. An empty one is no value.
pub fn given(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|v| !v.is_empty())
}

/// A variable as it is set. One that is no text reads as a text that no number
/// is.
pub fn set_as(name: &str) -> Option<String> {
    std::env::var_os(name).map(|v| v.to_string_lossy().into_owned())
}

/// The bounds of a whole number.
pub fn bounds(name: &str) -> (u64, u64) {
    let v = variable(name);
    match v.most {
        Most::Whole(most) => (v.least as u64, most),
        Most::Fraction(_) => panic!("{name} takes a fraction"),
    }
}

/// `value` of the whole number `name`, when it is one within its bounds. The
/// start refuses the others, so a reader takes them as no value.
pub fn set_of(name: &str, value: Option<&str>) -> Option<u64> {
    variable(name).whole_of(value).ok().flatten()
}

/// `value` of `name`, or its default.
pub fn number_of(name: &str, value: Option<&str>) -> u64 {
    set_of(name, value).or(variable(name).default).unwrap_or_default()
}

/// The number that the environment sets for `name`, if it does.
pub fn set(name: &str) -> Option<u64> {
    set_of(name, set_as(name).as_deref())
}

/// The number for `name`: the environment's, or its default.
pub fn number(name: &str) -> u64 {
    number_of(name, set_as(name).as_deref())
}

/// The number with a fraction that the environment sets for `name`.
pub fn decimal(name: &str) -> Option<f64> {
    variable(name).fraction_of(set_as(name).as_deref()).ok().flatten()
}

/// The names that look like one the runtime reads, each with that one.
fn near(set: impl Iterator<Item = String>) -> Vec<(String, &'static str)> {
    let known = || NUMBERS.iter().map(|v| v.name).chain(TEXTS.iter().copied());
    set.filter(|name| name.starts_with("VEJAS_"))
        // a secret's path, a value's name and a test's hook are names of their own;
        // each prefix is tested where it is written: the image's check refuses a
        // runtime that stores that of the tests' hooks
        .filter(|name| !name.starts_with("VEJAS_SECRET_") && !name.starts_with("VEJAS_CONFIG_"))
        .filter(|name| !name.starts_with("VEJAS_TEST_"))
        .filter(|name| known().all(|k| k != name))
        .filter_map(|name| {
            let (apart, meant) = known().map(|k| (letters_apart(&name, k), k)).min_by_key(|(apart, _)| *apart)?;
            (apart <= 2).then_some((name, meant))
        })
        .collect()
}

/// Those checked by `checked`, and those named in `own`, as `value` gives them.
fn check_in(checked: &[CheckedBy], own: &[&str], value: impl Fn(&str) -> Option<String>) -> Result<(), String> {
    NUMBERS.iter().filter(|v| checked.contains(&v.by) || own.contains(&v.name)).try_for_each(|v| v.check(value(v.name).as_deref()))
}

fn check_those(checked: &[CheckedBy], own: &[&str]) -> Result<(), String> {
    for (name, meant) in near(std::env::vars_os().filter_map(|(name, _)| name.into_string().ok())) {
        eprintln!("[vejas] {name} is no variable of Vejas; did you mean {meant}?");
    }
    check_in(checked, own, set_as)
}

/// At the start of a standalone connector: what the kit reads.
pub fn check() -> Result<(), String> {
    check_with(&[])
}

/// [`check`], and the numbers named in `own`: those that a connector reads
/// itself.
pub fn check_with(own: &[&str]) -> Result<(), String> {
    check_those(&[Kit], own)
}

/// At the start of the runtime: every number whose reader does not refuse it.
pub fn check_runtime() -> Result<(), String> {
    check_those(&[Kit, Runtime], &[])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn a_drain_out_of_its_bounds_ends_the_start() {
        let set = |value: &'static str| move |name: &str| (name == "VEJAS_DRAIN_SECS").then(|| value.to_string());
        for taken in ["0", "300", ""] {
            assert_eq!(check_in(&[Runtime], &[], set(taken)), Ok(()), "{taken:?}");
        }
        for refused in ["301", "-1", "1.5", "5s"] {
            let why = check_in(&[Runtime], &[], set(refused)).unwrap_err();
            assert!(why.contains("VEJAS_DRAIN_SECS") && why.contains("from 0 to 300"), "{why}");
        }
    }

    #[test]
    fn a_number_is_taken_within_its_bounds_and_refused_past_them() {
        let takes = |name: &str, value: &str| variable(name).check(Some(value));
        for (name, good, bad) in [
            ("VEJAS_STATUS_SECS", ["1", " 31536000 "], ["0", "31536001", "18446744073709551615", "1.5", "ten"]),
            ("VEJAS_ACK_WAIT_SECS", ["0.1", "86400"], ["0", "86400.1", "inf", "NaN", "-1"]),
            ("OTEL_TRACES_SAMPLER_ARG", ["0", "1"], ["5", "-0.1", "inf", "NaN", "half"]),
        ] {
            for value in good.into_iter().chain([""]) {
                assert_eq!(takes(name, value), Ok(()), "{name} {value}");
            }
            for value in bad {
                let why = takes(name, value).unwrap_err();
                assert!(why.starts_with(&format!("{name} is not a ")) && why.contains(" from "), "{why}");
            }
        }
        let why = variable("VEJAS_RUNS_MAX_BYTES").check(Some("0")).unwrap_err();
        assert_eq!(why, "VEJAS_RUNS_MAX_BYTES is not a whole number of bytes, 1 or more: refusing to start");
        assert_eq!(number_of("VEJAS_IDLE_CLOSE_SECS", Some("0")), 0, "0 stays 0");
        assert_eq!(number_of("VEJAS_IDLE_CLOSE_SECS", None), 60);
        assert_eq!(set_of("VEJAS_STREAM_MAX_AGE_SECS", None), None);
        assert_eq!(bounds("VEJAS_SNAPSHOT_ACKS").1, i64::MAX as u64);
    }

    #[test]
    fn a_number_of_copies_is_one_three_or_five() {
        for good in ["1", "3", " 5 ", ""] {
            assert_eq!(variable("VEJAS_REPLICAS").check(Some(good)), Ok(()), "{good}");
        }
        for bad in ["0", "2", "4", "6", "7", "three"] {
            let why = variable("VEJAS_REPLICAS").check(Some(bad)).unwrap_err();
            assert_eq!(why, "VEJAS_REPLICAS is not 1, 3 or 5: refusing to start", "{bad}");
        }
        assert_eq!(number_of("VEJAS_REPLICAS", None), 1);
    }

    #[test]
    fn a_connector_refuses_the_numbers_it_names_as_its_own() {
        let set = |name: &str| (name == "VEJAS_AMQP_WAIT_SECS").then(|| "abc".to_string());
        assert_eq!(check_in(&[Kit], &[], set), Ok(()));
        let why = check_in(&[Kit], &["VEJAS_AMQP_WAIT_SECS"], set).unwrap_err();
        assert!(why.starts_with("VEJAS_AMQP_WAIT_SECS is not a "), "{why}");
    }

    #[test]
    fn a_name_two_letters_from_a_known_one_is_told_which() {
        let set = ["VEJAS_STATUS_SEC", "VEJAS_AGENT_TOKEM", "VEJAS_TOKEN", "VEJAS_MQ_QUEUE", "VEJAS_SECRET_A", "STATUS"];
        let found = near(set.iter().map(|s| s.to_string()));
        let wanted = [("VEJAS_STATUS_SEC", "VEJAS_STATUS_SECS"), ("VEJAS_AGENT_TOKEM", "VEJAS_AGENT_TOKEN")];
        assert_eq!(found, wanted.map(|(set, meant)| (set.to_string(), meant)));
    }

    /// The page of the environment variables has the bounds of the table.
    #[test]
    fn the_page_has_the_bounds_of_each_number() {
        let page = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/book/src/reference/env-vars.md");
        let page = std::fs::read_to_string(page).unwrap();
        let rows: Vec<String> = NUMBERS.iter().map(Variable::row).collect();
        let wanted = format!("| Variable | Takes | Unless set |\n|---|---|---|\n{}\n", rows.join("\n"));
        assert!(page.contains(&wanted), "the page of the variables wants:\n{wanted}");
    }

    fn sources(dir: &Path, out: &mut Vec<(String, String)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if !path.ends_with("tests") {
                    sources(&path, out);
                }
            } else if path.extension().is_some_and(|e| e == "rs") && !path.display().to_string().ends_with("_tests.rs") {
                out.push((path.display().to_string(), std::fs::read_to_string(&path).unwrap()));
            }
        }
    }

    /// What the runtime and the kit read is a number of the table or a text of
    /// the list, and `NATS_URL` is read in one place.
    #[test]
    fn every_variable_read_is_a_number_of_the_table_or_a_text() {
        // a stream a test names, and the image that a compose.yml reads
        const NO_VARIABLE: [&str; 2] = ["VEJAS_DLQ", "VEJAS_IMAGE"];
        let here = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        for dir in ["src", "../core/src", "../connectors/amqp/src", "../connectors/mq/src"] {
            sources(&here.join(dir), &mut files);
        }
        let known = |name: &str| TEXTS.contains(&name) || NUMBERS.iter().any(|v| v.name == name);
        for (file, source) in &files {
            let code = source.split("mod tests {").next().unwrap();
            let read = ["env::var(\"", "env::var_os(\""].iter().flat_map(|call| code.split(call).skip(1));
            for name in read.filter_map(|after| after.split('"').next()) {
                assert!(known(name) || name.starts_with("VEJAS_TEST_"), "{file} reads {name}: a number of the table, or a text of the list?");
                assert!(name != "NATS_URL" || file.ends_with("names.rs"), "{file}: the bus is read by bus_url!()");
            }
            // and the names given to a reader that is handed one
            for name in code.split('"') {
                let ours = name.starts_with("VEJAS_") || name.starts_with("OTEL_");
                let upper = name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
                if ours && upper && !name.ends_with('_') && !name.starts_with("VEJAS_TEST_") {
                    assert!(known(name) || NO_VARIABLE.contains(&name), "{file} names {name}, which no list has");
                }
            }
        }
    }
}
